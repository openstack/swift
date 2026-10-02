# Copyright (c) 2010-2026 OpenStack Foundation
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#    http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or
# implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""
In-process gunicorn WSGI server for tests that run without eventlet.

``server(sock, app)`` is the threading-mode counterpart of
``eventlet.wsgi.server``. A test starts it with ``spawn()`` and stops it
with ``spawn().kill()``.
"""

import os

from gunicorn.glogging import Logger
from gunicorn.workers.gthread import ThreadWorker

from swift.common.concurrency import register_kill_hook
# MINIMUM_CHUNK_SIZE keeps the eventlet.wsgi attribute available on this
# module, so a test can use it as a drop-in for eventlet.wsgi.
from swift.common.wsgi_gunicorn import common_config, \
    MINIMUM_CHUNK_SIZE  # noqa: F401

# Running test servers, keyed by listening-socket fileno -> (worker, sock).
# Unlike eventlet greenthreads (interrupted by spawn().kill()), gunicorn
# ThreadWorkers keep running threads that must be stopped explicitly;
# spawn().kill() does so via the cooperative hook registered in server()
# (see register_kill_hook). The mapping also lets a test look up its own
# worker (e.g. ssync's rx-server connection-drain check).
test_workers = {}


def server(sock, site, log=None, **kwargs):
    """Drop-in replacement for eventlet.wsgi.server in unit tests."""
    cfg = common_config()

    # Size the test server's pool generously too (see common_config): one
    # thread deadlocks an SLO/DLO copy's self-subrequest, and a small pool
    # starves the in-process proxy/backends under a full test run (e.g. an
    # EC GET whose fragments stall on busy backend threads).
    cfg.set('threads', 16)
    # A torn-down test server must not wait for a drain (swift_run leaves
    # zero alone); exit at once so worker threads do not linger and
    # accumulate across the test run.
    cfg.set('graceful_timeout', 0)

    # eventlet's wsgi.server treats socket_timeout as the idle keep-alive
    # timeout; map it onto gunicorn's keepalive so the threading-mode test
    # server behaves the same (e.g. test_GET_pipeline).
    socket_timeout = kwargs.get('socket_timeout')
    if socket_timeout is not None:
        # gunicorn validates keepalive as an integer, but socket_timeout is
        # typically sub-second in tests; set it directly (bypassing the int
        # validator) so the idle timeout can be a float, like eventlet.
        cfg.settings['keepalive'].value = socket_timeout

    # Keep the Swift app logger so the worker can log idle-connection timeouts
    # to it, as eventlet's server does (see the murder_keepalived patch).
    swift_logger = getattr(site, 'logger', None)

    if not isinstance(log, Logger):
        log = Logger(cfg)

    worker = ThreadWorker(age=1, ppid=os.getppid(), sockets=[sock],
                          app=site, timeout=30, cfg=cfg, log=log)
    worker.swift_logger = swift_logger
    site.wsgi = lambda: site
    worker.init_signals = lambda: None
    # Register before the blocking serve loop so teardown can stop us.
    # Capture the fd once: teardown may close the socket before the finally
    # below, and fileno() on a closed socket returns -1.
    sock_fd = sock.fileno()
    test_workers[sock_fd] = (worker, sock)
    # spawn().kill() (called by teardown_servers and the test helpers) stops
    # us via this cooperative hook -- the threading analogue of killing an
    # eventlet greenthread.
    register_kill_hook(lambda: _stop_worker(worker, sock))
    try:
        worker.init_process()
    finally:
        # The next test may reuse the fd before this thread gets here. Do
        # not remove the entry of that test's worker.
        if test_workers.get(sock_fd, (None,))[0] is worker:
            test_workers.pop(sock_fd, None)


def _stop_worker(worker, sock):
    # Stop accepting and break the serve loop.
    worker.alive = False
    tpool = getattr(worker, 'tpool', None)
    if tpool is not None:
        try:
            tpool.shutdown(wait=False)
        except Exception:
            pass
    # Closing the listening socket unblocks the worker's poller immediately.
    try:
        sock.close()
    except Exception:
        pass
