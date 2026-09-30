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

"""Concurrency primitives for Swift.

All modules that need eventlet functionality should import from here
rather than importing directly from eventlet.
"""

import collections
import heapq
import importlib.util
import os
import select
import signal
import sys
import threading
import time
import traceback
from contextlib import contextmanager
from socket import timeout as socket_timeout


def config_false_value(value):
    return value is False or (
        isinstance(value, str)
        and value.lower() in {'false', '0', 'no', 'off', 'f', 'n'})


# Use eventlet by default if it is installed
USE_EVENTLET = importlib.util.find_spec('eventlet') is not None

# Check if eventlet is manually disabled even if installed
if USE_EVENTLET:
    if config_false_value(os.environ.get('USE_EVENTLET')):
        USE_EVENTLET = False

# config_false_value exists only to establish USE_EVENTLET above.
del config_false_value


# Marks a spawned call that has not returned yet, so a function returning None
# is distinguishable from one still running.
INCOMPLETE = object()


if USE_EVENTLET:
    import eventlet  # noqa: F401
    import eventlet.debug
    import eventlet.greenio
    import eventlet.greenthread  # noqa: F401
    import eventlet.hubs  # noqa: F401
    import eventlet.patcher
    import eventlet.queue  # noqa: F401
    import eventlet.semaphore  # noqa: F401
    import eventlet.wsgi

    from eventlet import GreenPile
    from eventlet import greenio, greenpool, hubs, patcher, queue, wsgi
    from eventlet import debug, listen, timeout, websocket
    from eventlet import greenthread

    from eventlet.green.http.client import CONTINUE, HTTPConnection, \
        HTTPResponse, HTTPSConnection, ImproperConnectionState, _UNKNOWN
    from eventlet.greenthread import getcurrent, spawn as greenthread_spawn

    def current_id():
        return id(getcurrent())

    hub_exceptions = eventlet.debug.hub_exceptions
    hub_prevent_multiple_readers = eventlet.debug.hub_prevent_multiple_readers
    monkey_patch = eventlet.patcher.monkey_patch
    shutdown_safe = eventlet.greenio.shutdown_safe

    from eventlet import Timeout as _Timeout
    from eventlet import sleep
    from eventlet import tpool
    from eventlet import GreenPool as _GreenPool
    from eventlet import GreenPile as SwiftPile
    # Event is eventlet's send/ready/wait API (used by the greenthread
    # Watchdog); ThreadingEvent is the set/wait/is_set threading API, green
    # under eventlet, for callers wanting that API in both modes.
    from eventlet.event import Event
    from eventlet.green.threading import Event as ThreadingEvent
    from eventlet.green import socket, ssl, subprocess
    from eventlet.green import os as green_os
    from eventlet.green import threading as green_threading
    from eventlet.green.http import client as green_http_client
    from eventlet.green.urllib import request as urllib_request
    from eventlet.hubs import trampoline
    from eventlet.pools import Pool
    from eventlet.queue import Empty, LightQueue, Queue
    from eventlet.semaphore import Semaphore
    from eventlet.support.greenlets import GreenletExit
    from eventlet.wsgi import ChunkReadError

    class SwiftPool(_GreenPool):
        # GreenPool already blocks spawn when full, so the threading-only
        # ``backpressure`` flag is accepted and ignored here.
        def __init__(self, size=1024, backpressure=False):
            super(SwiftPool, self).__init__(size)

    # No real lock needed under eventlet (cooperative scheduling)
    from contextlib import nullcontext
    CooperativeLock = nullcontext
    CooperativeRLock = nullcontext

    # Return an un-monkeypatched stdlib module (eventlet patches several).
    original = eventlet.patcher.original
    # Greenthread-aware profiler default for the xprofile middleware.
    DEFAULT_PROFILE_MODULE = 'eventlet.green.profile'

    def make_pile_queue(size):
        # Bounded result queue for GreenAsyncPile: producers are greenthreads,
        # safely discarded if the pile is abandoned, so backpressure is fine.
        return LightQueue(size)

    # Bases for SwiftHttpProtocol, which extends the eventlet WSGI server's
    # HTTP protocol handler; eventlet_only() returns its argument here.
    HttpProtocol = wsgi.HttpProtocol
    HttpProtocolMessageClass = wsgi.HttpProtocol.MessageClass

    def eventlet_only(obj):
        return obj

    class Timeout(_Timeout):
        def __init__(self, *args, **kwargs):
            # Drop the socket kwarg; eventlet's Timeout doesn't accept it.
            kwargs.pop('socket', None)
            super(Timeout, self).__init__(*args, **kwargs)

        def check_time(self):
            # Only needed without eventlet
            pass

    # Helper functions to replace eventlet spawn with a threading equivalent
    class EventletResult(object):
        """Wrapper to support timeout arg when using eventlet """
        def __init__(self, gt):
            self._gt = gt

        @property
        def dead(self):
            return self._gt.dead

        def wait(self, timeout=None):
            if timeout is not None:
                with Timeout(timeout):
                    return self._gt.wait()
            return self._gt.wait()

        def kill(self):
            self._gt.kill()

    def spawn(func, *args, **kwargs):
        return EventletResult(eventlet.spawn(func, *args, **kwargs))

    def register_kill_hook(callback):
        # eventlet's GreenThread.kill() interrupts the greenthread directly,
        # so no cooperative stop hook is needed.
        pass

    # spawn_n is not used with a kwarg, just use the unwrapped function
    spawn_n = eventlet.spawn_n

    def reset_pool(pool):
        # Stop the pool's in-flight work: kill the greenthreads still running
        # in it (the pool object itself stays usable). coroutines_running
        # clears itself as they die.
        for coro in list(pool.coroutines_running):
            try:
                coro.kill(GreenletExit)
            except GreenletExit:
                pass

    def pool_waitall(pool, timeout):
        # The eventlet Timeout interrupts a blocked waitall().
        with Timeout(timeout):
            pool.waitall()

    def interruptible_sleep(seconds, event):
        # Greenthreads are interrupted by kill(), so just sleep; the stop
        # event is only consulted in the threading branch. Returns False.
        sleep(seconds)
        return False

    def wait_subprocess(proc, timeout):
        # A surrounding eventlet Timeout interrupts a blocked wait(), so the
        # timeout is enforced there rather than here.
        return proc.wait()

    def read_subprocess(proc, timeout):
        # A surrounding eventlet Timeout interrupts a blocked read, so the
        # timeout is enforced there rather than here.
        return proc.stdout.read()

    def extra_concurrent_get_requests(base):
        # eventlet runs spawned GET getters in cooperative lockstep, so a
        # request budget is only reached after good responses have revealed
        # what else to ask for; no extra headroom is needed.
        return 0

else:
    import http.client as green_http_client
    import os as green_os
    import socket
    import ssl
    import subprocess
    import threading as green_threading
    import urllib.request as urllib_request
    from http.client import (
        CONTINUE, HTTPConnection, HTTPResponse, HTTPSConnection,
        ImproperConnectionState, _UNKNOWN,
    )
    from queue import Empty, Queue as _StdQueue
    from threading import Event, Event as ThreadingEvent, Semaphore
    from threading import Lock as CooperativeLock, RLock as CooperativeRLock

    class Queue(_StdQueue):
        def resize(self, size):
            # Match eventlet's LightQueue.resize(): set maxsize and wake
            # blocked putters. stdlib Queue has no resize(); callers use it
            # to guarantee room for a sentinel.
            with self.mutex:
                self.maxsize = size
                self.not_full.notify_all()

    LightQueue = Queue

    def original(name):
        # No monkeypatching without eventlet, so the imported module already
        # is the "original".
        return importlib.import_module(name)

    DEFAULT_PROFILE_MODULE = 'cProfile'

    def make_pile_queue(size):
        # Unbounded result queue for GreenAsyncPile: producers are real pool
        # threads that can't be discarded, so a bounded put() would block
        # forever and leak if the pile is abandoned before draining. Pool size
        # still caps concurrency.
        return LightQueue()

    # Neutral bases so swift/common/http_protocol.py still imports; the
    # SwiftHttpProtocol classes are eventlet-only (gunicorn serves in
    # threading mode), so eventlet_only() exposes them as None.
    HttpProtocol = object
    HttpProtocolMessageClass = object

    def eventlet_only(obj):
        return None

    # Stand-ins for eventlet-only symbols: set to None so imports still work at
    # import time; callers must guard runtime use with USE_EVENTLET.
    eventlet = None
    GreenPile = None
    debug = None
    greenio = None
    greenpool = None
    greenthread = None
    hubs = None
    listen = None
    patcher = None
    queue = None
    timeout = None
    websocket = None
    wsgi = None
    getcurrent = None
    greenthread_spawn = None

    def current_id():
        return threading.get_ident()

    def _noop(*args, **kwargs):
        pass

    hub_exceptions = _noop
    hub_prevent_multiple_readers = _noop
    monkey_patch = _noop
    shutdown_safe = _noop

    try:
        from greenlet import GreenletExit
    except ImportError:
        class GreenletExit(BaseException):
            pass

    class ChunkReadError(ValueError):
        pass

    class Timeout(BaseException):
        # Distinguishes "no timeout captured" from a captured None (a socket
        # that was blocking), so restore_timeout always puts the old value
        # back instead of leaving our timeout installed.
        _UNSET = object()

        def __init__(self, seconds=None, exception=None, socket=None):
            self.seconds = seconds
            self.exception = exception
            self.socket = socket
            self.old_timeout = self._UNSET
            self.deadline = None

        def __enter__(self):
            self._wd = None
            if self.seconds is not None:
                if self.seconds > 0:
                    self.deadline = time.monotonic() + self.seconds
            if self.seconds is not None and self.socket is not None:
                try:
                    self.old_timeout = self.socket.gettimeout()
                    # Set the socket timeout to this value. The socket can
                    # still have conn_timeout from http_connect. The deadline
                    # watchdog still stops the read for an outer Timeout.
                    self.socket.settimeout(self.seconds)
                except OSError:
                    # socket already closed; nothing to bound and nothing to
                    # restore, so leave old_timeout unset.
                    self.old_timeout = self._UNSET
                else:
                    # settimeout only bounds per-recv inactivity; arm the
                    # wall-clock watchdog too so a backend dribbling bytes
                    # can't hold the read past the deadline (eventlet's Timeout
                    # was a wall-clock timer).
                    self._wd = _watch_socket_deadline(self.socket,
                                                      self.deadline)
            return self

        def check_time(self):
            if self.deadline is not None and time.monotonic() > self.deadline:
                raise self

        def restore_timeout(self):
            self.deadline = None
            if self.old_timeout is not self._UNSET and self.socket is not None:
                try:
                    self.socket.settimeout(self.old_timeout)
                except OSError:
                    pass
                self.old_timeout = self._UNSET

        def __exit__(self, exc_type, exc_value, exc_traceback):
            # If the watchdog fired, the read/write was interrupted by a socket
            # shutdown -- surfacing as OSError or a short read, not
            # socket_timeout -- so convert it to this Timeout regardless.
            fired = _unwatch_socket_deadline(getattr(self, '_wd', None))
            self.restore_timeout()
            if fired or (exc_type is not None
                         and issubclass(exc_type, socket_timeout)):
                raise self
            return False

        def __str__(self):
            if self.seconds is not None:
                if self.seconds == 1:
                    suffix = ''
                else:
                    suffix = 's'
                return '%s second%s' % (self.seconds, suffix)
            return ''

        # Only used in tests, but just in case restore timeouts
        def cancel(self):
            self.restore_timeout()

    def sleep(seconds=0):
        # Differs from eventlet's sleep twice over, as there is no hub to
        # yield to: sleep(0) is a no-op, and a surrounding Timeout cannot
        # interrupt it, so `with Timeout(0.5): sleep(10)` blocks the full 10s.
        # Use interruptible_sleep() where a daemon must wake early.
        if seconds:
            time.sleep(seconds)

    # Helper functions to replace eventlet spawn with a threading equivalent
    _spawn_kill_local = threading.local()

    class ThreadWithResult(threading.Thread):
        """A daemon thread holding the call's return value or exception.

        Starts on construction and offers the same wait()/dead/kill() surface
        as EventletResult, so callers need not branch on the mode.
        """

        def __init__(self, func, args, kwargs):
            super().__init__(daemon=True)
            self._func = func
            self._func_args = args
            self._func_kwargs = kwargs
            self.result = INCOMPLETE
            self.exc = None
            self._kill_hook = None
            self.start()

        def run(self):
            _spawn_kill_local.handle = self
            try:
                self.result = self._func(*self._func_args,
                                         **self._func_kwargs)
            except BaseException as e:
                self.exc = e
            finally:
                _spawn_kill_local.handle = None

        def wait(self, timeout=None):
            self.join(timeout=timeout)
            if self.is_alive():
                raise Timeout(timeout)
            if self.exc:
                raise self.exc
            return self.result

        @property
        def dead(self):
            return not self.is_alive()

        def kill(self):
            # Real threads can't be interrupted, but a stoppable callable can
            # register a stop hook via register_kill_hook() -- the threading
            # analogue of GreenThread.kill(). With no hook the daemon thread
            # keeps running: it won't block interpreter exit, but it may
            # still mutate shared state or hold resources until it returns.
            if self._kill_hook is not None:
                self._kill_hook()

    def register_kill_hook(callback):
        # Called from inside a spawned thread by a long-running callable
        # (e.g. the in-process test WSGI server) so spawn().kill() can stop
        # it. No-op if not running inside spawn().
        handle = getattr(_spawn_kill_local, 'handle', None)
        if handle is not None:
            handle._kill_hook = callback

    class Executor:
        """Drop-in replacement for eventlet.tpool running in the current
        thread.

        All calls to execute will run in the current thread and not in a
        separate thread pool. Eventlet uses a threadpool to be able to yield
        to other coros and not block the current one, but without eventlet
        this is not needed - it is already running in a thread.

        Note this has no concurrency limit, where eventlet.tpool bounds
        concurrent calls to its threadpool size. Swift does not rely on that
        bound - the work it hands to tpool is per-request disk I/O, already
        capped by the worker's thread count - but out-of-tree code that used
        tpool to cap expensive work (auth middleware limiting concurrent
        password hashing, say) must not swap to this: the cap is gone, and a
        long call blocks the worker thread it runs on. Bound such work with
        its own pool, or with the server's ``threads`` setting.
        """
        # No-op to be compatible with eventlet call
        def set_num_threads(self, *args, **kwargs):
            pass

        @staticmethod
        def execute(func, *args, **kwargs):
            return func(*args, **kwargs)

    def spawn(func, *args, **kwargs):
        return ThreadWithResult(func, args, kwargs)

    # eventlet spawn_n is spawn without a return value; reuse spawn here.
    spawn_n = spawn

    def reset_pool(pool):
        # Stop the pool's in-flight work (the pool object itself stays
        # usable): real threads can't be interrupted, so cancel any
        # not-yet-started work, then clear the tracking set so the pool can be
        # reused.
        for future in list(pool.futures):
            future.cancel()
        pool.futures = set()
        # Order matters: clear _threads and reset _idle BEFORE topping up the
        # permit, so a producer that wakes on the freed permit sees an empty
        # pool and _adjust_threads starts a fresh worker (release the permit
        # first and it could enqueue work, still see a full _threads, and spawn
        # no replacement). Bumping _generation retires abandoned workers: a
        # wedged one that later returns exits instead of consuming more work,
        # so they can't accumulate past `size`. Abandoned threads are daemon,
        # so they die at exit like eventlet's killed greenthreads.
        with pool._threads_lock:
            pool._threads = set()
            pool._generation += 1
        pool._idle = threading.Semaphore(0)
        # A wedged native thread can't be interrupted to release its
        # backpressure permit, so a producer blocked in submit() would hang
        # forever (an eventlet greenthread, by contrast, is killed here and
        # unwinds through its release). Top the semaphore back up to its full
        # budget so the producer wakes; BoundedSemaphore caps the count, so a
        # wedged worker that finishes later and releases again is a safe no-op.
        sem = getattr(pool, '_sem', None)
        if sem is not None:
            for _ in range(pool.size):
                try:
                    sem.release()
                except ValueError:
                    break

    def pool_waitall(pool, timeout):
        # A Timeout can't interrupt waitall() in a real thread; SwiftPool's
        # waitall bounds the wait and raises Timeout if work is still running.
        pool.waitall(timeout=timeout)

    def interruptible_sleep(seconds, event):
        # A Timeout can't interrupt a real thread's sleep, so wait on the
        # stop event; returns True if it was set before the timeout elapsed.
        return event.wait(seconds)

    def wait_subprocess(proc, timeout):
        # A Timeout can't interrupt a blocking wait() in a real thread, so
        # bound it at the subprocess level (raises subprocess.TimeoutExpired).
        return proc.wait(timeout=timeout)

    def read_subprocess(proc, timeout):
        # A Timeout can't interrupt proc.stdout.read() in a real thread (a
        # wedged process holding stdout open would pin the thread forever).
        # Run the read in a daemon helper thread and bound the wait; on timeout
        # raise TimeoutExpired -- the caller kills the process, which closes
        # stdout and lets the helper finish.
        result = {}

        def _read():
            try:
                result['out'] = proc.stdout.read()
            except BaseException as exc:  # propagate to the caller below
                result['exc'] = exc

        reader = threading.Thread(target=_read)
        reader.daemon = True
        reader.start()
        reader.join(timeout)
        if reader.is_alive():
            raise subprocess.TimeoutExpired(
                getattr(proc, 'args', 'subprocess'), timeout)
        if 'exc' in result:
            raise result['exc']
        return result.get('out')

    def extra_concurrent_get_requests(base):
        # Native threads run spawned getters concurrently, so fast failures
        # can spend a request budget before a good response reveals what else
        # to ask for. Add headroom to absorb that; it stays a hard cap, so a
        # misbehaving backend can't drive an unbounded loop.
        return base

    class Pool(object):
        """
        Thread-safe connection pool replacement for eventlet.pools.Pool.

        This code is very similar to eventlet/eventlet/pools.py, but uses
        threading.Condition to maintain thread-safety.
        """
        def __init__(self, min_size=0, max_size=4, create=None):
            self.min_size = min_size
            self.max_size = max_size
            self.current_size = 0
            self.free_items = collections.deque()
            self.available = threading.Condition()

            if create is not None:
                self.create = create

            for x in range(min_size):
                self.current_size += 1
                self.free_items.append(self.create())

        def get(self, timeout=None):
            deadline = None
            if timeout is not None:
                deadline = time.monotonic() + timeout
            with self.available:
                while True:
                    if self.free_items:
                        return self.free_items.popleft()
                    if self.current_size < self.max_size:
                        # Reserve a slot and create below, outside the lock.
                        self.current_size += 1
                        break
                    # At capacity; wait for an item to be returned or for a
                    # reserved slot to be freed (e.g. a failed create()).
                    remaining = None
                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise Timeout(timeout)
                    self.available.wait(remaining)

            # We hold a reserved slot. create() may block (e.g. opening a
            # socket); run it without the lock so up to max_size create
            # concurrently (like eventlet.pools.Pool).
            try:
                return self.create()
            except BaseException:
                with self.available:
                    self.current_size -= 1
                    # The slot we reserved is free again; wake a waiter so it
                    # can create in our place instead of blocking until its
                    # pool_timeout even though capacity is now available.
                    self.available.notify()
                raise

        def put(self, item):
            with self.available:
                if self.current_size > self.max_size:
                    # max_size never changes, so get() cannot hand out more
                    # than it: this item did not come from this pool.
                    self.current_size -= 1
                    raise RuntimeError(
                        'put() called on a pool that is over capacity '
                        '(%d > %d)' % (self.current_size + 1, self.max_size))

                self.free_items.append(item)

                # Notify self.available.wait() in get() to re-acquire lock
                self.available.notify()

        def create(self):
            raise NotImplementedError()

        # dispersion_populate and dispersion_report require this
        @contextmanager
        def item(self):
            item = self.get()
            try:
                yield item
            finally:
                self.put(item)
    # No need for a threadpool when already running in threads.
    tpool = Executor()

    # Imported lazily so the eventlet path never triggers
    # concurrent.futures.thread's module-level threading.Lock() before
    # eventlet.monkey_patch() runs.
    import weakref
    from concurrent.futures import Future, wait

    _POOL_SENTINEL = None

    def _swiftpool_worker(pool_ref, work_queue, work_sem, generation):
        # Daemon worker for SwiftPool. Pulls (future, func, args, kwargs) items
        # and runs them, releasing the backpressure permit (if any) when done
        # and marking itself idle so SwiftPool reuses it. pool_ref is a weakref
        # whose callback enqueues a sentinel when the pool is garbage
        # collected, so an idle worker on get() doesn't keep the pool alive and
        # exits cleanly (same lifecycle as ThreadPoolExecutor, but public APIs
        # only).
        while True:
            item = work_queue.get()
            if item is _POOL_SENTINEL:
                # pool gc'd or shut down; wake the next worker and exit.
                work_queue.put(_POOL_SENTINEL)
                return
            future, func, args, kwargs = item
            del item
            try:
                if future.set_running_or_notify_cancel():
                    try:
                        result = func(*args, **kwargs)
                    except BaseException as exc:
                        future.set_exception(exc)
                        del exc
                    else:
                        future.set_result(result)
                        del result
            finally:
                if work_sem is not None:
                    # BoundedSemaphore: a wedged worker finishing after
                    # reset_pool() topped the budget up would over-release;
                    # ignore it -- the permit was already reclaimed.
                    try:
                        work_sem.release()
                    except ValueError:
                        pass
                del future, func, args, kwargs
            pool = pool_ref()
            if pool is None:
                return
            if pool._generation != generation:
                # reset_pool() retired this generation (we were likely a wedged
                # worker that has now returned). Exit instead of consuming more
                # work, so abandoned workers can't accumulate and push the live
                # worker count past `size`.
                return
            pool._idle.release()
            del pool

    class SwiftPool(object):
        """GreenPool-compatible pool of daemon worker threads.

        A Swift-owned replacement for eventlet.GreenPool, with the same API so
        callers don't need per-method ``if USE_EVENTLET`` branches. A
        ThreadPoolExecutor subclass can't provide what Swift needs without
        copying CPython internals, so this builds on public APIs only:

          * daemon worker threads, never registered for the interpreter-exit
            join, so a stuck task is abandoned at exit instead of hanging it
            (like GreenPool greenthreads);
          * an optional BoundedSemaphore(size) bounding outstanding work, so
            spawn()/submit() block when the pool is full (backpressure) rather
            than queueing unboundedly. Off by default: the worker count already
            caps concurrency to ``size``, and a blocking spawn deadlocks a
            recursive caller (e.g. the account auditor) -- a worker that spawns
            onto a full pool would wait on a slot only another worker can free.
            Opt in for a non-recursive producer loop that must throttle a
            genuinely unbounded input stream (e.g. the DB/object replicators);
            a stuck worker can't be interrupted to free its slot (unlike an
            eventlet greenthread), so reset_pool() tops the budget back up to
            let a lockup detector unblock the producer;
          * concurrent.futures.Future results;
          * a locked tracking set so reset_pool()/waitall() see in-flight work.

        Idle workers block on the work queue; a weakref callback enqueues a
        sentinel when the pool is garbage collected so they exit. Workers are
        started lazily (up to ``size``) and reused while idle.
        """

        def __init__(self, size=1024, backpressure=False):
            self.size = size
            self.futures = set()
            self._futures_lock = threading.Lock()
            self._work = Queue()
            # bounds outstanding (queued + running) work for backpressure
            self._sem = threading.BoundedSemaphore(size) if backpressure \
                else None
            # counts idle workers available for reuse
            self._idle = threading.Semaphore(0)
            self._threads_lock = threading.Lock()
            self._threads = set()
            # bumped by reset_pool() to retire the current worker generation
            self._generation = 0

            def shutdown_cb(_, q=self._work):
                q.put(_POOL_SENTINEL)
            self._ref = weakref.ref(self, shutdown_cb)

        def _adjust_threads(self):
            # Reuse an idle worker if one is available, otherwise start a new
            # daemon worker (up to size).
            if self._idle.acquire(timeout=0):
                return
            with self._threads_lock:
                if len(self._threads) >= self.size:
                    return
                t = threading.Thread(
                    target=_swiftpool_worker,
                    args=(self._ref, self._work, self._sem, self._generation),
                    name='swift-pool-worker')
                t.daemon = True
                self._threads.add(t)
                t.start()

        def submit(self, func, *args, **kwargs):
            if self._sem is not None:
                self._sem.acquire()  # backpressure: block while pool is full
            future = Future()
            self._work.put((future, func, args, kwargs))
            self._adjust_threads()
            return future

        def _track(self, future):
            with self._futures_lock:
                self.futures.add(future)
            # Runs immediately if the future is already done
            future.add_done_callback(self._untrack)
            return future

        def _untrack(self, future):
            with self._futures_lock:
                self.futures.discard(future)

        def spawn(self, func, *args, **kwargs):
            return self._track(self.submit(func, *args, **kwargs))

        def spawn_n(self, func, *args, **kwargs):
            return self._track(self.submit(func, *args, **kwargs))

        def waitall(self, timeout=None):
            # Wait until the pool is idle. Re-snapshot after each batch so work
            # a running task spawns (recursive spawn_n, e.g. the account
            # auditor descending account/container/object) is also awaited,
            # matching GreenPool.waitall. A child is tracked before its
            # parent's future completes, so an empty snapshot means the pool is
            # genuinely idle.
            deadline = None if timeout is None else time.monotonic() + timeout
            while True:
                with self._futures_lock:
                    futures = list(self.futures)
                if not futures:
                    return
                if deadline is None:
                    remaining = None
                else:
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        raise Timeout()
                done, not_done = wait(futures, timeout=remaining)
                if not_done:
                    # The timeout elapsed with work still running. A real
                    # thread can't be interrupted, so raise and let the caller
                    # recover (reset_pool); the stuck worker runs on but the
                    # caller (e.g. the reconstructor's lockup recovery) stops
                    # hanging.
                    raise Timeout()

        def running(self):
            with self._futures_lock:
                return len([f for f in self.futures if f.running()])

        def free(self):
            return self.size - self.running()

        def imap(self, func, *iterables):
            # Lazy, ordered and bounded like eventlet.GreenPool.imap: keep at
            # most ``size`` calls in flight, pulling from the source only as
            # results are consumed, so a large or infinite input doesn't queue
            # unboundedly. Abandoning the iterator cancels not-yet-started
            # work (the worker honours Future.cancel).
            pending = collections.deque()
            try:
                for args in zip(*iterables):
                    pending.append(self.submit(func, *args))
                    if len(pending) >= self.size:
                        yield pending.popleft().result()
                while pending:
                    yield pending.popleft().result()
            finally:
                for fut in pending:
                    fut.cancel()

        def map(self, func, *iterables):
            return self.imap(func, *iterables)

        def starmap(self, func, iterable):
            return self.imap(lambda args: func(*args), iterable)

        def shutdown(self, wait=True):
            # Drain queued work, then wake workers to exit (each propagates the
            # sentinel to the next) and optionally join them.
            with self._threads_lock:
                threads = list(self._threads)
                self._threads = set()
            self._work.put(_POOL_SENTINEL)
            if wait:
                for t in threads:
                    t.join()

    class SwiftPile(object):
        """GreenPile-compatible pile backed by a SwiftPool.

        Spawns jobs in a thread pool and yields results in the order they
        were spawned, matching eventlet.GreenPile's ordered result behavior.
        """

        def __init__(self, size_or_pool=1000):
            if isinstance(size_or_pool, SwiftPool):
                self._pool = size_or_pool
            else:
                self._pool = SwiftPool(size_or_pool)
            self._futures = collections.deque()

        def spawn(self, func, *args, **kwargs):
            future = self._pool.submit(func, *args, **kwargs)
            self._futures.append(future)

        def __iter__(self):
            return self

        def __next__(self):
            if not self._futures:
                raise StopIteration()
            return self._futures.popleft().result()

    def trampoline(fd, read=None, write=None, timeout=None, **kwargs):
        """Wait for ``fd``, replacing eventlet.hubs.trampoline.

        eventlet suspends the calling greenthread. Here the calling thread
        blocks in poll(), which accepts any fd number.
        """
        if not read and not write:
            # eventlet asserts on this too
            raise ValueError('trampoline() requires read=True or write=True')
        # select() rejects fd >= FD_SETSIZE (1024), poll() takes any fd.
        events = select.POLLERR | select.POLLHUP
        if read:
            events |= select.POLLIN
        if write:
            events |= select.POLLOUT
        poller = select.poll()
        poller.register(fd, events)
        # poll() takes milliseconds, and None blocks
        poller.poll(None if timeout is None else timeout * 1000)


def real_socket(sock):
    # The underlying socket: eventlet wraps it (sock.fd); without eventlet the
    # socket is itself.
    if USE_EVENTLET:
        return sock.fd
    return sock


def close_real_socket(sock):
    if USE_EVENTLET:
        sock._real_close()
    else:
        sock.close()


def set_connect_timeout(connection, timeout):
    # Real threads can't be interrupted mid connect/send, so set a socket-level
    # timeout. Under eventlet the surrounding timer enforces it and a socket
    # timeout would surface unconverted, so leave it unset.
    if not USE_EVENTLET:
        connection.timeout = timeout


def clear_connect_timeout(sock):
    # Once a backend connection is established (the connect was bounded by the
    # conn_timeout passed to http_connect), the socket must not keep that short
    # timeout, or it would also bound body reads and fire before the intended
    # node_timeout. Under eventlet the greenthread Watchdog bounds body reads,
    # so clear it (matching pre-threading, where eventlet set no backend socket
    # timeout). Without eventlet the per-read WatchdogTimeout sets it, so
    # leave.
    if USE_EVENTLET and sock is not None:
        sock.settimeout(None)


def set_read_timeout(sock, timeout):
    # After response headers are read, bound the body read by `timeout` at the
    # socket layer. Without eventlet a Timeout(timeout) with no socket= can't
    # interrupt a native thread blocked in recv(), and http_connect left the
    # short conn_timeout on the socket, so body reads would otherwise fail at
    # conn_timeout instead of the intended (node/http) timeout. Under eventlet
    # the greenthread Timeout governs reads, so this is a no-op.
    if not USE_EVENTLET and sock is not None and timeout is not None:
        try:
            sock.settimeout(timeout)
        except OSError:
            pass


def signal_for(action, child=False, uses_eventlet=USE_EVENTLET):
    """Return the signal number for a shutdown ``action`` against a server
    running in the given mode.

    eventlet and gunicorn interpret signals differently (eventlet: SIGHUP =
    graceful shutdown, SIGUSR1 = seamless reload; gunicorn: SIGTERM = graceful,
    SIGHUP = reload, SIGUSR1 = reopen logs), so a CLI signalling a server that
    runs the *other* mode must use the target's mapping rather than its own
    constants -- otherwise e.g. ``reload`` shuts an eventlet server down.

    :param action: one of 'graceful', 'seamless', 'default'
    :param child: True to signal child/worker processes
    :param uses_eventlet: the target server's mode (default: this process's)
    """
    if uses_eventlet:
        # child variants match the parent's under eventlet
        return {'graceful': signal.SIGHUP,
                'seamless': signal.SIGUSR1,
                'default': signal.SIGTERM}[action]
    if child:
        return {'graceful': signal.SIGTERM,
                'seamless': signal.SIGTERM,
                'default': signal.SIGINT}[action]
    return {'graceful': signal.SIGTERM,
            'seamless': signal.SIGHUP,
            'default': signal.SIGTERM}[action]


# gather_rounds: yield rounds from parallel iterators -- one item per
# iterator, None for a source that finished or raised, stopping after the
# first round with a None. on_error(exc) is called when a source raises;
# iterators are closed on exit (incl. early GeneratorExit). Bound to a
# mode-specific variant at import so callers don't branch per call.
if USE_EVENTLET:
    def gather_rounds(iters, pool, on_error=None):
        # Feed each iterator into a depth-1 queue via the pool so sources
        # advance concurrently; the pool kills the feeders when it exits.
        iters = list(iters)
        queues = [Queue(1) for _junk in iters]

        def feed(it, queue):
            try:
                for item in it:
                    queue.put(item)
            except GreenletExit:
                # killed by the pool on early close
                pass
            except BaseException as exc:  # noqa
                # BaseException, not Exception: Chunk*Timeout derives from it.
                if on_error is not None:
                    on_error(exc)
            finally:
                queue.resize(2)  # ensure there's room
                queue.put(None)
                it.close()

        with pool as spawner:
            for it, queue in zip(iters, queues):
                spawner.spawn(feed, it, queue)
            while True:
                round_ = []
                for queue in queues:
                    item = queue.get()
                    queue.task_done()
                    round_.append(item)
                yield round_
                if any(item is None for item in round_):
                    return

else:
    def gather_rounds(iters, pool, on_error=None):
        # Advance serially, deliberately not via concurrent pool feeders.
        # Without eventlet a feeder thread can't be killed on early close
        # (client disconnect): it keeps running next() on its source, so
        # closing that source from the request thread (ECAppIter.close) races
        # the feeder -- "generator already executing" -- and leaks the backend
        # socket until the read times out. Serial keeps each source owned by
        # one thread, so cleanup is race-free.
        #
        # Cost: a healthy round is ~max of the per-source read latencies (the
        # kernel buffers idle sockets while one is read), but a round with
        # stalled sources pays ~one read timeout per stall rather than
        # overlapping them as eventlet's feeders do. Accepted: it only slows
        # failures on an already-degraded cluster and never corrupts or leaks.
        iters = list(iters)
        try:
            while True:
                round_ = []
                for it in iters:
                    try:
                        item = next(it, None)
                    except BaseException as exc:  # noqa
                        # BaseException, not Exception: Chunk*Timeout
                        # derives from it.
                        if on_error is not None:
                            on_error(exc)
                        item = None
                    round_.append(item)
                yield round_
                if any(item is None for item in round_):
                    return
        finally:
            for it in iters:
                it.close()


MODE_ENV_VAR = 'USE_EVENTLET'


def export_mode(env):
    """Pin this process's eventlet/threading mode into a child ``env`` dict so
    the child -- and any later CLI that reads ``/proc/<pid>/environ`` via
    :func:`mode_from_environ` -- resolves the same mode. Returns ``env``.
    """
    env[MODE_ENV_VAR] = 'true' if USE_EVENTLET else 'false'
    return env


def mode_from_environ(entries):
    """Given the NUL-split bytes of a process's ``environ``, return ``True``/
    ``False`` if it pinned a mode via :func:`export_mode`, else ``None``. Uses
    the same true/false resolution as this module's own startup.
    """
    prefix = (MODE_ENV_VAR + '=').encode('latin-1')
    for entry in entries:
        if entry.startswith(prefix):
            val = entry.split(b'=', 1)[1].decode('latin-1', 'replace')
            return val.lower() not in {'false', '0', 'no', 'off', 'f', 'n'}
    return None


class _DeadlineWatchdog(object):
    """Single daemon thread that shuts down a socket once its wall-clock
    deadline passes, interrupting a blocked native recv()/send().

    Without eventlet there is no greenthread timer: ``socket.settimeout()``
    only bounds *per-recv inactivity*, so a backend dribbling bytes faster than
    the timeout could hold a read open forever. This bounds total wall-clock
    time the way eventlet's Timeout does -- by forcibly shutting the socket
    (not closing it, so the fd can't be reused under the owning thread).
    """

    def __init__(self):
        # heap entries: [deadline, seq, sock, cancelled, fired, how]
        self._cv = threading.Condition()
        self._heap = []
        self._seq = 0
        self._cancelled = 0
        self._thread = None

    def schedule(self, deadline, sock, read_only=False):
        # read_only -> SHUT_RD on expiry: unblock the read but keep the write
        # half open to still answer a stalled client. Default SHUT_RDWR.
        how = socket.SHUT_RD if read_only else socket.SHUT_RDWR
        entry = [deadline, 0, sock, False, False, how]
        with self._cv:
            self._seq += 1
            entry[1] = self._seq
            heapq.heappush(self._heap, entry)
            if self._thread is None or not self._thread.is_alive():
                self._thread = threading.Thread(
                    target=self._run, name='swift-deadline-watchdog')
                self._thread.daemon = True
                self._thread.start()
            elif self._heap[0] is entry:
                # Only wake the thread when this entry is the new earliest
                # deadline; otherwise it already wakes in time. Avoids waking
                # the thread on every backend op (GIL churn under load).
                self._cv.notify()
        return entry

    def cancel(self, entry):
        # Mark done and drop the socket reference immediately, so a finished
        # op's socket isn't pinned in the heap until its (far) deadline
        # expires. A dead slot is skipped when the thread reaches it; to stop
        # dead slots piling up behind an unexpired earliest entry (e.g. at
        # proxy chunk rates), compact the heap once they dominate. Returns
        # whether the watchdog already fired, so the caller maps its I/O
        # failure to timeout.
        with self._cv:
            if not entry[3]:
                entry[3] = True
                entry[2] = None
                self._cancelled += 1
                if self._cancelled > 64 and self._cancelled * 2 > \
                        len(self._heap):
                    self._heap = [e for e in self._heap if not e[3]]
                    heapq.heapify(self._heap)
                    self._cancelled = 0
            return entry[4]

    def _reset_after_fork(self):
        # Only the forking thread survives fork(); drop the dead worker thread
        # and any inherited entries (the gunicorn master holds no socket
        # deadlines when it forks workers) so the child starts clean.
        self._heap = []
        self._thread = None

    def _run(self):
        with self._cv:
            while True:
                while not self._heap:
                    self._cv.wait()
                entry = self._heap[0]
                if entry[3]:                       # cancelled
                    heapq.heappop(self._heap)
                    continue
                remaining = entry[0] - time.monotonic()
                if remaining > 0:
                    self._cv.wait(remaining)
                    continue
                heapq.heappop(self._heap)
                if entry[3]:                       # cancelled while waiting
                    continue
                try:
                    entry[2].shutdown(entry[5])
                    entry[4] = True                # fired: we interrupted it
                except Exception:
                    # already closed/finished (or no shutdown): not a timeout,
                    # so leave fired False and never crash the watchdog thread.
                    pass


_deadline_watchdog = _DeadlineWatchdog()
if hasattr(os, 'register_at_fork'):
    os.register_at_fork(after_in_child=_deadline_watchdog._reset_after_fork)


# Capture the real socket type at import: a test may patch socket.socket (e.g.
# patch('...memcached.socket.socket')), which would otherwise turn the
# isinstance() check below into a TypeError.
_REAL_SOCKET_TYPE = None if USE_EVENTLET else socket.socket


def _watch_socket_deadline(sock, deadline, read_only=False):
    # Arm the wall-clock watchdog (threading mode only) for a real socket whose
    # blocking recv/send we can interrupt with shutdown(). Skip eventlet, no
    # deadline, and non-real sockets (test fakes/mocks): those don't block on
    # real I/O and must keep their no-op timeout behaviour. _REAL_SOCKET_TYPE
    # is None when imported under eventlet; guard it so a test that flips
    # USE_EVENTLET off at runtime doesn't hit isinstance(sock, None).
    if (USE_EVENTLET or deadline is None or _REAL_SOCKET_TYPE is None
            or not isinstance(sock, _REAL_SOCKET_TYPE)):
        return None
    return _deadline_watchdog.schedule(deadline, sock, read_only)


def _unwatch_socket_deadline(entry):
    # Returns True if the watchdog fired (the op was interrupted) before this.
    if entry is None:
        return False
    return _deadline_watchdog.cancel(entry)


def socket_timeout_enter(sock, timeout, timeout_at=None, read_only=False):
    # Without eventlet a Watchdog can't throw into a real thread, so enforce
    # the timeout at the socket layer: settimeout() bounds per-recv inactivity
    # and the deadline watchdog bounds total wall-clock time (honouring a
    # shared timeout_at so e.g. all PUT backends share one chunk deadline).
    # Returns (previous_timeout, watchdog_entry) to restore/cancel; under
    # eventlet the Watchdog enforces it, so do nothing.
    if not USE_EVENTLET and sock is not None and timeout is not None:
        try:
            previous = sock.gettimeout()
            sock.settimeout(timeout)
        except OSError:
            # socket already closed (e.g. a prior chunk read consumed the body
            # and the response closed it); nothing left to bound.
            return None
        if timeout_at is not None:
            deadline = time.monotonic() + max(0, timeout_at - time.time())
        else:
            deadline = time.monotonic() + timeout
        return (previous, _watch_socket_deadline(sock, deadline, read_only))
    return None


def socket_timeout_exit(sock, previous_timeout, exc_type, timeout, exc):
    if USE_EVENTLET:
        return
    fired = False
    if isinstance(previous_timeout, tuple):
        # A tuple means we armed the timeout, so always restore the captured
        # value -- including None, which puts a blocking socket back to
        # blocking instead of leaving our timeout installed.
        previous_timeout, entry = previous_timeout
        fired = _unwatch_socket_deadline(entry)
        if sock is not None:
            try:
                sock.settimeout(previous_timeout)
            except OSError:
                # the read closed the socket (Connection: close body fully
                # consumed), so there's nothing to restore.
                pass
    if fired or (exc_type is not None and issubclass(
            exc_type, (TimeoutError, socket_timeout))):
        raise exc(timeout)


def report_worker_exception():
    # Print an unhandled worker exception. eventlet's hub prints it when
    # debug_exceptions is on; without eventlet there is no hub, so print here.
    if not USE_EVENTLET or eventlet.hubs.get_hub().debug_exceptions:
        traceback.print_exception(*sys.exc_info())


def eventlet_monkey_patch():
    if USE_EVENTLET:
        eventlet.patcher.monkey_patch(all=False, socket=True, select=True,
                                      thread=True)


def install_hub():
    # Point eventlet at swift's preferred hub; no-op without eventlet.
    if USE_EVENTLET:
        from swift.common.utils import get_hub
        eventlet.hubs.use_hub(get_hub())


def set_wsgi_max_header_line(size):
    # The eventlet WSGI server caps header line size on its module global.
    if USE_EVENTLET:
        wsgi.MAX_HEADER_LINE = size


def set_green_maxheaders(count):
    # Raise the header-count cap on eventlet's green HTTP client. Without
    # eventlet green_http_client is the stdlib module, already capped by the
    # caller, so there is nothing extra to do.
    if USE_EVENTLET:
        green_http_client._MAXHEADERS = count


def get_swift_http_protocols():
    # The eventlet WSGI server's HTTP protocol handler classes, or (None, None)
    # without eventlet where there is no eventlet WSGI server to extend.
    if not USE_EVENTLET:
        return None, None
    from swift.common.http_protocol import SwiftHttpProtocol, \
        SwiftHttpProxiedProtocol
    return SwiftHttpProtocol, SwiftHttpProxiedProtocol


def preferred_watchdog():
    # eventlet's greenthread Watchdog, or the no-op stand-in without eventlet.
    # Lazy-imported from utils to avoid an import cycle (utils imports us).
    if USE_EVENTLET:
        from swift.common.utils import Watchdog
        return Watchdog
    from swift.common.utils import WatchdogNoOp
    return WatchdogNoOp


@contextmanager
def socket_deadline(sock, timeout):
    # Bound a blocking socket operation at the socket layer. Without eventlet
    # no timer can interrupt a native thread, so the socket must enforce the
    # bound. Under eventlet the caller's own timer applies, so add nothing.
    with Timeout(None if USE_EVENTLET else timeout, socket=sock):
        yield


def pool_get_with_timeout(base_pool, pool_timeout, timeout_exc, on_item=None):
    # Acquire an item from base_pool, raising timeout_exc after pool_timeout in
    # both modes. Under eventlet the exc Timeout interrupts the blocked get();
    # without eventlet the timeout is passed into the blocking get and the
    # resulting Timeout is mapped to timeout_exc. get() also runs create(),
    # so a Timeout from creating an item is mapped too, not just one from
    # waiting on the pool. on_item, when given, processes the item that get()
    # returns. Under eventlet it runs inside the timer, because there one
    # timer bounds the whole acquire.
    if USE_EVENTLET:
        with timeout_exc(pool_timeout):
            item = base_pool.get()
            return item if on_item is None else on_item(item)
    try:
        item = base_pool.get(timeout=pool_timeout)
    except Timeout:
        raise timeout_exc(pool_timeout)
    return item if on_item is None else on_item(item)


def run_wsgi_server(conf_path, app_section, eventlet_runner, *args, **kwargs):
    # Under eventlet run the in-process server; otherwise hand off to gunicorn.
    if USE_EVENTLET:
        return eventlet_runner(conf_path, app_section, *args, **kwargs)
    try:
        import gunicorn  # noqa: F401
    except ModuleNotFoundError as err:
        if err.name != 'gunicorn':
            raise
        # requirements.txt installs gunicorn only on Python >= 3.10; reject
        # the mode with an actionable message instead of a bare ImportError.
        # Probing gunicorn itself (rather than guarding the wsgi_gunicorn
        # import) lets any real import failure below surface untouched.
        raise RuntimeError(
            'Running Swift without eventlet requires gunicorn >= 25.2.0, '
            'which needs Python >= 3.10 (this is Python %d.%d). Install '
            'eventlet or upgrade Python.'
            % (sys.version_info[0], sys.version_info[1])) from err
    from swift.common.wsgi_gunicorn import run_wsgi as gunicorn_run_wsgi
    return gunicorn_run_wsgi(conf_path, app_section, *args, **kwargs)


# flake8 raises a F401 without this
__all__ = [
    'USE_EVENTLET',
    'reset_pool',
    'pool_waitall',
    'interruptible_sleep',
    'wait_subprocess',
    'read_subprocess',
    'original',
    'DEFAULT_PROFILE_MODULE',
    'make_pile_queue',
    'gather_rounds',
    'export_mode',
    'mode_from_environ',
    'HttpProtocol',
    'HttpProtocolMessageClass',
    'eventlet_only',
    'debug',
    'greenio',
    'greenthread',
    'hubs',
    'patcher',
    'queue',
    'wsgi',
    'GreenPile',
    'SwiftPool',
    'Timeout',
    'greenpool',
    'tpool',
    'listen',
    'sleep',
    'spawn',
    'register_kill_hook',
    'timeout',
    'websocket',
    'CooperativeLock',
    'CooperativeRLock',
    'Event',
    'ThreadingEvent',
    'socket',
    'ssl',
    'subprocess',
    'green_os',
    'green_threading',
    'green_http_client',
    'CONTINUE',
    'HTTPConnection',
    'HTTPResponse',
    'HTTPSConnection',
    'ImproperConnectionState',
    '_UNKNOWN',
    'urllib_request',
    'getcurrent',
    'trampoline',
    'Pool',
    'Empty',
    'LightQueue',
    'Queue',
    'Semaphore',
    'hub_exceptions',
    'hub_prevent_multiple_readers',
    'monkey_patch',
    'shutdown_safe',
    'spawn_n',
    'ChunkReadError',
    'current_id',
    'INCOMPLETE',
]
