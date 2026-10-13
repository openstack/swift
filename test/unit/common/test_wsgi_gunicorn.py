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

import errno
import functools
import logging
import os
import selectors
import unittest
from unittest import mock
from unittest.mock import MagicMock

import signal
import socket
import threading
import time
from collections import deque
import weakref

from swift.common import concurrency
from swift.common.concurrency import USE_EVENTLET
from swift.common.manager import KILL_WAIT

from test import import_gunicorn_or_skip
from test.debug_logger import debug_logger

if not USE_EVENTLET:
    import_gunicorn_or_skip()
    import swift.common.wsgi_gunicorn as wsgi_gunicorn
    from swift.common.wsgi_gunicorn import ChunkedInput, TopologyChanged, \
        _bind_str, \
        _check_can_bind, _resolve_worker_count, _check_binds_bindable, \
        _binds_and_workers


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestChunkedInput(unittest.TestCase):
    def test_read(self):
        body = MagicMock()
        sock = MagicMock()
        req = MagicMock()

        ci = ChunkedInput(body, sock, req)
        ci.set_hundred_continue_response_headers(
            [('X-Obj-Multiphase-Commit', 'yes'),])
        body.read.return_value = b'data'

        result = ci.read()
        self.assertEqual(result, b'data')

        # Test if headers were sent once
        sent = sock.sendall.call_args[0][0]
        self.assertIn(b'HTTP/1.1 100 Continue\r\n', sent)
        self.assertIn(b'X-Obj-Multiphase-Commit: yes', sent)
        sock.sendall.assert_called_once()

        # Second read, headers should not been sent again
        result = ci.read()
        self.assertEqual(result, b'data')
        sock.sendall.assert_called_once()

        # Test if body is new after send_hundred_continue_response()
        ci.send_hundred_continue_response()
        self.assertIsNot(ci.body, body)

    def test_phase_two_keeps_over_read_bytes(self):
        # Phase 1 and phase 2 arrive in one recv(). The phase-1 parser reads
        # past its terminator and pushes the rest back into req.unreader.
        # Phase 2 must read from that same unreader, or the bytes are lost.
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.http.body import Body, ChunkedReader
        from gunicorn.http.unreader import SocketUnreader

        class Req:
            headers = []
            trailers = None

            def parse_headers(self, data, from_trailer=False):
                return []

        server, client = socket.socketpair()
        self.addCleanup(server.close)
        self.addCleanup(client.close)
        server.settimeout(0.5)
        client.sendall(b'5\r\nhello\r\n0\r\n\r\n'
                       b'17\r\nput_commit_confirmation\r\n0\r\n\r\n')

        req = Req()
        req.unreader = SocketUnreader(server)
        ci = ChunkedInput(Body(ChunkedReader(req, req.unreader)), server, req)
        self.assertEqual(ci.read(), b'hello')
        self.assertTrue(ci.saw_eof)

        ci.send_hundred_continue_response()
        self.assertFalse(ci.saw_eof)
        self.assertEqual(ci.read(), b'put_commit_confirmation')
        self.assertTrue(ci.saw_eof)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestDefaultEnvironExpect(unittest.TestCase):
    # gunicorn must not see Expect: 100-continue. The app must see it in
    # HTTP_EXPECT and in headers_raw.
    def _make_req(self, headers):
        req = MagicMock()
        req.headers = list(headers)
        req.method = 'PUT'
        req.query = ''
        req.uri = '/v1/a/c/o'
        req.version = (1, 1)
        return req

    def _default_environ(self, req):
        import gunicorn.http.wsgi
        from gunicorn.config import Config
        wsgi_gunicorn.patch_gunicorn()
        return gunicorn.http.wsgi.default_environ(req, MagicMock(), Config())

    def test_expect_header_is_exposed_to_app(self):
        headers = [('HOST', 'x'), ('EXPECT', '100-continue')]
        req = self._make_req(headers)
        req._expected_100_continue = True

        env = self._default_environ(req)

        self.assertEqual(env['HTTP_EXPECT'], '100-continue')
        self.assertEqual(env['headers_raw'], headers)
        self.assertEqual(req.headers, [('HOST', 'x')])
        self.assertFalse(req._expected_100_continue)
        self.assertIsInstance(env['wsgi.input'], ChunkedInput)

    def test_without_expect_header(self):
        headers = [('HOST', 'x'), ('CONTENT-LENGTH', '4')]
        req = self._make_req(headers)

        env = self._default_environ(req)

        self.assertNotIn('HTTP_EXPECT', env)
        self.assertEqual(env['headers_raw'], headers)
        self.assertEqual(req.headers, headers)
        self.assertNotIsInstance(env['wsgi.input'], ChunkedInput)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestNoContentKeepsContentLength(unittest.TestCase):
    # RFC 9110 forbids Content-Length on a 204, and gunicorn 26.1.0 removes
    # it. Eventlet sends it, so patch_gunicorn puts it back.
    def _start_response(self, status, headers, method='HEAD'):
        import gunicorn.http.wsgi
        from gunicorn.config import Config
        wsgi_gunicorn.patch_gunicorn()
        req = MagicMock()
        req.method = method
        req.version = (1, 1)
        req.headers = []
        resp = gunicorn.http.wsgi.Response(req, MagicMock(), Config())
        resp.start_response(status, headers)
        return resp

    def test_204_keeps_content_length(self):
        resp = self._start_response(
            '204 No Content', [('Content-Length', '0')])
        self.assertIn(('Content-Length', '0'), resp.headers)

    def test_204_without_content_length_gains_none(self):
        resp = self._start_response('204 No Content', [('X-Trans-Id', 'tx1')])
        self.assertEqual(
            [], [v for n, v in resp.headers if n.lower() == 'content-length'])

    def test_200_head_keeps_its_content_length(self):
        resp = self._start_response('200 OK', [('Content-Length', '42')])
        self.assertIn(('Content-Length', '42'), resp.headers)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestProcTitleIsKept(unittest.TestCase):
    # gunicorn rewrites the process title when setproctitle is installed.
    # swift-init and swift-reload read /proc/<pid>/cmdline to identify a
    # Swift server, so patch_gunicorn makes the rewrite a no-op.

    def test_setproctitle_is_not_called(self):
        import gunicorn.util
        wsgi_gunicorn.patch_gunicorn()
        # Without the optional package gunicorn's own _setproctitle is
        # already a no-op, so assert the patch replaced it. The spy below
        # would record nothing either way.
        self.assertEqual('swift.common.wsgi_gunicorn',
                         gunicorn.util._setproctitle.__module__)
        titles = []
        with mock.patch.object(gunicorn.util, 'setproctitle',
                               titles.append, create=True):
            gunicorn.util._setproctitle('master [swift]')
        self.assertEqual([], titles)


class FakeInput:
    """Stand-in for the wsgi.input wrappers in swift.common.wsgi_gunicorn."""

    def __init__(self, body=b'', error=None, continue_sent=True):
        self._buf = body
        self._error = error
        self.continue_sent = continue_sent
        self.bytes_read = 0
        self.saw_eof = False
        self.reads = 0

    def read(self, size=-1):
        self.reads += 1
        if self._error is not None:
            raise self._error
        data, self._buf = self._buf[:size], self._buf[size:]
        self.bytes_read += len(data)
        if not data:
            self.saw_eof = True
        return data


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestUndrainedRequestBody(unittest.TestCase):
    # patch_gunicorn discards an unread request body before the close, the
    # way eventlet.wsgi does. A close with bytes in the receive queue makes
    # the kernel send RST, and the client loses the response.

    def _response(self, inp, must_close=False):
        import gunicorn.http.wsgi
        from gunicorn.config import Config
        wsgi_gunicorn.patch_gunicorn()
        req = MagicMock()
        req.method = 'PUT'
        req.version = (1, 1)
        req.headers = [('CONTENT-LENGTH', '5')]
        req.should_close.return_value = False
        req.swift_input = inp
        resp = gunicorn.http.wsgi.Response(req, MagicMock(), Config())
        resp.headers_sent = True  # close() must not write a response
        resp.response_length = 5  # a keepalive response
        resp.must_close = must_close
        return resp

    def test_an_unread_body_is_discarded(self):
        inp = FakeInput(b'there')
        resp = self._response(inp)
        resp.close()
        self.assertEqual(5, inp.bytes_read)
        self.assertFalse(resp.must_close)  # the connection stays usable

    def test_a_body_the_app_read_is_left_alone(self):
        inp = FakeInput()
        inp.bytes_read = 5
        resp = self._response(inp)
        resp.close()
        self.assertEqual(0, inp.reads)
        self.assertFalse(resp.must_close)

    def test_a_closing_response_does_not_read_the_body(self):
        # the app asked for the close, e.g. with Connection: close
        inp = FakeInput(b'there')
        resp = self._response(inp, must_close=True)
        resp.close()
        self.assertEqual(0, inp.reads)
        self.assertTrue(resp.must_close)

    def test_a_pending_100_continue_closes_instead(self):
        # a read now sends the 100 after the final response
        inp = FakeInput(b'there', continue_sent=False)
        resp = self._response(inp)
        resp.close()
        self.assertEqual(0, inp.reads)
        self.assertTrue(resp.must_close)

    def test_a_broken_chunked_body_closes(self):
        inp = FakeInput(error=concurrency.ChunkReadError('bad chunk'))
        resp = self._response(inp)
        resp.close()
        self.assertTrue(resp.must_close)

    def test_a_stalled_client_closes(self):
        inp = FakeInput(error=socket.timeout('timed out'))
        resp = self._response(inp)
        resp.close()
        self.assertTrue(resp.must_close)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestBindStr(unittest.TestCase):
    def test_ipv4_unbracketed(self):
        self.assertEqual(_bind_str('0.0.0.0', 6200), '0.0.0.0:6200')
        self.assertEqual(_bind_str('127.0.0.1', 6200), '127.0.0.1:6200')

    def test_ipv6_bracketed(self):
        # gunicorn's parser needs brackets; "::1:6200" / ":::6200" fail
        self.assertEqual(_bind_str('::1', 6200), '[::1]:6200')
        self.assertEqual(_bind_str('::', 6200), '[::]:6200')
        self.assertEqual(_bind_str('fe80::1', 8080), '[fe80::1]:8080')


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestCheckCanBind(unittest.TestCase):
    def test_free_port_ok(self):
        s = socket.socket()
        s.bind(('127.0.0.1', 0))
        port = s.getsockname()[1]
        s.close()
        # no raise
        _check_can_bind('127.0.0.1:%d' % port)

    def test_address_in_use_raises(self):
        held = socket.socket()
        held.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        held.bind(('127.0.0.1', 0))
        held.listen(1)
        try:
            with self.assertRaises(OSError):
                _check_can_bind('127.0.0.1:%d' % held.getsockname()[1])
        finally:
            held.close()


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestTLSHandshakeTimeout(unittest.TestCase):
    def test_ssl_wrap_socket_sets_timeout_before_handshake(self):
        # The handshake runs on a blocking socket inside ssl_wrap_socket; cap
        # it by client_timeout (set on the raw socket before wrapping) so a
        # client that never sends a ClientHello can't pin a gthread forever.
        import gunicorn.sock
        wsgi_gunicorn.patch_gunicorn()
        with mock.patch.object(wsgi_gunicorn, '_CLIENT_TIMEOUT', 12.0):
            raw = MagicMock()
            try:
                gunicorn.sock.ssl_wrap_socket(raw, MagicMock())
            except Exception:
                pass  # orig fails on the mock; we only check the timeout
            raw.settimeout.assert_called_once_with(12.0)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestResolveWorkerCount(unittest.TestCase):
    # gunicorn workers=0 binds but serves nothing; coerce to 1.
    def test_explicit_count_passes_through(self):
        log = MagicMock()
        self.assertEqual(_resolve_worker_count({'workers': '4'}, log), 4)
        log.warning.assert_not_called()

    def test_auto_uses_cpu_count(self):
        log = MagicMock()
        self.assertEqual(_resolve_worker_count({'workers': 'auto'}, log),
                         wsgi_gunicorn.CPU_COUNT)
        log.warning.assert_not_called()

    def test_zero_coerced_to_one_with_warning(self):
        log = MagicMock()
        self.assertEqual(_resolve_worker_count({'workers': '0'}, log), 1)
        log.warning.assert_called_once()


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestBindsAndWorkers(unittest.TestCase):
    # The servers_per_port mode must be derived from each freshly read conf,
    # not startup state, so a reload can switch it on or off.

    def _conf(self, **kwargs):
        conf = {'bind_ip': '1.2.3.4', 'bind_port': '6200'}
        conf.update(kwargs)
        return conf

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_spp_off(self, mock_cache):
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='0', workers='3'),
            'object-server', MagicMock())
        self.assertEqual('1.2.3.4:6200', bind)
        self.assertEqual(3, workers)
        self.assertFalse(mock_cache.called)

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_spp_on(self, mock_cache):
        mock_cache.return_value.all_bind_ports_for_node.return_value = {
            6201, 6200}
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='2'), 'object-server', MagicMock())
        self.assertEqual(['1.2.3.4:6200', '1.2.3.4:6201'], bind)
        self.assertEqual(4, workers)

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_spp_ignored_for_non_object_server(self, mock_cache):
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='2', workers='3'),
            'container-server', MagicMock())
        self.assertEqual('1.2.3.4:6200', bind)
        self.assertEqual(3, workers)
        self.assertFalse(mock_cache.called)

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_mode_follows_each_conf(self, mock_cache):
        # same call sequence a reload produces: off -> on -> off
        mock_cache.return_value.all_bind_ports_for_node.return_value = {6200}
        log = MagicMock()
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='0', workers='3'),
            'object-server', log)
        self.assertEqual(('1.2.3.4:6200', 3), (bind, workers))
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='2'), 'object-server', log)
        self.assertEqual((['1.2.3.4:6200'], 2), (bind, workers))
        bind, workers = _binds_and_workers(
            self._conf(servers_per_port='0', workers='3'),
            'object-server', log)
        self.assertEqual(('1.2.3.4:6200', 3), (bind, workers))


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestServersPerPortPortsMemo(unittest.TestCase):
    # the supervisor polls the ring every ring_check_interval; the memo must
    # keep the BindPortsCache alive so only a changed ring file is re-read

    def _conf(self, **kwargs):
        conf = {'bind_ip': '1.2.3.4', 'servers_per_port': '3'}
        conf.update(kwargs)
        return conf

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_polls_reuse_the_cache(self, mock_cache):
        mock_cache.return_value.all_bind_ports_for_node.return_value = {6200}
        memo = {}
        for _ in range(3):
            enabled, ports = wsgi_gunicorn._servers_per_port_ports(
                self._conf(), 'object-server', memo)
        self.assertTrue(enabled)
        self.assertEqual([6200], ports)
        self.assertEqual(1, mock_cache.call_count)
        self.assertEqual(
            3, mock_cache.return_value.all_bind_ports_for_node.call_count)

    @mock.patch('swift.common.wsgi_gunicorn.BindPortsCache')
    def test_cache_is_rebuilt_when_ring_ip_changes(self, mock_cache):
        mock_cache.return_value.all_bind_ports_for_node.return_value = {6200}
        memo = {}
        wsgi_gunicorn._servers_per_port_ports(
            self._conf(), 'object-server', memo)
        wsgi_gunicorn._servers_per_port_ports(
            self._conf(ring_ip='5.6.7.8'), 'object-server', memo)
        self.assertEqual(
            [mock.call('/etc/swift', '1.2.3.4'),
             mock.call('/etc/swift', '5.6.7.8')],
            mock_cache.call_args_list)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestCheckBindsBindable(unittest.TestCase):
    # --test-config must catch an unbindable bind (a bind_ip not on this host,
    # or a changed bind_port another process owns) -- else a reload drops
    # the working listener then fails to rebind, killing the service.
    # EADDRINUSE is tolerated ONLY for the reload target's own
    # (unchanged) listener.
    def test_eaddrnotavail_propagates(self):
        err = OSError(errno.EADDRNOTAVAIL, 'Cannot assign requested address')
        with mock.patch.object(wsgi_gunicorn, '_check_can_bind',
                               side_effect=err):
            with self.assertRaises(OSError) as cm:
                _check_binds_bindable('10.9.9.9:6200')
            self.assertEqual(cm.exception.errno, errno.EADDRNOTAVAIL)

    def test_eaddrinuse_tolerated_outside_reload(self):
        # no SWIFT_RELOAD_OWNER_SID -> not a reload; tolerate (run-path checks)
        err = OSError(errno.EADDRINUSE, 'Address already in use')
        with mock.patch.dict('os.environ', {}, clear=False):
            os.environ.pop('SWIFT_RELOAD_OWNER_SID', None)
            with mock.patch.object(wsgi_gunicorn, '_check_can_bind',
                                   side_effect=err):
                _check_binds_bindable(['0.0.0.0:6200'])  # no raise

    def test_eaddrinuse_tolerated_when_owned_by_target_session(self):
        # in-use port held by the reload target's own session -> OK
        err = OSError(errno.EADDRINUSE, 'Address already in use')
        with mock.patch.dict('os.environ',
                             {'SWIFT_RELOAD_OWNER_SID': '4242'}), \
                mock.patch.object(wsgi_gunicorn, '_check_can_bind',
                                  side_effect=err), \
                mock.patch.object(wsgi_gunicorn, '_listener_owned_by_session',
                                  return_value=True) as owned:
            _check_binds_bindable(['0.0.0.0:6200'])  # no raise
        owned.assert_called_once_with(6200, 4242)

    def test_eaddrinuse_fails_when_owned_by_other_process(self):
        # changed bind_port onto another process's port -> must fail
        err = OSError(errno.EADDRINUSE, 'Address already in use')
        with mock.patch.dict('os.environ',
                             {'SWIFT_RELOAD_OWNER_SID': '4242'}), \
                mock.patch.object(wsgi_gunicorn, '_check_can_bind',
                                  side_effect=err), \
                mock.patch.object(wsgi_gunicorn, '_listener_owned_by_session',
                                  return_value=False):
            with self.assertRaises(OSError) as cm:
                _check_binds_bindable(['0.0.0.0:6201'])
            self.assertEqual(cm.exception.errno, errno.EADDRINUSE)

    def test_all_addresses_probed(self):
        with mock.patch.object(wsgi_gunicorn, '_check_can_bind') as cb:
            _check_binds_bindable(['a:1', 'b:2', 'c:3'])
        self.assertEqual(cb.call_count, 3)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestProxyProtocolEnforcement(unittest.TestCase):
    # with require_proxy_protocol on, gunicorn's "auto" mode would serve
    # a connection with no PROXY preamble as plain HTTP; patch_gunicorn makes
    # it reject that (parity with eventlet's SwiftHttpProxiedProtocol).
    def _make_request(self, data, mode='auto'):
        # Constructing a gunicorn Request parses it (Message.__init__ ->
        # parse()), which runs proxy-protocol handling for req_number == 1.
        import gunicorn.http.unreader
        import gunicorn.http.message
        from gunicorn.config import Config
        wsgi_gunicorn.patch_gunicorn()
        cfg = Config()
        cfg.set('proxy_protocol', mode)
        cfg.set('proxy_allow_ips', '*')
        unreader = gunicorn.http.unreader.IterUnreader(iter([data]))
        return gunicorn.http.message.Request(cfg, unreader, ('1.2.3.4', 9))

    def test_missing_preamble_is_rejected(self):
        from gunicorn.http.errors import ForbiddenProxyRequest
        with self.assertRaises(ForbiddenProxyRequest):
            self._make_request(b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')

    def test_valid_preamble_is_accepted(self):
        req = self._make_request(
            b'PROXY TCP4 1.1.1.1 2.2.2.2 100 200\r\n'
            b'GET / HTTP/1.1\r\nHost: x\r\n\r\n')
        self.assertIsNotNone(req.proxy_protocol_info)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestTuneMalloc(unittest.TestCase):
    def test_pins_thresholds_on_glibc(self):
        # glibc mallopt returns nonzero on success; the helper reports it
        self.assertTrue(wsgi_gunicorn._tune_malloc())

    def test_kill_switch(self):
        with mock.patch.dict('os.environ',
                             {'SWIFT_GTHREAD_NO_MALLOC_TUNE': '1'}):
            self.assertFalse(wsgi_gunicorn._tune_malloc())


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestPatchGunicornCapabilityCheck(unittest.TestCase):
    # gunicorn older than 25.2.0 has no _DEFER, so wsgi_gunicorn sets it to
    # None at import.
    def test_missing_defer_is_reported(self):
        import gunicorn
        with mock.patch.object(wsgi_gunicorn, '_GUNICORN_PATCHED', False), \
                mock.patch.object(wsgi_gunicorn, '_DEFER', None):
            with self.assertRaises(RuntimeError) as cm:
                wsgi_gunicorn.patch_gunicorn()
            self.assertFalse(wsgi_gunicorn._GUNICORN_PATCHED)
        msg = str(cm.exception)
        self.assertIn(gunicorn.__version__, msg)
        self.assertIn('gthread._DEFER', msg)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestUnboundedDrain(unittest.TestCase):
    """A stopped worker drains until its last request completes, as under
    eventlet, or until [DEFAULT] graceful_shutdown_timeout. The arbiter's
    short graceful_timeout does not bound the worker.
    """

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.cls = ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.ppid = os.getppid()
        self.worker.cfg = MagicMock()
        self.worker.cfg.graceful_timeout = 5
        self.worker.cfg.timeout = 3600
        self.worker.cfg.keepalive = 5
        self.worker.alive = False
        self.worker.nr_conns = 0
        self.worker.sockets = []
        self.worker._accepting = False
        self.worker.keepalived_conns = []
        self.worker.pending_conns = deque()
        self.worker.poller = MagicMock()
        self.worker.poller.select.return_value = []
        self.worker.method_queue = MagicMock()
        self.worker.tpool = MagicMock()
        self.worker.tmp = MagicMock()
        self.worker.log = MagicMock()

    def test_zero_graceful_timeout_is_left_alone(self):
        # the unittest server sets 0 to exit with no drain at all
        self.worker.cfg.graceful_timeout = 0
        self.cls.run(self.worker)
        self.assertFalse(self.worker.cfg.set.called)

    def test_the_unittest_server_never_forces_the_exit(self):
        # zero from the start is the in-process test worker: a hard exit
        # there would end the test run
        self.worker.cfg.graceful_timeout = 0
        self.worker.nr_conns = 1
        with mock.patch.object(wsgi_gunicorn.os, '_exit') as _exit:
            self.cls.run(self.worker)
        self.assertFalse(_exit.called)

    def _track_cfg_set(self):
        # the config object must really update for the drain loop to see it
        self.worker.cfg.set.side_effect = \
            lambda name, value: setattr(self.worker.cfg, name, value)

    def test_the_option_bounds_the_drain(self):
        # build_cfg stores [DEFAULT] graceful_shutdown_timeout in the module
        # (the fork copies it); the worker applies it to its own config
        self._track_cfg_set()
        with mock.patch.object(wsgi_gunicorn, '_GRACEFUL_SHUTDOWN_TIMEOUT',
                               30):
            self.cls.run(self.worker)
        self.assertEqual(30, self.worker.cfg.graceful_timeout)

    def test_a_zero_option_means_no_drain(self):
        self._track_cfg_set()
        self.worker.nr_conns = 1
        waits = []
        self.worker.wait_for_and_dispatch_events = waits.append
        with mock.patch.object(wsgi_gunicorn, '_GRACEFUL_SHUTDOWN_TIMEOUT',
                               0), \
                mock.patch.object(wsgi_gunicorn.os, '_exit') as _exit, \
                mock.patch.object(wsgi_gunicorn.logging, 'shutdown'):
            self.cls.run(self.worker)
        self.assertEqual(0, self.worker.cfg.graceful_timeout)
        self.assertEqual([], waits)
        # the open request would keep the process alive past sys.exit()
        _exit.assert_called_once_with(0)

    def _run_to_the_deadline(self):
        # nr_conns stays 1: 20 fake seconds per turn pass the 30s option
        self._track_cfg_set()
        self.worker.murder_keepalived = lambda force=False: None
        self.worker.murder_pending = lambda: None
        fake_now = [0.0]

        def fake_monotonic():
            fake_now[0] += 20.0
            return fake_now[0]

        with mock.patch.object(wsgi_gunicorn, '_GRACEFUL_SHUTDOWN_TIMEOUT',
                               30), \
                mock.patch('gunicorn.workers.gthread.time.monotonic',
                           side_effect=fake_monotonic), \
                mock.patch.object(wsgi_gunicorn.os, '_exit') as _exit, \
                mock.patch.object(wsgi_gunicorn.logging,
                                  'shutdown') as flush:
            self.cls.run(self.worker)
        return _exit, flush

    def test_open_requests_at_the_deadline_force_the_exit(self):
        # run() returns at the deadline and gunicorn calls sys.exit(0), but
        # the interpreter joins the pool threads at exit: the worker would
        # live until the last request ends, and the option would not hold
        self.worker.nr_conns = 1
        _exit, flush = self._run_to_the_deadline()
        self.assertTrue(flush.called)
        _exit.assert_called_once_with(0)
        self.assertTrue(self.worker.log.info.called)

    def test_a_completed_drain_returns(self):
        self.worker.nr_conns = 0
        _exit, flush = self._run_to_the_deadline()
        self.assertFalse(_exit.called)
        self.assertFalse(flush.called)

    def test_a_blocked_log_handler_does_not_delay_the_exit(self):
        # a pool thread blocked in SysLogHandler.emit holds the handler lock,
        # and logging.shutdown() waits for it
        self._track_cfg_set()
        self.worker.nr_conns = 1
        self.worker.murder_keepalived = lambda force=False: None
        self.worker.murder_pending = lambda: None
        handler = logging.Handler()
        handler.acquire()  # held until the test ends
        shutdown = functools.partial(
            logging.shutdown, handlerList=[weakref.ref(handler)])
        _exit = MagicMock()
        patches = [
            mock.patch.object(wsgi_gunicorn, '_GRACEFUL_SHUTDOWN_TIMEOUT', 0),
            mock.patch.object(wsgi_gunicorn.os, '_exit', _exit),
            mock.patch.object(wsgi_gunicorn.logging, 'shutdown', shutdown),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        runner = threading.Thread(target=self.cls.run, args=(self.worker,),
                                  daemon=True)
        # the blocked shutdown must end before the patches stop
        self.addCleanup(runner.join, 5)
        self.addCleanup(handler.release)
        start = time.monotonic()
        runner.start()
        runner.join(5)
        self.assertFalse(runner.is_alive())
        self.assertLess(time.monotonic() - start, 3)
        _exit.assert_called_once_with(0)

    def test_drain_continues_past_the_stock_deadline(self):
        self._track_cfg_set()
        self.worker.nr_conns = 1
        waits = []

        def fake_wait(timeout):
            waits.append(timeout)
            if len(waits) >= 10:
                self.worker.nr_conns = 0

        self.worker.wait_for_and_dispatch_events = fake_wait
        self.worker.murder_keepalived = lambda force=False: None
        self.worker.murder_pending = lambda: None
        fake_now = [0.0]

        def fake_monotonic():
            # 2 (fake) seconds per turn: 10 turns = 20s, far past the
            # stock 5s window
            fake_now[0] += 2.0
            return fake_now[0]

        with mock.patch('gunicorn.workers.gthread.time.monotonic',
                        side_effect=fake_monotonic):
            self.cls.run(self.worker)
        self.assertEqual(10, len(waits))
        # the raised deadline is "unbounded": far past any real request
        self.assertGreater(self.worker.cfg.graceful_timeout, 365 * 24 * 3600)

    def test_drain_wakeups_notify_and_are_clamped(self):
        # the stock drain never notifies; the patch wakes once per second
        # and refreshes the heartbeat
        self.cls.wait_for_and_dispatch_events(self.worker, 10 ** 9)
        self.worker.poller.select.assert_called_once_with(1.0)
        self.assertEqual(1, self.worker.tmp.notify.call_count)

    def test_live_wakeups_do_not_notify(self):
        self.worker.alive = True
        self.cls.wait_for_and_dispatch_events(self.worker, 2.0)
        self.worker.poller.select.assert_called_once_with(2.0)
        self.assertFalse(self.worker.tmp.notify.called)

    def test_orphan_drain_wakeups_are_clamped(self):
        # the arbiter died without a SIGTERM: run() leaves alive True and
        # drains with the unbounded deadline, which select() cannot take
        self.worker.alive = True
        self.worker.ppid = os.getppid() + 1
        self.cls.wait_for_and_dispatch_events(self.worker, 10 ** 9)
        self.worker.poller.select.assert_called_once_with(1.0)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestDrainClosesTheListener(unittest.TestCase):
    """A draining worker closes its listener immediately. A new arbiter can
    then bind the port while the orphaned workers finish their requests.
    """

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.listener = self._listener()
        self.port = self.listener.getsockname()[1]
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.alive = True
        self.worker.ppid = os.getppid()
        self.worker.sockets = [self.listener]
        self.worker._accepting = False
        self.worker.pending_conns = deque()
        self.worker.poller = selectors.DefaultSelector()
        self.addCleanup(self.worker.poller.close)

    def _listener(self):
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('127.0.0.1', 0))
        sock.listen(5)
        self.addCleanup(sock.close)
        return sock

    def _bind_again(self):
        # what _check_can_bind and gunicorn's create_sockets do on a start
        sock = socket.socket()
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        try:
            sock.bind(('127.0.0.1', self.port))
        finally:
            sock.close()

    def _assert_port_busy(self):
        with self.assertRaises(OSError) as cm:
            self._bind_again()
        self.assertEqual(errno.EADDRINUSE, cm.exception.errno)

    def test_the_drain_closes_the_listener(self):
        self.worker.set_accept_enabled(True)
        self._assert_port_busy()
        # a saturated worker stops accepting but keeps its listener
        self.worker.set_accept_enabled(False)
        self._assert_port_busy()
        self.worker.set_accept_enabled(True)
        # an open request outlives the listener, as under eventlet
        client = socket.create_connection(('127.0.0.1', self.port))
        self.addCleanup(client.close)
        self.listener.settimeout(5)  # set_accept_enabled made it non-blocking
        served, _addr = self.listener.accept()
        self.addCleanup(served.close)
        # the drain starts: run() clears alive and stops accepting
        self.worker.alive = False
        self.worker.set_accept_enabled(False)
        self.assertEqual(-1, self.listener.fileno())
        # the listener left the poller before it closed
        self.assertEqual(0, len(self.worker.poller.get_map()))
        self.assertEqual([], self.worker.poller.select(0))
        self._bind_again()
        # run() closes the sockets once more at its end
        self.listener.close()

    def test_a_worker_without_its_parent_closes_the_listener(self):
        # the arbiter died without a SIGTERM: run() leaves its loop on the
        # parent check with alive still set
        self.worker.ppid = 1 if os.getppid() != 1 else 2
        self.worker.set_accept_enabled(True)
        self._assert_port_busy()
        self.worker.set_accept_enabled(False)
        self.assertEqual(-1, self.listener.fileno())
        self._bind_again()


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestAcceptOnAShutDownListener(unittest.TestCase):
    """_SwiftArbiter.stop() shuts the shared listener down before its
    SIGTERM reaches the worker. The poller reports the listener readable
    and accept() raises EINVAL. The worker drops the listener and goes on,
    instead of raising out of run().
    """

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.alive = True
        self.worker.ppid = os.getppid()
        self.worker.nr_conns = 0
        self.worker._accepting = False
        self.worker.pending_conns = deque()
        self.worker.poller = selectors.DefaultSelector()
        self.addCleanup(self.worker.poller.close)

    def test_einval_drops_the_listener(self):
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.bind(('127.0.0.1', 0))
        listener.listen(5)
        self.worker.sockets = [listener]
        self.worker.set_accept_enabled(True)
        # what the arbiter does to its copy of the shared socket
        arbiter_copy = socket.socket(fileno=os.dup(listener.fileno()))
        arbiter_copy.shutdown(socket.SHUT_RDWR)
        arbiter_copy.close()
        self.assertEqual(1, len(self.worker.poller.select(0)))
        self.worker.accept(listener)
        self.assertEqual(-1, listener.fileno())
        self.assertEqual(0, len(self.worker.poller.get_map()))
        self.assertEqual([], self.worker.sockets)
        # the SIGTERM arrives later: the drain start must not trip over
        # the dropped listener
        self.worker.alive = False
        self.worker.set_accept_enabled(False)

    def test_other_errors_keep_gunicorn_behavior(self):
        listener = mock.MagicMock()
        self.worker.sockets = [listener]
        listener.accept.side_effect = OSError(errno.EMFILE, 'too many')
        with self.assertRaises(OSError) as cm:
            self.worker.accept(listener)
        self.assertEqual(errno.EMFILE, cm.exception.errno)
        # a spurious wake-up stays silent
        listener.accept.side_effect = OSError(errno.EAGAIN, 'again')
        self.worker.accept(listener)
        self.assertFalse(listener.close.called)
        self.assertEqual([listener], self.worker.sockets)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestArbiterGracefulStop(unittest.TestCase):
    """The arbiter follows eventlet's signal meanings.

    SIGHUP closes the listeners, signals the workers and exits at once. It
    does not wait for the drain and does not SIGKILL, so swift-init returns
    before manager.KILL_WAIT. SIGUSR1 reloads and SIGTERM stops without a
    drain.
    """

    def _arbiter(self):
        arbiter = wsgi_gunicorn._SwiftArbiter.__new__(
            wsgi_gunicorn._SwiftArbiter)
        arbiter.log = mock.MagicMock()
        arbiter.cfg = mock.MagicMock(graceful_timeout=5, reuse_port=False)
        arbiter.LISTENERS = [mock.MagicMock(), mock.MagicMock()]
        arbiter.WORKERS = {101: mock.MagicMock(), 102: mock.MagicMock()}
        arbiter.dirty_arbiter_pid = 0
        arbiter.reexec_pid = arbiter.master_pid = 0
        arbiter.systemd = False
        arbiter._stats = {'workers_killed': 0}
        return arbiter

    def test_a_graceful_stop_signals_the_workers_and_returns(self):
        arbiter = self._arbiter()
        listeners = list(arbiter.LISTENERS)
        with mock.patch('gunicorn.arbiter.os.kill') as kill, \
                mock.patch('gunicorn.arbiter.time.sleep') as sleep, \
                mock.patch('gunicorn.arbiter.time.time') as clock:
            arbiter.stop()
        for listener in listeners:
            # the workers' copies keep the port bound until shutdown()
            self.assertEqual([mock.call.shutdown(socket.SHUT_RDWR),
                              mock.call.close()], listener.mock_calls)
        self.assertEqual([], arbiter.LISTENERS)
        self.assertEqual({(101, signal.SIGTERM), (102, signal.SIGTERM)},
                         {c.args for c in kill.call_args_list})
        # no wait and no deadline: the workers own the drain
        self.assertFalse(sleep.called)
        self.assertFalse(clock.called)
        self.assertEqual({101, 102}, set(arbiter.WORKERS))

    def test_a_failed_shutdown_still_closes_and_signals(self):
        arbiter = self._arbiter()
        listeners = list(arbiter.LISTENERS)
        listeners[0].shutdown.side_effect = OSError(errno.ENOTCONN, 'gone')
        with mock.patch('gunicorn.arbiter.os.kill') as kill:
            arbiter.stop()
        for listener in listeners:
            listener.close.assert_called_once_with()
        self.assertEqual(2, kill.call_count)

    def test_the_port_is_free_while_a_worker_holds_the_listener(self):
        # the arbiter and a forked worker share one socket; a closed arbiter
        # copy alone leaves bind() with EADDRINUSE until the worker closes
        listener = socket.socket()
        self.addCleanup(listener.close)
        listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        listener.bind(('127.0.0.1', 0))
        listener.listen(5)
        port = listener.getsockname()[1]
        worker_copy = socket.socket(fileno=os.dup(listener.fileno()))
        self.addCleanup(worker_copy.close)
        arbiter = self._arbiter()
        arbiter.LISTENERS = [listener]
        with mock.patch('gunicorn.arbiter.os.kill'):
            arbiter.stop()
        self.assertEqual(-1, listener.fileno())
        self.assertNotEqual(-1, worker_copy.fileno())
        # what _check_can_bind and gunicorn's create_sockets do on a start
        sock = socket.socket()
        self.addCleanup(sock.close)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(('127.0.0.1', port))

    def test_a_quick_stop_keeps_gunicorn_behavior(self):
        arbiter = self._arbiter()
        with mock.patch.object(wsgi_gunicorn.gunicorn.arbiter.Arbiter,
                               'stop') as stock_stop:
            arbiter.stop(graceful=False)
        stock_stop.assert_called_once_with(False)

    def test_sigusr1_reloads(self):
        # gunicorn reads USR1 as "reopen logs"; eventlet reloads on it
        arbiter = self._arbiter()
        with mock.patch.object(wsgi_gunicorn._SwiftArbiter,
                               'reload') as reload_:
            arbiter.handle_usr1()
        reload_.assert_called_once_with()

    def test_sighup_stops_gracefully(self):
        # gunicorn reloads on HUP; eventlet drains and exits
        arbiter = self._arbiter()
        with mock.patch.object(wsgi_gunicorn._SwiftArbiter,
                               'reload') as reload_:
            # run() catches StopIteration and calls halt() -> stop()
            self.assertRaises(StopIteration, arbiter.handle_hup)
        self.assertFalse(reload_.called)

    def test_sigterm_stops_without_a_drain(self):
        # gunicorn drains on TERM; the eventlet manager kills its group
        arbiter = self._arbiter()
        with mock.patch.object(wsgi_gunicorn._SwiftArbiter,
                               'stop') as stop:
            self.assertRaises(StopIteration, arbiter.handle_term)
        stop.assert_called_once_with(False)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestWorkerSignals(unittest.TestCase):
    # A gunicorn worker leaves SIGHUP at SIG_DFL, which kills it outright,
    # and reads SIGUSR1 as "reopen logs". An eventlet worker drains on both.

    def test_hup_and_usr1_drain_the_worker(self):
        from gunicorn.workers.gthread import ThreadWorker
        wsgi_gunicorn.patch_gunicorn()
        worker = ThreadWorker.__new__(ThreadWorker)
        worker.PIPE = [0, 1]          # init_signals() reads PIPE[1]
        installed = {}

        def note(signum, handler):
            installed[signum] = handler

        with mock.patch('signal.signal', side_effect=note), \
                mock.patch('signal.siginterrupt') as siginterrupt, \
                mock.patch('signal.set_wakeup_fd'):
            worker.init_signals()
        for signum in (signal.SIGHUP, signal.SIGUSR1):
            self.assertEqual(worker.handle_exit, installed[signum])
        # gunicorn sets these; signal.signal() clears them again
        for signum in (signal.SIGHUP, signal.SIGUSR1):
            self.assertIn(mock.call(signum, False),
                          siginterrupt.call_args_list)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestEnqueueReqCloseOnWorkerThread(unittest.TestCase):
    """Only poller-bound outcomes should cost a trip to the main thread."""

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.cls = ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.alive = True
        self.worker.tpool = MagicMock()
        self.worker.method_queue = MagicMock()
        self.worker.finish_request = MagicMock()
        self.conn = MagicMock()

    def _run(self, result=None, exc=None, cancelled=False, alive=True):
        self.worker.alive = alive
        fut = MagicMock()
        fut.cancelled.return_value = cancelled
        fut.exception.return_value = exc
        fut.result.return_value = result
        # capture the done callback enqueue_req registers, then fire it
        # from another thread, as a pool worker would
        submitted = MagicMock()
        self.worker.tpool.submit.return_value = submitted
        self.cls.enqueue_req(self.worker, self.conn)
        callback = submitted.add_done_callback.call_args[0][0]
        worker = threading.Thread(target=callback, args=(fut,))
        worker.start()
        worker.join()
        return fut

    def assert_inline(self, fut):
        self.worker.method_queue.defer.assert_not_called()
        self.worker.finish_request.assert_called_once_with(self.conn, fut)

    def assert_deferred(self, fut):
        self.worker.finish_request.assert_not_called()
        self.worker.method_queue.defer.assert_called_once_with(
            self.worker.finish_request, self.conn, fut)

    def test_close_runs_on_worker_thread(self):
        # the common case for a Swift backend: proxy closes after one request
        self.assert_inline(self._run(result=False))

    def test_keepalive_goes_to_the_main_thread(self):
        # the connection is handed back to the poller, which the main thread
        # owns, so this one must still be deferred
        self.assert_deferred(self._run(result=True))

    def test_defer_sentinel_goes_to_the_main_thread(self):
        from gunicorn.workers.gthread import _DEFER
        self.assert_deferred(self._run(result=_DEFER))

    def test_failed_request_closes_on_worker_thread(self):
        self.assert_inline(self._run(exc=ValueError('boom')))

    def test_cancelled_request_closes_on_worker_thread(self):
        self.assert_inline(self._run(cancelled=True))

    def test_shutting_down_closes_even_for_keepalive(self):
        # not alive: finish_request's own branch closes rather than
        # re-registering, and that needs no poller
        self.assert_inline(self._run(result=True, alive=False))

    def test_exception_is_not_raised_out_of_the_callback(self):
        # fut.result() would re-raise; we must consult exception() instead so
        # the callback never throws inside the thread pool
        fut = self._run(exc=ValueError('boom'))
        fut.result.assert_not_called()

    def _run_already_done(self, result):
        # the future finished before add_done_callback() ran, so the stdlib
        # calls the callback inline on the thread that called enqueue_req
        fut = MagicMock()
        fut.cancelled.return_value = False
        fut.exception.return_value = None
        fut.result.return_value = result
        finish_threads = []
        self.worker.finish_request = lambda conn, fs: finish_threads.append(
            threading.current_thread())
        submitted = MagicMock()
        submitted.add_done_callback.side_effect = lambda cb: cb(fut)
        self.worker.tpool.submit.return_value = submitted
        self.cls.enqueue_req(self.worker, self.conn)
        return fut, finish_threads

    def test_already_done_close_is_not_run_on_the_poller_thread(self):
        fut, finish_threads = self._run_already_done(result=False)
        # a close would run close_graceful() on the poll thread
        self.assertNotIn(threading.current_thread(), finish_threads)
        self.worker.method_queue.defer.assert_not_called()
        # the close goes back to the pool instead
        self.assertEqual(
            (self.worker.finish_request, self.conn, fut),
            self.worker.tpool.submit.call_args_list[-1][0])

    def test_already_done_keepalive_still_goes_to_the_main_thread(self):
        fut, finish_threads = self._run_already_done(result=True)
        self.assertEqual([], finish_threads)
        self.worker.method_queue.defer.assert_called_once_with(
            self.worker.finish_request, self.conn, fut)
        # only the request itself went to the pool
        self.assertEqual(1, self.worker.tpool.submit.call_count)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestForcedKeepaliveCleanup(unittest.TestCase):
    def test_forced_cleanup_closes_a_live_connection_without_timeout_log(self):
        import gunicorn
        if gunicorn.version_info < (27, 0):
            self.skipTest('Gunicorn 27 added forced keepalive cleanup')
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        worker = ThreadWorker.__new__(ThreadWorker)
        worker.swift_logger = debug_logger()
        worker.poller = MagicMock()
        worker.nr_conns = 1
        conn = MagicMock()
        conn.timeout = time.monotonic() + 60
        worker.keepalived_conns = deque([conn])

        worker.murder_keepalived(force=True)

        self.assertEqual([], worker.swift_logger.get_lines_for_level('debug'))
        self.assertEqual([], list(worker.keepalived_conns))
        self.assertEqual(0, worker.nr_conns)
        conn.close.assert_called_once_with()


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestPendingConnectionTimeout(unittest.TestCase):
    """A new connection with no data yet lives for client_timeout, as under
    eventlet. Only a connection that served a request gets keepalive.
    """

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.cls = ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.alive = True
        self.worker.ppid = os.getppid()
        self.worker.nr_conns = 1
        self.worker.cfg = MagicMock()
        self.worker.cfg.keepalive = 5
        self.worker.sockets = []
        self.worker._accepting = False
        self.worker.pending_conns = deque()
        self.worker.keepalived_conns = deque()
        self.worker.poller = MagicMock()

    def _finish(self, result, client_timeout=60.0):
        conn = MagicMock()
        conn.parser.unreader.buf.getvalue.return_value = b''
        conn.set_timeout.side_effect = lambda: setattr(
            conn, 'timeout', 'keepalive')
        fut = MagicMock()
        fut.cancelled.return_value = False
        fut.result.return_value = result
        with mock.patch.object(wsgi_gunicorn, '_CLIENT_TIMEOUT',
                               client_timeout):
            self.cls.finish_request(self.worker, conn, fut)
        return conn

    def test_a_deferred_connection_gets_client_timeout(self):
        from gunicorn.workers.gthread import _DEFER
        before = time.monotonic()
        conn = self._finish(_DEFER)
        self.assertEqual([conn], list(self.worker.pending_conns))
        self.assertGreaterEqual(conn.timeout, before + 60.0)
        self.assertLess(conn.timeout, before + 61.0)

    def test_a_served_connection_keeps_the_keepalive_timeout(self):
        conn = self._finish(True)
        self.assertEqual([conn], list(self.worker.keepalived_conns))
        self.assertEqual([], list(self.worker.pending_conns))
        self.assertEqual('keepalive', conn.timeout)

    def test_no_client_timeout_leaves_the_keepalive_deadline(self):
        # the in-process test server: socket_timeout maps to keepalive
        from gunicorn.workers.gthread import _DEFER
        before = time.monotonic()
        conn = self._finish(_DEFER, client_timeout=None)
        self.assertLess(conn.timeout, before + 6.0)

    def test_an_orphaned_worker_keeps_the_keepalive_deadline(self):
        from gunicorn.workers.gthread import _DEFER
        self.worker.ppid = 1 if os.getppid() != 1 else 2
        before = time.monotonic()
        conn = self._finish(_DEFER)
        self.assertEqual([conn], list(self.worker.pending_conns))
        self.assertLess(conn.timeout, before + 6.0)

    def test_the_drain_closes_idle_new_connections(self):
        from gunicorn.workers.gthread import _DEFER
        conns = [self._finish(_DEFER) for _ in range(2)]
        self.worker.nr_conns = 2
        # a stop or reload: run() clears alive and stops accepting
        self.worker.alive = False
        self.cls.set_accept_enabled(self.worker, False)
        self.assertEqual([], list(self.worker.pending_conns))
        self.assertEqual(0, self.worker.nr_conns)
        for conn in conns:
            conn.close.assert_called_once_with()
            self.worker.poller.unregister.assert_any_call(conn.sock)

    def test_a_saturated_worker_keeps_idle_new_connections(self):
        from gunicorn.workers.gthread import _DEFER
        conn = self._finish(_DEFER)
        self.cls.set_accept_enabled(self.worker, False)
        self.assertEqual([conn], list(self.worker.pending_conns))
        self.assertFalse(conn.close.called)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestHandleRequestClientTimeout(unittest.TestCase):
    """A client that does not read the response is a slow client."""

    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.cls = ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.alive = True
        self.worker.nr = 0
        self.worker.max_requests = 1000
        self.worker.max_keepalived = 10
        self.worker.keepalived_conns = []
        self.worker.cfg = MagicMock()
        self.worker.cfg.keepalive = 5
        self.worker.log = MagicMock()
        self.worker.swift_logger = debug_logger()
        self.worker.wsgi = lambda environ, start_response: iter([b'body'])
        self.conn = MagicMock()
        self.conn.initialized = True
        self.conn.is_http2 = False
        self.conn.client = ('1.2.3.4', 5678)

    def _handle(self, parser, resp, client_timeout=60):
        self.conn.parser = parser
        environ = {'wsgi.file_wrapper': type('FileWrapper', (), {})}
        with mock.patch('gunicorn.workers.gthread.wsgi.create',
                        return_value=(resp, environ)), \
                mock.patch.object(wsgi_gunicorn, '_CLIENT_TIMEOUT',
                                  client_timeout):
            return self.cls.handle(self.worker, self.conn)

    def test_response_write_timeout_logs_a_slow_client(self):
        resp = MagicMock()
        resp.write.side_effect = socket.timeout('timed out')
        result = self._handle(iter([MagicMock()]), resp)
        # handle() closes the connection, as it did for the OSError branch
        self.assertIs(False, result)
        self.worker.log.exception.assert_not_called()
        self.assertEqual(
            ['Client did not read the response within 60s: '
             "('1.2.3.4', 5678)"],
            self.worker.swift_logger.get_lines_for_level('warning'))
        self.assertEqual([], self.worker.swift_logger.get_lines_for_level(
            'error'))
        # the access log line is still written
        self.worker.log.access.assert_called_once()

    def _real_response(self):
        import gunicorn.http.wsgi
        from gunicorn.config import Config
        req = MagicMock()
        req.method = 'GET'
        req.version = (1, 1)
        req.headers = []
        req.swift_env = {}
        resp = gunicorn.http.wsgi.Response(req, MagicMock(), Config())
        resp.start_response('200 OK', [('Content-Length', '4')])
        return resp

    def test_response_write_timeout_marks_the_request(self):
        resp = self._real_response()
        with mock.patch('gunicorn.http.wsgi.util.write',
                        side_effect=socket.timeout('timed out')):
            self.assertRaises(socket.timeout, resp.write, b'body')
        self.assertTrue(resp.req.swift_env['swift.client_write_timeout'])

    def test_response_write_etimedout_does_not_mark_the_request(self):
        resp = self._real_response()
        with mock.patch('gunicorn.http.wsgi.util.write',
                        side_effect=socket.timeout(errno.ETIMEDOUT, 'x')):
            self.assertRaises(socket.timeout, resp.write, b'body')
        self.assertEqual({}, resp.req.swift_env)

    def test_slow_client_warning_reaches_the_app_logger(self):
        del self.worker.swift_logger          # as in a real worker
        self.worker.app = MagicMock()
        self.worker.app.swift_logger = debug_logger()
        resp = MagicMock()
        resp.write.side_effect = socket.timeout('timed out')
        self.assertIs(False, self._handle(iter([MagicMock()]), resp))
        self.worker.log.exception.assert_not_called()
        self.assertEqual(
            ['Client did not read the response within 60s: '
             "('1.2.3.4', 5678)"],
            self.worker.app.swift_logger.get_lines_for_level('warning'))

    def test_response_write_etimedout_is_not_a_slow_client(self):
        resp = MagicMock()
        resp.write.side_effect = socket.timeout(errno.ETIMEDOUT, 'timed out')
        result = self._handle(iter([MagicMock()]), resp)
        self.assertIs(False, result)
        self.worker.log.exception.assert_called_once_with(
            'Socket error processing request.')
        self.assertEqual(
            [], self.worker.swift_logger.get_lines_for_level('warning'))

    def _parser(self, exc):
        # a real RequestParser: handle() reads the request line and headers
        # with next(conn.parser), and exc is raised from that read
        from gunicorn.http.parser import RequestParser
        parser = RequestParser(self.worker.cfg, iter([]), self.conn.client)
        parser.mesg_class = MagicMock(side_effect=exc)
        return parser

    def test_request_read_timeout_logs_a_slow_client(self):
        resp = MagicMock()
        # build_cfg stores client_timeout as a float; the log shows 60s
        result = self._handle(self._parser(socket.timeout('timed out')), resp,
                              client_timeout=60.0)
        # handle() closes the connection, as it did for the OSError branch
        self.assertIs(False, result)
        resp.write.assert_not_called()
        self.worker.log.exception.assert_not_called()
        self.assertEqual(
            ['Client did not send a complete request within 60s: '
             "('1.2.3.4', 5678)"],
            self.worker.swift_logger.get_lines_for_level('warning'))
        self.assertEqual([], self.worker.swift_logger.get_lines_for_level(
            'error'))

    def test_request_read_timeout_warning_reaches_the_app_logger(self):
        del self.worker.swift_logger          # as in a real worker
        self.worker.app = MagicMock()
        self.worker.app.swift_logger = debug_logger()
        resp = MagicMock()
        self._handle(self._parser(socket.timeout('timed out')), resp)
        self.assertEqual(
            ['Client did not send a complete request within 60s: '
             "('1.2.3.4', 5678)"],
            self.worker.app.swift_logger.get_lines_for_level('warning'))

    def test_request_read_etimedout_is_not_a_slow_client(self):
        resp = MagicMock()
        result = self._handle(
            self._parser(socket.timeout(errno.ETIMEDOUT, 'timed out')), resp)
        self.assertIs(False, result)
        self.worker.log.exception.assert_called_once_with(
            'Socket error processing request.')
        self.assertEqual(
            [], self.worker.swift_logger.get_lines_for_level('warning'))

    def test_request_read_oserror_is_unchanged(self):
        resp = MagicMock()
        result = self._handle(self._parser(OSError('boom')), resp)
        self.assertIs(False, result)
        self.worker.log.exception.assert_called_once_with(
            'Socket error processing request.')
        self.assertEqual(
            [], self.worker.swift_logger.get_lines_for_level('warning'))


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestSwiftGunicornApp(unittest.TestCase):
    def _config(self):
        config = MagicMock()
        config.spew = False
        return config

    def test_initial_invalid_config_is_fatal(self):
        logger = MagicMock()
        build_cfg = MagicMock(side_effect=ValueError('bad thread count'))

        with self.assertRaises(SystemExit) as caught:
            wsgi_gunicorn.SwiftGunicornApp(MagicMock(), build_cfg, logger)

        self.assertEqual(1, caught.exception.code)
        logger.exception.assert_not_called()

    def test_reload_keeps_last_good_config_after_error(self):
        logger = MagicMock()
        good_cfg = self._config()
        build_cfg = MagicMock(
            side_effect=[good_cfg, ValueError('bad thread count')])
        app = wsgi_gunicorn.SwiftGunicornApp(
            MagicMock(), build_cfg, logger)

        with self.assertRaises(wsgi_gunicorn.ReloadRefused):
            app.reload()

        self.assertIs(app.cfg, good_cfg)
        self.assertEqual(2, build_cfg.call_count)
        logger.exception.assert_called_once_with(
            'Ignoring invalid configuration during Gunicorn reload')

    def test_reload_refuses_a_bad_storage_policy(self):
        # reload_storage_policies() raises SystemExit, not an Exception;
        # the arbiter must not exit on a reload with a bad swift.conf
        logger = MagicMock()
        report_failure = MagicMock()
        good_cfg = self._config()
        build_cfg = MagicMock(
            side_effect=[good_cfg, SystemExit('bad policy')])
        app = wsgi_gunicorn.SwiftGunicornApp(
            MagicMock(), build_cfg, logger, report_failure)

        with self.assertRaises(wsgi_gunicorn.ReloadRefused):
            app.reload()

        self.assertIs(app.cfg, good_cfg)
        self.assertEqual(1, report_failure.call_count)
        self.assertIsInstance(report_failure.call_args[0][0], SystemExit)
        logger.exception.assert_called_once_with(
            'Ignoring invalid configuration during Gunicorn reload')

    def test_reload_replaces_config_after_success(self):
        logger = MagicMock()
        old_cfg = self._config()
        new_cfg = self._config()
        build_cfg = MagicMock(side_effect=[old_cfg, new_cfg])
        app = wsgi_gunicorn.SwiftGunicornApp(
            MagicMock(), build_cfg, logger)

        app.reload()

        self.assertIs(app.cfg, new_cfg)
        logger.exception.assert_not_called()


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestSupervisePerPort(unittest.TestCase):
    """servers_per_port runs one arbiter per port, each bound to a single
    socket, so a wedged disk stalls only its own port's workers.
    """

    def setUp(self):
        self.logger = mock.MagicMock()
        self.handlers = {}
        self.killed = []
        self.refusals = []
        self.pipes = []
        self.ready = []
        self.real_pipe = os.pipe
        self.addCleanup(self._close_pipes)

    def _close_pipes(self):
        for pair in self.pipes:
            for fd in pair:
                try:
                    os.close(fd)
                except OSError:
                    pass

    def _record_kill(self, pid, signum):
        self.killed.append((pid, signum))

    def _pipe(self):
        pair = self.real_pipe()          # os.pipe is patched below
        # the supervisor closes its copy of the write end after forking; keep
        # a dup so a test can play the child and report ready later
        self.pipes.append(pair + (os.dup(pair[1]),))
        return pair

    def _child_reports_ready(self, index=-1, generation=1):
        # an arbiter's workers report the generation of the config they came
        # up on; the supervisor only counts the one it asked for
        os.write(self.pipes[index][2], b'%d\n' % generation)

    def _run(self, ports, pids, waitpids=(), stop_after=1, child_ready=True,
             select_effect=None, ring_check_interval=15.0):
        """Drive the supervisor. `ports` may be a list (static) or a callable.
        `waitpids` is what os.waitpid() returns in turn.
        """
        pid_iter = iter(pids)
        waits = list(waitpids)
        rounds = [0]

        def fake_fork():
            pid = next(pid_iter)
            if child_ready:
                os.write(self.pipes[-1][1], b'1\n')
            return pid

        def fake_select(r, w, x, timeout):
            rounds[0] += 1
            if rounds[0] >= stop_after:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        def fake_waitpid(pid, flags):
            if flags and waits:
                nxt = waits.pop(0)
                return nxt if nxt is not None else (0, 0)
            if flags:
                return (0, 0)
            raise ChildProcessError()

        get_ports = ports if callable(ports) else (lambda: ports)
        desired = lambda: (True, get_ports())
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fake_fork), \
                mock.patch('os.waitpid', side_effect=fake_waitpid), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select',
                           side_effect=select_effect or fake_select), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            return wsgi_gunicorn._supervise_per_port(
                desired, self.logger, lambda port, fd: None,
                lambda: self.ready.append(True), self.refusals.append,
                ring_check_interval)

    def _started(self):
        return [c.args[1] for c in self.logger.notice.call_args_list
                if 'Started arbiter' in c.args[0]]

    def test_one_arbiter_per_port(self):
        self._run([6200, 6201, 6202], pids=[100, 101, 102])
        self.assertEqual([6200, 6201, 6202], self._started())

    def test_stop_signal_is_forwarded_to_every_arbiter(self):
        self._run([6200, 6201], pids=[100, 101])
        self.assertEqual([(100, signal.SIGTERM), (101, signal.SIGTERM)],
                         sorted(self.killed))

    def test_a_stop_signal_is_not_swallowed_by_pep_475(self):
        # os.wait() is retried across a handled signal, so the loop has to be
        # woken through the pipe rather than by an interrupted wait
        self._run([6200], pids=[100])
        self.assertEqual([(100, signal.SIGTERM)], self.killed)

    def test_dead_arbiter_is_replaced_on_its_own_port(self):
        # it had been serving (reported ready), so no start-up backoff
        self._run([6200, 6201], pids=[100, 101, 102],
                  waitpids=[None, (101, 0)], stop_after=3)
        self.assertEqual([6200, 6201, 6201], self._started())

    def test_the_reaper_logs_the_decoded_exit_status(self):
        # gunicorn exits 3 when no worker boots; the raw status is 768
        self._run([6200, 6201], pids=[100, 101, 102, 103],
                  waitpids=[None, (101, 3 << 8), (100, 9)], stop_after=4)
        exits = [c.args[1:] for c in self.logger.error.call_args_list
                 if 'exited with' in c.args[0]]
        self.assertEqual([(6201, 101, 'code 3'), (6200, 100, 'signal 9')],
                         exits)

    def test_ready_is_reported_once_every_arbiter_is_up(self):
        self._run([6200, 6201], pids=[100, 101])
        self.assertEqual([True], self.ready)

    def test_not_ready_while_an_arbiter_is_still_starting(self):
        self._run([6200, 6201], pids=[100, 101], child_ready=False)
        self.assertEqual([], self.ready)

    def test_reload_starts_an_arbiter_for_a_new_ring_port(self):
        ports = [[6200]]

        def get_ports():
            return ports[0]

        def reload_then_stop(r, w, x, timeout):
            if len(ports[0]) == 1:
                ports[0] = [6200, 6201]        # a new port appears in the ring
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100, 101])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork',
                           side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, get_ports()), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertEqual([6200, 6201], self._started())
        self.assertIn((100, signal.SIGUSR1), self.killed)

    def test_ring_poll_starts_an_arbiter_for_a_new_ring_port(self):
        # a rebalance adds a local port: the supervisor picks it up on its
        # ring_check_interval poll, with no reload signal
        ports = [[6200]]
        rounds = [0]

        def select_effect(r, w, x, timeout):
            rounds[0] += 1
            if rounds[0] == 1:
                ports[0] = [6200, 6201]
            if rounds[0] >= 3:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        self._run(lambda: ports[0], pids=[100, 101],
                  select_effect=select_effect, ring_check_interval=1e-9)
        self.assertEqual([6200, 6201], self._started())
        self.assertEqual([], self.refusals)

    def test_ring_poll_waits_for_the_interval(self):
        # the ring changes, but the (default, 15s) interval has not passed:
        # nothing is started yet
        ports = [[6200]]
        rounds = [0]

        def select_effect(r, w, x, timeout):
            rounds[0] += 1
            if rounds[0] == 1:
                ports[0] = [6200, 6201]
            if rounds[0] >= 3:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        self._run(lambda: ports[0], pids=[100, 101],
                  select_effect=select_effect)
        self.assertEqual([6200], self._started())

    def test_ring_poll_failure_keeps_the_running_arbiters(self):
        # a bad read on the poll is not a refused reload: no on_failure
        # report, no arbiter touched, try again next interval
        calls = [0]

        def get_ports():
            calls[0] += 1
            if calls[0] > 1:
                raise OSError('ring unreadable')
            return [6200]

        self._run(get_ports, pids=[100], stop_after=3,
                  ring_check_interval=1e-9)
        self.assertGreater(calls[0], 1)
        self.assertEqual([6200], self._started())
        self.assertEqual([], self.refusals)
        self.assertEqual([(100, signal.SIGTERM)], self.killed)

    def test_ring_poll_deadline_bounds_the_sleep(self):
        # a sub-second ring_check_interval must shorten the select() sleep,
        # or the poll would slip to the 1s housekeeping tick
        timeouts = []

        def select_effect(r, w, x, timeout):
            timeouts.append(timeout)
            self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        self._run([6200], pids=[100], select_effect=select_effect,
                  ring_check_interval=0.25)
        self.assertLessEqual(timeouts[0], 0.25)

    def test_reload_stops_an_arbiter_whose_port_left_the_ring(self):
        ports = [[6200, 6201]]

        def get_ports():
            return ports[0]

        def reload_then_stop(r, w, x, timeout):
            if len(ports[0]) == 2:
                ports[0] = [6200]
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100, 101])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork',
                           side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, get_ports()), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        # 6201's arbiter is told to go, 6200's is not restarted
        self.assertEqual([6200, 6201], self._started())
        self.assertIn((101, signal.SIGHUP), self.killed)

    def test_ready_pipes_never_block_the_loop(self):
        # a slow arbiter must not wedge the supervisor in os.read(); PEP 475
        # retries an interrupted read, so a signal could not free it either
        seen = []

        def probe(r, w, x, timeout):
            seen.append(os.get_blocking(self.pipes[-1][0]))
            self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=probe), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger, lambda port, fd: None,
                lambda: None, self.refusals.append)

        self.assertEqual([False], seen)

    def test_ready_is_reported_again_after_a_reload(self):
        rounds = []

        def reload_then_stop(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                pass                           # let startup readiness land
            elif len(rounds) == 2:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 3:
                # the old generation reporting again must not count
                self._child_reports_ready(generation=1)
            elif len(rounds) == 4:
                self._child_reports_ready(generation=2)   # reloaded workers
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])

        def fork_and_report():
            pid = next(pid_iter)
            self._child_reports_ready()
            return pid

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fork_and_report), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger, lambda port, fd: None,
                lambda: self.ready.append(True), self.refusals.append)

        # once at startup, once after the reload
        self.assertEqual(2, len(self.ready))

    def _reload_then_stop(self, desired_seq, pids):
        """Run a reload that swaps what get_desired() returns, then stop."""
        seq = list(desired_seq)
        state = {'i': 0}

        def get_desired():
            return seq[min(state['i'], len(seq) - 1)]

        def reload_then_stop(r, w, x, timeout):
            if state['i'] == 0:
                state['i'] = 1
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter(pids)
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                get_desired, self.logger, lambda port, fd: None,
                lambda: self.ready.append(True), self.refusals.append)

    def test_reload_to_an_empty_ring_stops_the_arbiters(self):
        # this node may legitimately have lost its last local port; that is
        # not the same as the mode being turned off
        self._reload_then_stop([(True, [6200, 6201]), (True, [])],
                               pids=[100, 101])
        self.assertEqual([6200, 6201], self._started())
        self.assertIn((100, signal.SIGHUP), self.killed)
        self.assertIn((101, signal.SIGHUP), self.killed)

    def test_reload_cannot_turn_servers_per_port_off(self):
        # changing topology needs a restart; keep serving what we have
        self._reload_then_stop([(True, [6200, 6201]), (False, [])],
                               pids=[100, 101])
        self.assertEqual([6200, 6201], self._started())
        self.assertIn('restart the server to change topology',
                      self.logger.error.call_args[0][0])

    def test_a_failing_reload_keeps_the_running_arbiters(self):
        calls = [0]

        def get_ports():
            calls[0] += 1
            if calls[0] == 1:
                return [6200]
            raise ValueError('bad servers_per_port')

        def reload_then_stop(r, w, x, timeout):
            if calls[0] == 1:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, get_ports()), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertEqual([6200], self._started())
        self.assertEqual(1, self.logger.exception.call_count)

    def test_sighup_stops_the_arbiters(self):
        # SIGHUP is the graceful stop in both modes; it must not reload
        ports_read = [0]

        def get_ports():
            ports_read[0] += 1
            return [6200]

        def hup_now(r, w, x, timeout):
            self.handlers[signal.SIGHUP](signal.SIGHUP, None)
            return ([], [], [])

        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=hup_now), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, get_ports()), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertEqual([(100, signal.SIGHUP)], self.killed)
        self.assertEqual(1, ports_read[0])      # no reconcile for a stop

    def test_sigquit_stops_the_arbiters(self):
        # gunicorn's quick-shutdown signal: sent to what used to be the
        # arbiter pid, it must still reach the per-port arbiters
        def quit_now(r, w, x, timeout):
            self.handlers[signal.SIGQUIT](signal.SIGQUIT, None)
            return ([], [], [])

        pid_iter = iter([100, 101])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=quit_now), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200, 6201]), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertEqual([(100, signal.SIGQUIT), (101, signal.SIGQUIT)],
                         sorted(self.killed))

    def test_arbiters_are_stopped_when_the_loop_raises(self):
        # otherwise they keep their listeners and a restart collides
        pid_iter = iter([100, 101])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select',
                           side_effect=RuntimeError('boom')), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            with self.assertRaises(RuntimeError):
                wsgi_gunicorn._supervise_per_port(
                    lambda: (True, [6200, 6201]), self.logger,
                    lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertEqual([(100, signal.SIGHUP), (101, signal.SIGHUP)],
                         sorted(self.killed))

    def test_no_readiness_while_a_wanted_port_has_no_arbiter(self):
        # a fork that fails must not let the reload report success, and the
        # missing arbiter must be retried without waiting for a reload
        forks = []

        def flaky_fork():
            forks.append(1)
            if len(forks) == 2:
                raise OSError(errno.EAGAIN, 'cannot fork')
            return 100 + len(forks)

        rounds = []

        def spin(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) >= 3:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        clock = [0.0]

        def tick():
            clock[0] += 5.0          # past any start-up backoff
            return clock[0]

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=flaky_fork), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('time.monotonic', side_effect=tick), \
                mock.patch('select.select', side_effect=spin), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200, 6201]), self.logger,
                lambda port, fd: None, lambda: self.ready.append(True),
                self.refusals.append)

        # 6201 was retried on a later pass rather than left missing
        self.assertEqual([6200, 6201], sorted(self._started()))
        # and readiness was never claimed while it was absent
        self.assertEqual([], self.ready)

    def test_empty_topology_still_reports_ready(self):
        # a node with no local ring ports must still notify a Type=notify
        # service manager, as the eventlet strategy does
        def stop_now(r, w, x, timeout):
            self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=AssertionError), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=stop_now), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, []), self.logger, lambda port, fd: None,
                lambda: self.ready.append(True), self.refusals.append)

        self.assertEqual([True], self.ready)

    def test_rejected_topology_change_does_not_reload_the_arbiters(self):
        # forwarding the reload first would let every child apply the
        # new config
        self._reload_then_stop([(True, [6200]), (False, [])], pids=[100])
        self.assertNotIn((100, signal.SIGUSR1), self.killed)

    def test_a_late_old_generation_report_is_not_readiness(self):
        rounds = []

        def reload_then_stop(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                pass                          # startup readiness lands
            elif len(rounds) == 2:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 3:
                # a worker still starting under the old config reports late
                self._child_reports_ready(generation=1)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])

        def fork_and_report():
            pid = next(pid_iter)
            self._child_reports_ready()
            return pid

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fork_and_report), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=reload_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger,
                lambda port, fd: None, lambda: self.ready.append(True),
                self.refusals.append)

        # only the startup report counts; the late one is the old config
        self.assertEqual(1, len(self.ready))

    def test_a_failing_arbiter_is_backed_off(self):
        starts = []
        clock = [0.0]

        def fork_fail():
            starts.append(1)
            return 100 + len(starts)

        rounds = []

        def spin(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) >= 4:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        exits = [(101, 1)]

        def waitpid(pid, flags):
            if flags and exits:
                return exits.pop(0)
            if flags:
                return (0, 0)
            raise ChildProcessError()

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fork_fail), \
                mock.patch('os.waitpid', side_effect=waitpid), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('time.monotonic', side_effect=lambda: clock[0]), \
                mock.patch('select.select', side_effect=spin), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        # the clock never advances, so the failed port is not re-forked
        self.assertEqual(1, len(starts))

    def test_a_port_that_never_starts_does_not_overflow_the_backoff(self):
        # 2.0 ** 1024 raises OverflowError, and a port reaches that many
        # failures in about a day at the 60s ceiling; the exception would
        # then take every healthy arbiter down with it
        starts = []
        alive = []
        clock = [0.0]

        def fork_fail():
            starts.append(100 + len(starts))
            alive.append(starts[-1])
            return starts[-1]

        def spin(r, w, x, timeout):
            clock[0] += 3600.0           # always past the next retry
            if len(starts) > 1100:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        def waitpid(pid, flags):
            if not flags:
                raise ChildProcessError()
            return (alive.pop(0), 1) if alive else (0, 0)

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fork_fail), \
                mock.patch('os.waitpid', side_effect=waitpid), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('time.monotonic', side_effect=lambda: clock[0]), \
                mock.patch('select.select', side_effect=spin), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertGreater(len(starts), 1024)
        delays = [call[0][-1] for call in self.logger.error.call_args_list
                  if 'next try' in call[0][0]]
        self.assertEqual(60.0, max(delays))

    def test_a_burst_of_reloads_is_one_reload(self):
        # a child may see a single delivery for several USR1s, so arming
        # for more generations than it will reach would hang the reload
        rounds = []

        def reload_twice_then_stop(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        reloads = []
        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select',
                           side_effect=reload_twice_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            def get_desired():
                reloads.append(1)
                return (True, [6200])

            wsgi_gunicorn._supervise_per_port(
                get_desired, self.logger, lambda port, fd: None,
                lambda: None, self.refusals.append)

        self.assertEqual(
            1, len([s for p, s in self.killed if s == signal.SIGUSR1]))
        self.assertEqual(2, len(reloads))     # startup, then the one reload

    def test_a_refused_reload_is_reported_not_just_logged(self):
        self._reload_then_stop([(True, [6200]), (False, [])], pids=[100])
        self.assertEqual(1, len(self.refusals))
        self.assertIn('restart the server', self.refusals[0])

    def test_an_arbiter_can_report_its_own_refused_reload(self):
        rounds = []

        def refuse_then_stop(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                os.write(self.pipes[-1][2], wsgi_gunicorn._REPORT_REFUSED
                         + b'bad threads value\n')
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=refuse_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger, lambda port, fd: None,
                lambda: None, self.refusals.append)

        self.assertEqual(['port 6200: bad threads value'], self.refusals)

    def test_ready_is_reported_after_a_refused_then_good_reload(self):
        # the arbiter keeps its generation when it refuses a reload, so the
        # supervisor must not keep waiting for one generation more
        rounds = []
        ready_seen = []                        # len(self.ready) per round

        def refuse_then_reload(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                pass                           # let startup readiness land
            elif len(rounds) == 2:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 3:
                os.write(self.pipes[-1][2], wsgi_gunicorn._REPORT_REFUSED
                         + b'bad threads value\n')
                os.write(self.pipes[-1][2], wsgi_gunicorn._REPORT_REFUSED
                         + b'bad threads value\n')   # a repeat is harmless
            elif len(rounds) == 4:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 5:
                # a worker still on the old config reports the old generation
                self._child_reports_ready(generation=1)
            elif len(rounds) == 6:
                ready_seen.append(len(self.ready))    # the stale report
                self._child_reports_ready(generation=2)   # reloaded workers
            else:
                ready_seen.append(len(self.ready))    # the good report
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])

        def fork_and_report():
            pid = next(pid_iter)
            self._child_reports_ready()
            return pid

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=fork_and_report), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=refuse_then_reload), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger, lambda port, fd: None,
                lambda: self.ready.append(True), self.refusals.append)

        self.assertEqual(['port 6200: bad threads value'] * 2, self.refusals)
        # the stale report did not count, the good one did
        self.assertEqual([1, 2], ready_seen)
        # once at startup, once after the reload that went through
        self.assertEqual(2, len(self.ready))

    def test_a_respawned_arbiter_starts_at_generation_one(self):
        # drop() and spawn() reset the generation counters, so the report
        # of a respawned child counts and an old high generation does not
        # clamp its next refusal
        rounds = []

        def crash_then_reload(r, w, x, timeout):
            rounds.append(1)
            if len(rounds) == 1:
                pass                           # let startup readiness land
            elif len(rounds) == 2:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 3:
                self._child_reports_ready(generation=2)   # reloaded workers
            elif len(rounds) == 4:
                pass                           # the child is reaped now
            elif len(rounds) == 5:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 6:
                os.write(self.pipes[-1][2], wsgi_gunicorn._REPORT_REFUSED
                         + b'bad threads value\n')
            elif len(rounds) == 7:
                self.handlers[signal.SIGUSR1](signal.SIGUSR1, None)
            elif len(rounds) == 8:
                self._child_reports_ready(generation=2)   # reloaded workers
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        # the old child died while ready, so the respawn is immediate and
        # the kernel handed out the same pid again
        self._run([6200], pids=[100, 100],
                  waitpids=[None, None, None, (100, 9)],
                  select_effect=crash_then_reload)

        self.assertEqual([6200, 6200], self._started())
        self.assertEqual(['port 6200: bad threads value'], self.refusals)
        # at startup, after the first reload, after the reload that went
        # through on the respawned child
        self.assertEqual(3, len(self.ready))

    def test_ttin_and_ttou_reach_the_arbiters(self):
        sent = []

        def signals_then_stop(r, w, x, timeout):
            if not sent:
                sent.append(1)
                self.handlers[signal.SIGTTIN](signal.SIGTTIN, None)
                self.handlers[signal.SIGTTOU](signal.SIGTTOU, None)
            else:
                self.handlers[signal.SIGTERM](signal.SIGTERM, None)
            return ([], [], [])

        pid_iter = iter([100])
        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', side_effect=lambda: next(pid_iter)), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('select.select', side_effect=signals_then_stop), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger,
                lambda port, fd: None, lambda: None, self.refusals.append)

        self.assertIn((100, signal.SIGTTIN), self.killed)
        self.assertIn((100, signal.SIGTTOU), self.killed)

    class _ChildExited(Exception):
        pass

    def _run_child(self, run_one_port):
        # play the forked child: os.fork() returns 0 and os._exit() is
        # recorded instead of ending the test process
        exits = []

        def fake_exit(status):
            exits.append(status)
            raise self._ChildExited()

        with mock.patch('os.pipe', side_effect=self._pipe), \
                mock.patch('os.fork', return_value=0), \
                mock.patch('os._exit', side_effect=fake_exit), \
                mock.patch('os.waitpid', side_effect=ChildProcessError), \
                mock.patch('os.kill', side_effect=self._record_kill), \
                mock.patch('signal.set_wakeup_fd', return_value=-1), \
                mock.patch('signal.signal',
                           side_effect=lambda n, h: self.handlers.__setitem__(
                               n, h)), \
                self.assertRaises(self._ChildExited):
            wsgi_gunicorn._supervise_per_port(
                lambda: (True, [6200]), self.logger,
                run_one_port, lambda: None, self.refusals.append)
        return exits

    def test_child_keeps_the_arbiter_boot_failure_code(self):
        # gunicorn's Arbiter.run() ends in sys.exit(3) when no worker boots
        def run_one_port(port, fd):
            raise SystemExit(3)

        self.assertEqual([3], self._run_child(run_one_port))

    def test_child_exits_zero_on_a_plain_sys_exit(self):
        def run_one_port(port, fd):
            raise SystemExit()

        self.assertEqual([0], self._run_child(run_one_port))

    def test_child_exits_one_on_a_non_int_exit_code(self):
        def run_one_port(port, fd):
            raise SystemExit('bind failed')

        self.assertEqual([1], self._run_child(run_one_port))


class _BuildCfgHarness(unittest.TestCase):
    """Runs run_wsgi far enough to grab the real build_cfg closure, so a
    test can drive a reload the way SwiftGunicornApp.reload() does.
    """

    def _capture_build_cfg(self, conf_values):
        captured = {}

        class FakeApp(object):
            def __init__(self, load_app, build_cfg, logger,
                         report_failure=None):
                captured['build_cfg'] = build_cfg
                captured['report_failure'] = report_failure

            def run(self):
                pass

        conf = {'__file__': 'x.conf'}
        patches = [
            mock.patch.object(wsgi_gunicorn, 'check_config_gunicorn',
                              return_value=(conf, mock.MagicMock(), {})),
            mock.patch.object(wsgi_gunicorn, 'SwiftGunicornApp', FakeApp),
            mock.patch.object(wsgi_gunicorn, 'appconfig',
                              side_effect=lambda *a, **kw: conf_values[0]),
            mock.patch.object(wsgi_gunicorn.constraints,
                              'reload_constraints'),
            mock.patch.object(wsgi_gunicorn, 'reload_storage_policies'),
            mock.patch.object(wsgi_gunicorn, '_binds_and_workers',
                              return_value=('0.0.0.0:6200', 2)),
            mock.patch.object(wsgi_gunicorn, 'clean_up_daemon_hygiene'),
            mock.patch.object(wsgi_gunicorn, '_tune_malloc'),
            mock.patch.object(wsgi_gunicorn, '_check_binds_bindable'),
            mock.patch.object(wsgi_gunicorn, '_check_can_bind'),
            mock.patch.object(wsgi_gunicorn, 'capture_stdio'),
            mock.patch.object(wsgi_gunicorn, 'systemd_notify'),
            # build_cfg stores the option in the module; restore it after
            mock.patch.object(wsgi_gunicorn, '_GRACEFUL_SHUTDOWN_TIMEOUT',
                              wsgi_gunicorn._DRAIN_UNBOUNDED),
            mock.patch.object(wsgi_gunicorn, '_CLIENT_TIMEOUT', None),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)
        wsgi_gunicorn.run_wsgi('x.conf', 'object-server')
        self.reload_constraints = wsgi_gunicorn.constraints.reload_constraints
        self.reload_policies = wsgi_gunicorn.reload_storage_policies
        return captured['build_cfg']


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestTopologyIsFixedAtStartup(_BuildCfgHarness):
    """One arbiter per port or a single arbiter is decided at startup; a
    reload that flips servers_per_port would leave one arbiter holding every
    listener, so it is rejected instead.
    """

    def test_every_refused_reload_raises_to_the_arbiter(self):
        app = wsgi_gunicorn.SwiftGunicornApp.__new__(
            wsgi_gunicorn.SwiftGunicornApp)
        app.swift_logger = mock.MagicMock()
        app.report_failure = mock.MagicMock()
        app.cfg = 'the running config'

        app.build_cfg = mock.Mock(side_effect=TopologyChanged('nope'))
        with self.assertRaises(TopologyChanged):
            app.reload()          # the arbiter reports this one itself
        self.assertEqual('the running config', app.cfg)
        self.assertEqual(0, app.report_failure.call_count)

        app.build_cfg = mock.Mock(side_effect=ValueError('bad bind'))
        with self.assertRaises(wsgi_gunicorn.ReloadRefused) as caught:
            app.reload()          # any other bad edit keeps the old config
        self.assertEqual('the running config', app.cfg)
        self.assertIsInstance(caught.exception.__cause__, ValueError)
        self.assertTrue(app.swift_logger.exception.called)
        # and swift-reload hears once that it did not happen
        self.assertEqual(1, app.report_failure.call_count)


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestGracefulShutdownTimeout(_BuildCfgHarness):
    """[DEFAULT] graceful_shutdown_timeout bounds the drain of a stopped
    worker (swift_run reads it from the module). Unset means no limit,
    like eventlet. The arbiter's own graceful_timeout stays short.
    """

    def test_unset_or_empty_drains_without_a_limit(self):
        holder = [{'graceful_shutdown_timeout': '30'}]
        build_cfg = self._capture_build_cfg(holder)
        for conf in ({}, {'graceful_shutdown_timeout': ''}):
            holder[0] = conf
            build_cfg()
            self.assertEqual(wsgi_gunicorn._DRAIN_UNBOUNDED,
                             wsgi_gunicorn._GRACEFUL_SHUTDOWN_TIMEOUT)
            holder[0] = {'graceful_shutdown_timeout': '30'}
            build_cfg()

    def test_a_value_bounds_the_drain(self):
        self._capture_build_cfg([{'graceful_shutdown_timeout': '30'}])()
        self.assertEqual(30, wsgi_gunicorn._GRACEFUL_SHUTDOWN_TIMEOUT)

    def test_zero_means_no_drain(self):
        self._capture_build_cfg([{'graceful_shutdown_timeout': '0'}])()
        self.assertEqual(0, wsgi_gunicorn._GRACEFUL_SHUTDOWN_TIMEOUT)

    def test_the_arbiter_keeps_a_short_graceful_timeout(self):
        # the arbiter waits this long in reload() and on a quick stop;
        # swift-init gives up on a stop after manager.KILL_WAIT
        cfg = self._capture_build_cfg(
            [{'graceful_shutdown_timeout': '30'}])()
        self.assertEqual(5, cfg.graceful_timeout)
        self.assertLess(cfg.graceful_timeout, KILL_WAIT)

    def test_a_bad_value_is_rejected(self):
        # run_wsgi validates the config before it hands out build_cfg, so
        # start valid and hand the bad value to the next (reload) call
        holder = [{}]
        build_cfg = self._capture_build_cfg(holder)
        for value in ('-1', 'abc'):
            holder[0] = {'graceful_shutdown_timeout': value}
            with self.assertRaises(ValueError) as cm:
                build_cfg()
            self.assertIn('graceful_shutdown_timeout', str(cm.exception))


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestKeepaliveTimeout(_BuildCfgHarness):
    """[DEFAULT] keepalive_timeout maps onto gunicorn's keepalive. Zero
    disables keepalive, like eventlet. gunicorn takes only whole seconds.
    """

    def test_unset_or_empty_uses_the_gunicorn_default(self):
        holder = [{}]
        build_cfg = self._capture_build_cfg(holder)
        for conf in ({}, {'keepalive_timeout': ''}):
            holder[0] = conf
            self.assertEqual(5, build_cfg().keepalive)

    def test_zero_disables_keepalive(self):
        cfg = self._capture_build_cfg([{'keepalive_timeout': '0'}])()
        self.assertEqual(0, cfg.keepalive)

    def test_a_whole_value_is_used(self):
        cfg = self._capture_build_cfg([{'keepalive_timeout': '30'}])()
        self.assertEqual(30, cfg.keepalive)

    def test_a_fraction_becomes_the_next_whole_second(self):
        cfg = self._capture_build_cfg([{'keepalive_timeout': '2.5'}])()
        self.assertEqual(3, cfg.keepalive)
        self.assertIsInstance(cfg.keepalive, int)

    def test_inf_is_clamped_like_a_long_timeout(self):
        # eventlet accepts inf; math.ceil(inf) would raise OverflowError
        cfg = self._capture_build_cfg([{'keepalive_timeout': 'inf'}])()
        self.assertEqual(wsgi_gunicorn._DRAIN_UNBOUNDED, cfg.keepalive)
        self.assertIsInstance(cfg.keepalive, int)

    def test_a_bad_value_is_rejected(self):
        # start valid and hand the bad value to the next (reload) call
        holder = [{}]
        build_cfg = self._capture_build_cfg(holder)
        for value in ('-1', 'abc'):
            holder[0] = {'keepalive_timeout': value}
            with self.assertRaises(ValueError) as cm:
                build_cfg()
            self.assertIn('keepalive_timeout', str(cm.exception))


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestReloadValidatesBeforeApplying(_BuildCfgHarness):
    """A reload gunicorn goes on to reject must not have changed anything
    outside the config it was building.
    """

    def test_a_bad_value_leaves_the_running_settings_alone(self):
        holder = [{'client_timeout': '30'}]
        build_cfg = self._capture_build_cfg(holder)
        build_cfg()
        self.assertEqual(30, wsgi_gunicorn._CLIENT_TIMEOUT)
        before = (self.reload_constraints.call_count,
                  self.reload_policies.call_count)

        holder[0] = {'client_timeout': '90', 'threads': 'sixteen'}
        with self.assertRaises(ValueError):
            build_cfg()

        self.assertEqual(30, wsgi_gunicorn._CLIENT_TIMEOUT)
        self.assertEqual(before, (self.reload_constraints.call_count,
                                  self.reload_policies.call_count))

    def test_constraints_read_by_the_reload_reach_the_request_limits(self):
        original = wsgi_gunicorn.constraints.MAX_HEADER_SIZE
        self.addCleanup(setattr, wsgi_gunicorn.constraints,
                        'MAX_HEADER_SIZE', original)
        build_cfg = self._capture_build_cfg([{}])
        self.reload_constraints.side_effect = lambda: setattr(
            wsgi_gunicorn.constraints, 'MAX_HEADER_SIZE', original + 100)

        cfg = build_cfg()

        self.assertEqual(original + 99, cfg.limit_request_field_size)

    def test_a_rejected_reload_never_reaches_the_workers(self):
        # Gunicorn asks the app for its new config before it touches
        # anything, so refusing there leaves the running server alone
        arbiter = wsgi_gunicorn._SwiftArbiter.__new__(
            wsgi_gunicorn._SwiftArbiter)
        arbiter._stats = {'reloads': 0}
        arbiter.log = mock.MagicMock()
        arbiter.cfg = mock.MagicMock(env={}, address=[])
        arbiter.app = mock.MagicMock()
        arbiter.app.reload.side_effect = TopologyChanged('needs a restart')
        touched = []
        arbiter.setup = lambda app: touched.append('setup')
        arbiter.spawn_worker = lambda: touched.append('spawn_worker')
        arbiter.manage_workers = lambda: touched.append('manage_workers')

        arbiter.reload()

        self.assertEqual([], touched)
        self.assertIn('needs a restart',
                      str(arbiter.log.error.call_args[0][-1]))
        # and swift-reload is told, rather than waiting for a readiness
        # that this reload is never going to send
        self.assertEqual(1, arbiter.app.report_failure.call_count)

    def test_a_bad_value_stops_the_arbiter_reload_too(self):
        # a topology change is not the only refusal: any config that does
        # not build must stop Arbiter.reload() before it replaces the workers
        app = wsgi_gunicorn.SwiftGunicornApp.__new__(
            wsgi_gunicorn.SwiftGunicornApp)
        app.swift_logger = mock.MagicMock()
        app.report_failure = mock.MagicMock()
        app.cfg = 'the running config'
        app.build_cfg = mock.Mock(side_effect=ValueError('bad threads'))
        arbiter = wsgi_gunicorn._SwiftArbiter.__new__(
            wsgi_gunicorn._SwiftArbiter)
        arbiter._stats = {'reloads': 0}
        arbiter.log = mock.MagicMock()
        arbiter.cfg = mock.MagicMock(env={}, address=[])
        arbiter.app = app
        touched = []
        arbiter.setup = lambda app: touched.append('setup')
        arbiter.spawn_worker = lambda: touched.append('spawn_worker')
        arbiter.manage_workers = lambda: touched.append('manage_workers')

        arbiter.reload()

        self.assertEqual([], touched)
        self.assertEqual('the running config', app.cfg)
        self.assertEqual(1, app.report_failure.call_count)
        app.swift_logger.exception.assert_called_once_with(
            'Ignoring invalid configuration during Gunicorn reload')

    def test_only_a_config_that_built_is_a_new_generation(self):
        holder = [{'servers_per_port': '0'}]
        build_cfg = self._capture_build_cfg(holder)
        read_fd, write_fd = os.pipe()
        self.addCleanup(os.close, read_fd)
        self.addCleanup(os.close, write_fd)

        def report(cfg):
            cfg.post_worker_init(mock.MagicMock())
            return os.read(read_fd, 64)

        running = build_cfg(6200, write_fd)
        first = report(running)

        holder[0] = {'servers_per_port': '0', 'threads': 'sixteen'}
        with self.assertRaises(ValueError):
            build_cfg(6200, write_fd)
        # gunicorn respawns the workers from the config it kept
        self.assertEqual(first, report(running))

        holder[0] = {'servers_per_port': '0'}
        self.assertNotEqual(first, report(build_cfg(6200, write_fd)))

    def test_reload_cannot_turn_servers_per_port_on(self):
        # the documented migration is enable-then-reload; under gunicorn
        # that would silently give one arbiter every listener
        holder = [{'servers_per_port': '0'}]
        build_cfg = self._capture_build_cfg(holder)
        build_cfg()                       # the running topology still applies

        holder[0] = {'servers_per_port': '2'}
        with self.assertRaises(TopologyChanged) as caught:
            build_cfg()
        self.assertIn('restart the server', str(caught.exception))


@unittest.skipIf(USE_EVENTLET, 'gunicorn is only used without eventlet')
class TestKeepaliveTimeoutLogging(unittest.TestCase):
    def setUp(self):
        wsgi_gunicorn.patch_gunicorn()
        from gunicorn.workers.gthread import ThreadWorker
        self.cls = ThreadWorker
        self.worker = ThreadWorker.__new__(ThreadWorker)
        self.worker.app = MagicMock()
        self.worker.app.swift_logger = debug_logger()
        self.worker.log = MagicMock()
        self.worker.poller = MagicMock()
        self.worker.nr_conns = 1
        self.conn = MagicMock()
        self.conn.client = ('1.2.3.4', 5678)
        self.worker.keepalived_conns = deque([self.conn])

    def test_an_expired_connection_is_logged(self):
        self.conn.timeout = time.monotonic() - 1
        self.cls.murder_keepalived(self.worker)
        self.assertEqual(
            ["Client timed out: ('1.2.3.4', 5678)"],
            self.worker.app.swift_logger.get_lines_for_level('debug'))
        self.assertEqual([], list(self.worker.keepalived_conns))

    def test_a_live_connection_is_not_logged(self):
        self.conn.timeout = time.monotonic() + 60
        self.cls.murder_keepalived(self.worker)
        self.assertEqual(
            [], self.worker.app.swift_logger.get_lines_for_level('debug'))
        self.assertEqual([self.conn], list(self.worker.keepalived_conns))
