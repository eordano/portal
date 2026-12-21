"""Keep-alive HTTP(S) connection pool tests for server.py."""

import http.client
import http.server
import json
import os
import ssl
import sys
import threading
import time
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import server


class _KeepAliveHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, fmt, *args):
        pass

    def _reply(self):
        length = int(self.headers.get('Content-Length') or 0)
        if length:
            self.rfile.read(length)
        self.server.peer_ports.append(self.client_address[1])
        close = self.path.startswith('/close')
        status = 500 if self.path.startswith('/err') else 200
        body = json.dumps({'ok': status == 200, 'path': self.path}).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json')
        self.send_header('Content-Length', str(len(body)))
        if close:
            self.send_header('Connection', 'close')
            self.close_connection = True
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        self._reply()

    def do_POST(self):
        self._reply()


class _LoopbackKeepAliveServer:
    def __init__(self):
        self.httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0), _KeepAliveHandler)
        self.httpd.peer_ports = []
        self.port = self.httpd.server_address[1]
        self.host = f'127.0.0.1:{self.port}'
        self.thread = threading.Thread(target=self.httpd.serve_forever, daemon=True)

    def __enter__(self):
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.httpd.shutdown()
        self.httpd.server_close()
        self.thread.join(timeout=2)


class _ScriptedResponse:
    def __init__(self, status=200, body=b'{"ok":true}', headers=None, will_close=False):
        self.status = status
        self._body = body
        self._headers = list(headers or [])
        self.will_close = will_close

    def read(self):
        return self._body

    def getheaders(self):
        return self._headers


class _ScriptedConn:
    def __init__(self, factory, host):
        self.factory = factory
        self.host = host
        self.timeout = None
        self.closed = False
        self.requests = 0

    def request(self, method, path, body=None, headers=None):
        self.requests += 1
        step = self.factory.steps.pop(0)
        self._current = step
        if step.get('req_err'):
            raise step['req_err']

    def getresponse(self):
        step = self._current
        if step.get('resp_err'):
            raise step['resp_err']
        return step['resp']

    def close(self):
        if not self.closed:
            self.closed = True
            self.factory.closes += 1


class _ScriptedFactory:
    def __init__(self, steps):
        self.steps = list(steps)
        self.conns = []
        self.closes = 0

    def __call__(self, host, **kw):
        conn = _ScriptedConn(self, host)
        self.conns.append(conn)
        return conn


class HttpKeepAlivePoolTest(unittest.TestCase):
    def setUp(self):
        server._HTTP_POOL.clear()

    def tearDown(self):
        server._HTTP_POOL.clear()

    def test_request_json_and_upstream_reuse_live_keepalive_socket(self):
        with _LoopbackKeepAliveServer() as srv:
            r1 = server._request_json('GET', srv.host, '/one', {}, timeout=5, tls=False)
            r2 = server._request_json('GET', srv.host, '/two', {}, timeout=5, tls=False)
            self.assertEqual(r1['path'], '/one')
            self.assertEqual(r2['path'], '/two')
            self.assertEqual(len(srv.httpd.peer_ports), 2)
            self.assertEqual(srv.httpd.peer_ports[0], srv.httpd.peer_ports[1],
                             'second _request_json call should reuse the pooled TCP connection')

            with mock.patch.object(server, 'UPSTREAM_HOSTS', [f'http://{srv.host}']):
                s1, b1, _ = server.upstream('GET', '/up1', None, {})
                s2, b2, _ = server.upstream('GET', '/up2', None, {})
            self.assertEqual((s1, s2), (200, 200))
            self.assertEqual(json.loads(b1)['path'], '/up1')
            self.assertEqual(json.loads(b2)['path'], '/up2')
            self.assertEqual(len(set(srv.httpd.peer_ports)), 1,
                             'upstream() and _request_json() should share the same plaintext pool bucket')

    def test_connection_close_and_error_responses_discard_socket(self):
        with _LoopbackKeepAliveServer() as srv:
            server._request_json('GET', srv.host, '/close', {}, timeout=5, tls=False)
            server._request_json('GET', srv.host, '/after-close', {}, timeout=5, tls=False)
            self.assertNotEqual(srv.httpd.peer_ports[0], srv.httpd.peer_ports[1],
                                'Connection: close response must not be returned to the pool')

            with self.assertRaises(Exception):
                server._request_json('GET', srv.host, '/err', {}, timeout=5, tls=False)
            server._request_json('GET', srv.host, '/after-err', {}, timeout=5, tls=False)
            self.assertNotEqual(srv.httpd.peer_ports[2], srv.httpd.peer_ports[3],
                                '5xx error response must discard the pooled connection')

    def test_idle_ttl_evicts_and_closes_expired_connections(self):
        pool = server._KeepAlivePool(maxsize=4, idle_ttl=45.0)
        factory = _ScriptedFactory([
            {'resp': _ScriptedResponse()},
            {'resp': _ScriptedResponse()},
        ])
        now = [1000.0]
        with mock.patch('http.client.HTTPSConnection', factory), \
             mock.patch.object(server.time, 'monotonic', side_effect=lambda: now[0]):
            server._pooled_request('GET', 'api.test', '/a', pool=pool)
            self.assertEqual(len(factory.conns), 1)
            self.assertEqual(factory.closes, 0)

            now[0] += 46.0
            server._pooled_request('GET', 'api.test', '/b', pool=pool)
            self.assertEqual(len(factory.conns), 2)
            self.assertEqual(factory.closes, 1, 'expired idle connection must be closed and replaced')

    def test_pool_maxsize_caps_bucket_and_isolates_ctx_keys(self):
        pool = server._KeepAlivePool(maxsize=4, idle_ttl=45.0)
        ctx_a = ssl.create_default_context()
        ctx_b = ssl.create_default_context()
        factory = _ScriptedFactory([])
        with mock.patch('http.client.HTTPSConnection', factory):
            conns_a = [pool.acquire('api.test', 10, ctx=ctx_a, tls=True) for _ in range(5)]
            for conn, key, _ in conns_a:
                pool.release(key, conn)
            self.assertEqual(factory.closes, 1, '5th released conn must overflow maxsize=4 and close')

            conn_b, _, reused_b = pool.acquire('api.test', 10, ctx=ctx_b, tls=True)
            self.assertFalse(reused_b, 'different SSLContext must use a distinct pool bucket')
            conn_b.close()

    def test_stale_socket_retry_for_idempotent_and_pre_body_only(self):
        pool = server._KeepAlivePool(maxsize=4, idle_ttl=45.0)

        # 1) Idempotent GET retries once on RemoteDisconnected during getresponse()
        factory = _ScriptedFactory([
            {'resp': _ScriptedResponse(body=b'{"n":1}')},
            {'resp_err': http.client.RemoteDisconnected('peer closed')},
            {'resp': _ScriptedResponse(body=b'{"n":2}')},
        ])
        with mock.patch('http.client.HTTPSConnection', factory):
            s1, b1, _ = server._pooled_request('GET', 'api.test', '/1', pool=pool)
            s2, b2, _ = server._pooled_request('GET', 'api.test', '/2', pool=pool)
        self.assertEqual((s1, b1), (200, b'{"n":1}'))
        self.assertEqual((s2, b2), (200, b'{"n":2}'))
        self.assertEqual(len(factory.conns), 2)
        self.assertEqual(factory.closes, 1)

        # 2) Non-idempotent POST retries once on BrokenPipeError during request() (before body write)
        pool.clear()
        factory2 = _ScriptedFactory([
            {'resp': _ScriptedResponse(body=b'{"ok":1}')},
            {'req_err': BrokenPipeError('stale pipe')},
            {'resp': _ScriptedResponse(body=b'{"ok":2}')},
        ])
        with mock.patch('http.client.HTTPSConnection', factory2):
            server._pooled_request('POST', 'api.test', '/p1', body=b'{}', pool=pool)
            s, b, _ = server._pooled_request('POST', 'api.test', '/p2', body=b'{}', pool=pool)
        self.assertEqual((s, b), (200, b'{"ok":2}'))
        self.assertEqual(len(factory2.conns), 2)

        # 3) Non-idempotent POST with body does NOT retry on RemoteDisconnected during getresponse()
        pool.clear()
        factory3 = _ScriptedFactory([
            {'resp': _ScriptedResponse(body=b'{"ok":1}')},
            {'resp_err': http.client.RemoteDisconnected('closed after body')},
        ])
        with mock.patch('http.client.HTTPSConnection', factory3):
            server._pooled_request('POST', 'api.test', '/p1', body=b'{"a":1}', pool=pool)
            with self.assertRaises(http.client.RemoteDisconnected):
                server._pooled_request('POST', 'api.test', '/p2', body=b'{"a":2}', pool=pool)
        self.assertEqual(len(factory3.conns), 1, 'must not replay POST with body after request() completed')


if __name__ == '__main__':
    unittest.main()
