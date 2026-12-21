"""Portal room N5 pane & grant-gated WebSocket lane tests."""

import asyncio
import json
import unittest
from unittest import mock
import urllib.request
from urllib.parse import parse_qs, urlparse

import websockets
from websockets.asyncio.server import serve as ws_serve

import fakes
from fakes import PortalServer, recv_json

import server


class N5UrlValidationTest(unittest.TestCase):
    def test_ws_url_allows_tailnet_and_blocks_ssrf(self):
        self.assertTrue(server.validate_n5_ws_url('ws://100.100.0.10:9500/ws')[0])
        self.assertTrue(server.validate_n5_ws_url('wss://100.127.0.5:9500/ws')[0])
        self.assertTrue(server.validate_n5_ws_url('ws://[fd7a:115c:a1e0::1]:9500/ws')[0])
        with mock.patch.object(server, '_N5_TAILNET_SUFFIXES', ('.tailnet.example',)):
            self.assertTrue(server.validate_n5_ws_url('wss://workstation.tailnet.example:9500/ws')[0])
        self.assertTrue(server.validate_n5_ws_url('ws://127.0.0.1:9500/ws', allow_loopback=True)[0])

        self.assertFalse(server.validate_n5_ws_url('ws://169.254.169.254/latest/meta-data')[0])
        self.assertFalse(server.validate_n5_ws_url('ws://8.8.8.8:9500/ws')[0])
        self.assertFalse(server.validate_n5_ws_url('wss://evil.example.com/ws')[0])
        self.assertFalse(server.validate_n5_ws_url('ws://192.168.1.50:9500/ws')[0])
        self.assertFalse(server.validate_n5_ws_url('http://100.100.0.10:9500/ws')[0])
        self.assertFalse(server.validate_n5_ws_url('ws://user:pass@100.100.0.10:9500/ws')[0])
        self.assertFalse(server.validate_n5_ws_url('ws://127.0.0.1:9500/ws', allow_loopback=False)[0])

    def test_embed_url_allows_relative_and_tailnet_and_blocks_dangerous_schemes(self):
        self.assertTrue(server.validate_n5_embed_url('/n5?embed=1&host=workstation')[0])
        with mock.patch.object(server, '_N5_TAILNET_SUFFIXES', ('.tailnet.example',)):
            self.assertTrue(server.validate_n5_embed_url('https://app.tailnet.example/n5?embed=1')[0])
        self.assertTrue(server.validate_n5_embed_url('http://127.0.0.1:3000/n5?embed=1', allow_loopback=True)[0])
        self.assertFalse(server.validate_n5_embed_url('javascript:alert(1)')[0])
        self.assertFalse(server.validate_n5_embed_url('//evil.example.com/n5')[0])
        self.assertFalse(server.validate_n5_embed_url('https://evil.example.com/n5')[0])
        self.assertFalse(server.validate_n5_embed_url('http://169.254.169.254/n5')[0])


class N5RoomLaneTest(fakes.AgentCase):
    ENV = dict(SPEACHES_WS='', N5_ALLOW_LOOPBACK=True, N5_HOST_TOKEN='')

    async def _http_json(self, portal, path):
        url = f'http://127.0.0.1:{portal.port}{path}'

        def _fetch():
            with urllib.request.urlopen(url, timeout=3.0) as resp:
                return resp.status, json.loads(resp.read().decode())

        return await asyncio.to_thread(_fetch)

    async def test_attach_grant_gating_proxy_readonly_and_detach(self):
        received_upstream = []
        seen_groups = []

        async def fake_n5d(ws):
            q = parse_qs(urlparse(ws.request.path).query)
            group = (q.get('group') or [''])[0]
            seen_groups.append(group)
            await ws.send(json.dumps({
                'type': 'snapshot',
                'host': 'workstation',
                'rev': 1,
                'graph': {'nodes': [{'id': 1, 'kind': 'Session', 'title': 'claude', 'x': 0, 'y': 0}], 'wires': [], 'group': group},
                'rows': {},
                'digest': None,
            }))
            async for raw in ws:
                msg = json.loads(raw)
                received_upstream.append(msg)
                await ws.send(json.dumps({'type': 'delta', 'rev': 2, 'host': 'workstation'}))

        async with ws_serve(fake_n5d, '127.0.0.1', 0) as upstream_srv:
            up_port = upstream_srv.sockets[0].getsockname()[1]
            upstream_url = f'ws://127.0.0.1:{up_port}/ws'

            async with PortalServer() as portal:
                # 1. Before attachment: GET /n5/room/desk returns attached=False
                status, body = await self._http_json(portal, '/n5/room/desk')
                self.assertEqual(status, 200)
                self.assertFalse(body['attached'])

                # 2. Host attaches scoped Fractal Group with readonly=True
                host_ws = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=n5&room=desk&role=host'
                )
                init_status = await recv_json(host_ws)
                self.assertEqual(init_status['type'], 'n5_status')
                self.assertFalse(init_status['attached'])

                await host_ws.send(json.dumps({
                    'type': 'n5_attach',
                    'host': 'workstation',
                    'group': 'fractal-alpha',
                    'ws_url': upstream_url,
                    'embed_url': '/n5?embed=1&host=workstation&group=fractal-alpha',
                    'readonly': True,
                }))
                attached = await recv_json(host_ws)
                self.assertEqual(attached['type'], 'n5_attached')
                self.assertTrue(attached['attached'])
                self.assertEqual(attached['group'], 'fractal-alpha')
                grant = attached['grant_token']
                self.assertTrue(grant.startswith('n5g_'))

                # 3. Public HTTP metadata never exposes ws_url or grant_token
                status, pub = await self._http_json(portal, '/n5/room/desk')
                self.assertEqual(status, 200)
                self.assertTrue(pub['attached'])
                self.assertEqual(pub['host'], 'workstation')
                self.assertEqual(pub['group'], 'fractal-alpha')
                self.assertTrue(pub['ws_lane'])
                self.assertTrue(pub['readonly'])
                self.assertTrue(pub['requires_grant'])
                self.assertNotIn('ws_url', pub)
                self.assertNotIn('grant_token', pub)

                # 4. Guest without valid grant is rejected with 4401
                bad_ws = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=n5&room=desk&token=wrong'
                )
                err = await recv_json(bad_ws)
                self.assertEqual(err['type'], 'error')
                self.assertEqual(err['code'], 'unauthorized')
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(bad_ws.recv(), 3.0)
                self.assertEqual(bad_ws.close_code, 4401)

                # 5. Guest with valid grant receives snapshot scoped to group, and readonly blocks press
                guest_ws = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=n5&room=desk&token={grant}'
                )
                snap = await recv_json(guest_ws)
                self.assertEqual(snap['type'], 'snapshot')
                self.assertEqual(snap['graph']['group'], 'fractal-alpha')
                self.assertEqual(seen_groups, ['fractal-alpha'])

                await guest_ws.send(json.dumps({'type': 'press', 'node_id': 1, 'row': 0, 'part': 0}))
                ro_err = await recv_json(guest_ws)
                self.assertEqual(ro_err['type'], 'error')
                self.assertEqual(ro_err['code'], 'readonly')
                self.assertEqual(received_upstream, [])

                # Read-only refresh frame IS forwarded upstream
                await guest_ws.send(json.dumps({'type': 'refresh'}))
                delta = await recv_json(guest_ws)
                self.assertEqual(delta['type'], 'delta')
                self.assertEqual(received_upstream, [{'type': 'refresh'}])
                await guest_ws.close()

                # 6. Re-attach with readonly=False allows press
                await host_ws.send(json.dumps({
                    'type': 'n5_attach',
                    'host': 'workstation',
                    'group': 'fractal-alpha',
                    'ws_url': upstream_url,
                    'readonly': False,
                    'grant_token': 'custom-grant-123',
                }))
                rw_attached = await recv_json(host_ws)
                self.assertFalse(rw_attached['readonly'])

                rw_ws = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=n5&room=desk&token=custom-grant-123'
                )
                _ = await recv_json(rw_ws)
                await rw_ws.send(json.dumps({'type': 'press', 'node_id': 1, 'row': 0, 'part': 2}))
                delta2 = await recv_json(rw_ws)
                self.assertEqual(delta2['type'], 'delta')
                self.assertEqual(received_upstream[-1], {'type': 'press', 'node_id': 1, 'row': 0, 'part': 2})
                await rw_ws.close()

                # 7. Host detach clears room config
                await host_ws.send(json.dumps({'type': 'n5_detach'}))
                detached = await recv_json(host_ws)
                self.assertEqual(detached['type'], 'n5_detached')
                _, after = await self._http_json(portal, '/n5/room/desk')
                self.assertFalse(after['attached'])
                await host_ws.close()


if __name__ == '__main__':
    unittest.main()
