"""Portal ?intent=interactive fast-path pub/sub + binary relay tests."""

import asyncio
import json
import time
import unittest
import urllib.error
import urllib.request

import websockets

import fakes
from fakes import PortalServer, recv_json

import server


class InteractiveLaneTest(fakes.AgentCase):
    ENV = dict(SPEACHES_WS='', INTERACTIVE_TOKEN='')

    async def _http(self, portal, path):
        url = f'http://127.0.0.1:{portal.port}{path}'

        def _fetch():
            with urllib.request.urlopen(url, timeout=3.0) as resp:
                return resp.status, resp.headers.get('Content-Type', ''), resp.read()

        return await asyncio.to_thread(_fetch)

    async def test_auto_room_fanout_late_join_and_latency(self):
        async with PortalServer() as portal:
            cap_ws = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=reel-test&role=capture&peer=cap-1'
            )
            state0 = await recv_json(cap_ws)
            self.assertEqual(state0['t'], 'room.state')
            self.assertEqual(state0['room'], 'reel-test')
            self.assertEqual(len(state0['d']['peers']), 1)

            # Capture publishes audio streams and adapter context before agent joins
            await cap_ws.send(json.dumps({
                't': 'audio.streams',
                'd': {'streams': [
                    {'id': 'mic', 'role': 'operator', 'triggers_agent': True},
                    {'id': 'vlc', 'role': 'media', 'triggers_agent': False},
                ]},
            }))
            adp_ws = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=reel-test&role=adapter&peer=vlc-1'
            )
            _ = await recv_json(adp_ws)  # room.state
            join_adp = await recv_json(cap_ws)
            self.assertEqual(join_adp['t'], 'peer.join')
            self.assertEqual(join_adp['d']['peer'], 'vlc-1')

            await adp_ws.send(json.dumps({
                't': 'adapter.context',
                'd': {'adapter': 'vlc+reel', 'title': 'intro.mp4', 'state': {'time_s': 8.4}},
            }))
            _ = await recv_json(cap_ws)  # adapter.context broadcast

            # Late-joining agent hydrates streams + adapter context in 1 RTT
            agt_ws = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=reel-test&role=agent&peer=ai-worker'
            )
            agt_state = await recv_json(agt_ws)
            self.assertEqual(agt_state['t'], 'room.state')
            self.assertEqual(len(agt_state['d']['streams']), 2)
            self.assertEqual(agt_state['d']['contexts']['vlc+reel']['state']['time_s'], 8.4)
            _ = await recv_json(cap_ws)  # peer.join ai-worker
            _ = await recv_json(adp_ws)  # peer.join ai-worker

            # Role-targeted routing + loopback latency check
            t0 = time.monotonic()
            await cap_ws.send(json.dumps({
                't': 'stt.final',
                'to': ['agent'],
                'd': {'stream_id': 'mic', 'role': 'operator', 'text': 'nudge bar up 20px'},
            }))
            msg = await recv_json(agt_ws)
            elapsed_ms = (time.monotonic() - t0) * 1000.0
            self.assertEqual(msg['t'], 'stt.final')
            self.assertEqual(msg['from'], 'cap-1')
            self.assertEqual(msg['role'], 'capture')
            self.assertEqual(msg['d']['text'], 'nudge bar up 20px')
            self.assertLess(elapsed_ms, 50.0)

            # Adapter should NOT have received the agent-only stt.final
            with self.assertRaises(asyncio.TimeoutError):
                await asyncio.wait_for(adp_ws.recv(), 0.08)

            # Active interactive room must not be marked idle
            room = server.ROOMS['reel-test']
            room.last_activity = 0
            self.assertNotIn('reel-test', server.idle_rooms())

            # Public room summary
            status, _, raw_pub = await self._http(portal, '/interactive/room/reel-test')
            self.assertEqual(status, 200)
            pub = json.loads(raw_pub.decode())
            self.assertTrue(pub['active'])
            self.assertTrue(pub['has_agent'])
            self.assertTrue(pub['has_capture'])
            self.assertIn('vlc+reel', pub['adapters'])

            await cap_ws.close()
            await adp_ws.close()
            await agt_ws.close()

    async def test_binary_frames_artifacts_and_reconnect_replace(self):
        async with PortalServer() as portal:
            cap_ws = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=bin-test&role=capture&peer=cap-1'
            )
            _ = await recv_json(cap_ws)
            agt_ws = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=bin-test&role=agent&peer=ai-1'
            )
            _ = await recv_json(agt_ws)
            _ = await recv_json(cap_ws)

            # Binary JPEG screenshot relay
            fake_jpg = b'\xff\xd8\xff\xe0FAKEJPEGDATA\xff\xd9'
            pkt = server.pack_interactive_binary(
                {'t': 'frame', 'id': 'f-1', 'mime': 'image/jpeg', 'w': 640, 'h': 360, 'to': ['agent']},
                fake_jpg,
            )
            await cap_ws.send(pkt)
            raw_bin = await asyncio.wait_for(agt_ws.recv(), 3.0)
            self.assertIsInstance(raw_bin, bytes)
            hdr, payload = server.unpack_interactive_binary(raw_bin)
            self.assertEqual(hdr['t'], 'frame')
            self.assertEqual(hdr['id'], 'f-1')
            self.assertEqual(hdr['from'], 'cap-1')
            self.assertEqual(payload, fake_jpg)

            # Chunked artifact upload -> artifact.ready -> HTTP GET
            part1 = b'ftypmp42' * 256
            part2 = b'mdatDATA' * 256
            await agt_ws.send(server.pack_interactive_binary(
                {'t': 'artifact.chunk', 'id': 'cut-1.mp4', 'name': 'cut-1.mp4', 'mime': 'video/mp4', 'reset': True, 'done': False},
                part1,
            ))
            await agt_ws.send(server.pack_interactive_binary(
                {'t': 'artifact.chunk', 'id': 'cut-1.mp4', 'name': 'cut-1.mp4', 'mime': 'video/mp4', 'done': True},
                part2,
            ))
            ready_cap = await recv_json(cap_ws)
            ready_agt = await recv_json(agt_ws)
            self.assertEqual(ready_cap['t'], 'artifact.ready')
            self.assertEqual(ready_agt['t'], 'artifact.ready')
            self.assertEqual(ready_cap['d']['size'], len(part1) + len(part2))

            status, ctype, body = await self._http(portal, ready_cap['d']['url'])
            self.assertEqual(status, 200)
            self.assertEqual(ctype, 'video/mp4')
            self.assertEqual(body, part1 + part2)

            # Reconnecting with same peer id replaces old socket cleanly
            cap_ws2 = await websockets.connect(
                f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=bin-test&role=capture&peer=cap-1'
            )
            _ = await recv_json(cap_ws2)
            with self.assertRaises(websockets.exceptions.ConnectionClosed):
                await asyncio.wait_for(cap_ws.recv(), 3.0)
            self.assertEqual(cap_ws.close_code, 4409)

            await cap_ws2.close()
            await agt_ws.close()
            server.ROOMS['bin-test'].interactive.cleanup()

    async def test_auth_token_and_bad_role(self):
        orig = server.INTERACTIVE_TOKEN
        server.INTERACTIVE_TOKEN = 'secret-xyz'
        try:
            async with PortalServer() as portal:
                bad = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=sec&role=ui&token=nope'
                )
                err = await recv_json(bad)
                self.assertEqual(err['code'], 'unauthorized')
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(bad.recv(), 3.0)
                self.assertEqual(bad.close_code, 4401)

                bad_role = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=sec&role=bogus&token=secret-xyz'
                )
                err2 = await recv_json(bad_role)
                self.assertEqual(err2['code'], 'bad_role')
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(bad_role.recv(), 3.0)
                self.assertEqual(bad_role.close_code, 4400)

                ok_ws = await websockets.connect(
                    f'ws://127.0.0.1:{portal.port}/?intent=interactive&room=sec&role=ui&token=secret-xyz'
                )
                snap = await recv_json(ok_ws)
                self.assertEqual(snap['t'], 'room.state')
                await ok_ws.close()
        finally:
            server.INTERACTIVE_TOKEN = orig

    def test_backpressure_preserves_control_frames(self):
        async def run():
            class DummyWS:
                async def send(self, _):
                    await asyncio.sleep(10)
                async def close(self, *_):
                    pass
            peer = server._InteractivePeer('slow-ui', 'ui', DummyWS())
            try:
                for i in range(server.INTERACTIVE_QUEUE_MAX + 10):
                    peer.enqueue(f'eph-{i}', ephemeral=True)
                peer.enqueue('ctrl-important', ephemeral=False)
                payloads = [p for p, _ in peer._buf]
                self.assertIn('ctrl-important', payloads)
                self.assertGreater(peer.dropped, 0)
            finally:
                await peer.close()

        asyncio.run(run())


if __name__ == '__main__':
    unittest.main()
