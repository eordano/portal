"""The ?intent=audio&listen=1 lane: playback-only, no ASR path at all."""

import asyncio
import base64
import json
import unittest
from unittest import mock

import websockets
from websockets.asyncio.client import connect

import fakes
from fakes import (TURN_DONE, REPLY, WHOLE, FakeHTTPS, FakeSpeaches, PortalServer,
                   collect_until_any, open_chat, recv_json)

import server

from test_audio import SESSION_UPDATE
from test_chat import final, kinds, text_stream


async def drain_all(ws, seconds=5.0, settle=0.5):
    """Every frame until the lane goes quiet after a speak_idle, binary kept
    as bytes, arrival order intact. speak_idle marks a momentarily empty
    queue, not the end of the reply, so a settle window guards against
    returning between two chunks."""
    out = []
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while True:
        idle = (out and isinstance(out[-1], dict)
                and out[-1].get('t') == 'speak_idle')
        left = deadline - loop.time()
        if left <= 0:
            return out
        try:
            msg = await asyncio.wait_for(ws.recv(),
                                         min(left, settle) if idle else left)
        except asyncio.TimeoutError:
            return out
        out.append(msg if isinstance(msg, bytes) else json.loads(msg))


class ListenCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEAK_MIN_CHARS=10)
        self.env.start()
        self.addCleanup(self.env.stop)

    async def open_listen(self, portal, speaches, room):
        ws = await connect('%s/?intent=audio&room=%s&listen=1'
                           % (portal.url, room), ping_interval=None)
        self.assertEqual(await speaches.take(), SESSION_UPDATE)
        return ws


class ListenLaneTest(ListenCase):
    async def test_no_transcription_session_and_binary_is_dropped(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_listen(portal, speaches, 'l1')
                self.assertEqual(speaches.paths,
                                 ['/v1/realtime?intent=conversation'])
                self.assertEqual(speaches.opens, 1)
                await ws.send(b'\x01\x02' * 256)
                await ws.send(b'\x03\x04')
                await ws.send(json.dumps({"t": "tune",
                                          "silence_duration_ms": 800}))
                ev = await speaches.take_type('session.update')
                self.assertEqual(
                    ev['session']['turn_detection']['silence_duration_ms'], 800,
                    'the tune must be the next upstream event: any '
                    'input_audio_buffer.append before it means listen-lane '
                    'PCM reached the transcriber')
                appended = [e for e in speaches.events
                            if e['type'] == 'input_audio_buffer.append']
                self.assertEqual(appended, [])
                await ws.close()

    async def test_a_reply_is_synthesised_onto_the_listen_lane(self):
        pcm = b'\x10\x20' * 480
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(audio=pcm) as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'l2')
                listen = await self.open_listen(portal, speaches, 'l2')
                await chat.send(json.dumps({"t": "chat", "text": "how long"}))
                frames = await collect_until_any(chat, TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                self.assertEqual(final(frames), WHOLE)

                got = await drain_all(listen, 1.5)
                said = [f['text'] for f in got
                        if isinstance(f, dict) and f.get('t') == 'speaking']
                self.assertEqual(''.join(said), WHOLE,
                                 'the announced chunks must reconstruct the '
                                 'reply on the listen lane exactly as on a mic '
                                 'lane')
                audio = [f for f in got if isinstance(f, bytes)]
                self.assertEqual(audio, [pcm] * len(said),
                                 'each spoken chunk streams its PCM as binary')
                self.assertEqual(got[-1], {"t": "speak_idle"})
                pairs = [e for e in speaches.events
                         if e['type'] == 'conversation.item.create']
                self.assertEqual(''.join(p['item']['content'][0]['text']
                                         for p in pairs), WHOLE)
                await listen.close()
                await chat.close()

    async def test_speak_stop_cuts_the_reply_mid_synthesis(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(auto_done=False) as speaches, \
                PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'l3')
                listen = await self.open_listen(portal, speaches, 'l3')
                await chat.send(json.dumps({"t": "chat", "text": "how long"}))
                await collect_until_any(chat, TURN_DONE)
                await speaches.take_type('response.create')

                await listen.send(json.dumps({"t": "speak_stop"}))
                self.assertEqual((await speaches.take())['type'],
                                 'response.cancel')
                self.assertTrue(server.ROOMS['l3'].speak_q.empty())
                await speaches.send({
                    "type": "response.done",
                    "response": {"id": "resp_1", "status": "cancelled"}})
                control = await fakes.collect_until(listen, 'speak_cancelled')
                self.assertEqual(control[-1], {"t": "speak_cancelled"})
                self.assertIsNone(await speaches.quiet(0.5),
                                  'the dropped chunks must not be spoken '
                                  'after a stop')
                await listen.close()
                await chat.close()

    async def test_tune_voice_reaches_the_synthesis_session(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_listen(portal, speaches, 'l4')
                await ws.send(json.dumps({"t": "tune", "voice": "af_heart"}))
                ev = await speaches.take_type('session.update')
                self.assertEqual(ev['session']['voice'], 'af_heart')
                self.assertEqual(await recv_json(ws),
                                 {"t": "tuned", "voice": "af_heart",
                                  "rate": 1.0})
                await ws.close()

    async def test_auto_is_the_mic_owners_switch_not_the_listeners(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_listen(portal, speaches, 'l5')
                await ws.send(json.dumps({"t": "auto", "on": False}))
                await ws.send(json.dumps({"t": "speak", "on": False}))
                self.assertEqual((await speaches.take())['type'],
                                 'response.cancel')
                self.assertTrue(server.ROOMS['l5'].auto,
                                'a listen lane may not flip auto-answer for '
                                'the mic that reopens later')
                self.assertFalse(server.ROOMS['l5'].speak_on)
                await ws.close()

    async def test_a_listen_lane_switches_meta_mode_on(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url), \
                 mock.patch.object(server, 'META_ON', True):
                chat = await open_chat(portal, 'l6')
                listen = await self.open_listen(portal, speaches, 'l6')
                await chat.send(json.dumps({"t": "chat", "text": "hi"}))
                frames = await collect_until_any(chat, TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                await listen.close()
                await chat.close()
        offered = self.fake.requests[0]['payload']['tools']
        self.assertEqual([t['function']['name'] for t in offered],
                         ['say', 'tune_voice', 'end_turn', 'now',
                          'set_reminder', 'set_turn_detection', 'hold',
                          'resume', 'chime'],
                         'a listen-only lane is still the voice scenario, so '
                         'it enables meta mode like a mic lane does')

    async def test_a_listen_newcomer_is_refused_while_a_mic_is_live(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                mic = await portal.connect('audio', 'l7')
                self.assertEqual(await speaches.take(), SESSION_UPDATE)
                listen = await connect('%s/?intent=audio&room=l7&listen=1'
                                       % (portal.url,), ping_interval=None)
                self.assertEqual(await recv_json(listen),
                                 {"t": "evicted", "by": "mic"})
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(listen.recv(), 3.0)
                self.assertEqual(speaches.opens, 1,
                                 'a refused listen lane must not open an '
                                 'upstream of its own')
                await mic.send(b'\x01\x02')
                ev = await speaches.take_type('input_audio_buffer.append')
                self.assertEqual(base64.b64decode(ev['audio']), b'\x01\x02',
                                 'the mic lane survives untouched, so its '
                                 'audio still reaches the transcriber')
                self.assertIsNotNone(server.ROOMS['l7'].audio)
                self.assertFalse(server.ROOMS['l7'].audio_listen)
                await mic.close()

    async def test_upstream_failure_reports_audio_err(self):
        async with PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', 'ws://127.0.0.1:9'):
                ws = await connect('%s/?intent=audio&room=l9&listen=1'
                                   % portal.url, ping_interval=None)
                msg = await recv_json(ws)
                self.assertEqual(msg['t'], 'audio_err')
                await ws.close()

    async def test_disconnect_restores_the_plain_text_room(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'l8')
                listen = await self.open_listen(portal, speaches, 'l8')
                await listen.close()
                await asyncio.wait_for(speaches.disconnected.wait(), 3.0)
                self.assertIsNone(server.ROOMS['l8'].audio)

                await chat.send(json.dumps({"t": "chat", "text": "hi"}))
                frames = await collect_until_any(chat, TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                self.assertEqual(final(frames), WHOLE)
                self.assertTrue(server.ROOMS['l8'].speak_q.empty())
                self.assertNotIn('tools', self.fake.requests[-1]['payload'])
                await chat.close()


if __name__ == '__main__':
    unittest.main()
