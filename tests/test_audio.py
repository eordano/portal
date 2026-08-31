"""The ?intent=audio proxy: base64 up, binary down, and the speak queue."""

import asyncio
import base64
import json
import unittest
from unittest import mock

import websockets

import fakes
from fakes import (TURN_DONE, REPLY, WHOLE, FakeHTTPS, FakeSpeaches, PortalServer,
                   collect_until_any, open_chat, recv_binary, recv_json)

import server

from test_chat import deltas, final, kinds, text_stream

SESSION_UPDATE = {
    "type": "session.update",
    "session": {
        "turn_detection": {"type": "server_vad", "create_response": False,
                           "interrupt_response": True},
        "input_audio_format": "pcm16",
        "output_audio_format": "pcm16",
        "speed": 1.0,
    },
}


def transcript_event(text):
    return {"type": "conversation.item.input_audio_transcription.completed",
            "item_id": "item_user_1", "transcript": text}


class AudioCase(unittest.IsolatedAsyncioTestCase):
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

    async def open_audio(self, portal, speaches, room):
        ws = await portal.connect('audio', room)
        self.assertEqual(await speaches.take(), SESSION_UPDATE)
        return ws

    def speak_pairs(self, events):
        """Every (item.create, response.create) adjacency in arrival order."""
        pairs = []
        for i, ev in enumerate(events):
            if ev.get('type') != 'conversation.item.create':
                continue
            nxt = events[i + 1] if i + 1 < len(events) else {}
            pairs.append((ev, nxt))
        return pairs


class SessionSetupTest(AudioCase):
    async def test_session_update_matches_the_contract(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'a1')
                self.assertEqual(speaches.paths,
                                 ['/v1/realtime?intent=conversation'])
                await ws.close()

    async def test_missing_upstream_reports_audio_err(self):
        async with PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', ''):
                ws = await portal.connect('audio', 'a2')
                msg = await recv_json(ws)
                self.assertEqual(msg['t'], 'audio_err')
                await ws.close()

    async def test_browser_disconnect_closes_the_upstream_socket(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'a3')
                await ws.close()
                await asyncio.wait_for(speaches.disconnected.wait(), 3.0)
                self.assertEqual(speaches.closes, 1)
                self.assertIsNone(server.ROOMS['a3'].audio)

    async def test_second_audio_socket_evicts_the_first(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                first = await self.open_audio(portal, speaches, 'a4')
                second = await self.open_audio(portal, speaches, 'a4')
                self.assertEqual(await recv_json(first),
                                 {"t": "evicted", "by": "mic"})
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(first.recv(), 3.0)
                await second.send(b'\x01\x02')
                ev = await speaches.take_type('input_audio_buffer.append')
                self.assertEqual(base64.b64decode(ev['audio']), b'\x01\x02')
                self.assertIsNotNone(server.ROOMS['a4'].audio)
                self.assertEqual(speaches.opens, 2)
                await second.close()


class AudioLanesTest(AudioCase):
    async def test_browser_pcm_becomes_base64_append(self):
        pcm = bytes(range(256)) * 4
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b1')
                await ws.send(pcm)
                ev = await speaches.take()
                self.assertEqual(ev['type'], 'input_audio_buffer.append')
                self.assertEqual(base64.b64decode(ev['audio']), pcm)
                await ws.close()

    async def test_output_audio_delta_reaches_the_browser_as_binary(self):
        pcm = b'\x10\x20' * 512
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b2')
                await speaches.send({
                    "type": "response.output_audio.delta",
                    "response_id": "resp_1", "item_id": "item_x",
                    "delta": base64.b64encode(pcm).decode('ascii')})
                self.assertEqual(await recv_binary(ws), pcm)
                await ws.close()

    async def test_vad_edges_become_control_frames(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b3')
                await speaches.send({"type": "input_audio_buffer.speech_started"})
                self.assertEqual(await recv_json(ws), {"t": "speech_started"})
                await speaches.send({"type": "input_audio_buffer.speech_stopped"})
                self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
                await ws.close()

    async def test_replacing_partials_reach_the_browser(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b4')
                for said in ('how long', 'how long did'):
                    await speaches.send({
                        "type": "input_audio_buffer.partial_transcription",
                        "item_id": "item_user_1", "transcript": said})
                    self.assertEqual(await recv_json(ws),
                                     {"t": "partial", "text": said})
                await ws.close()

    async def test_streamed_partials_accumulate_into_the_utterance(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b5')
                seen = []
                for piece in ('how ', 'long ', 'did it take'):
                    await speaches.send({
                        "type": "conversation.item.input_audio_transcription.delta",
                        "item_id": "item_user_1", "delta": piece})
                    seen.append((await recv_json(ws))['text'])
                self.assertEqual(seen, ['how ', 'how long ', 'how long did it take'])
                await ws.close()

    async def test_a_new_utterance_does_not_inherit_the_last_partial(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b6')
                await speaches.send({
                    "type": "conversation.item.input_audio_transcription.delta",
                    "item_id": "item_user_1", "delta": "how long"})
                self.assertEqual((await recv_json(ws))['text'], 'how long')
                await speaches.send({"type": "input_audio_buffer.speech_started"})
                self.assertEqual(await recv_json(ws), {"t": "speech_started"})
                await speaches.send({
                    "type": "conversation.item.input_audio_transcription.delta",
                    "item_id": "item_user_1", "delta": "and then"})
                self.assertEqual(await recv_json(ws),
                                 {"t": "partial", "text": "and then"})
                await ws.close()

    async def test_blank_partials_are_not_forwarded(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 'b7')
                await speaches.send({
                    "type": "input_audio_buffer.partial_transcription",
                    "item_id": "item_user_1", "transcript": "  "})
                await speaches.send({"type": "input_audio_buffer.speech_stopped"})
                self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
                await ws.close()


    async def test_an_empty_transcript_is_reported_not_dropped(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'b8')
                audio = await self.open_audio(portal, speaches, 'b8')
                await speaches.send(transcript_event('   '))
                self.assertEqual(await recv_json(audio), {"t": "heard_nothing"})
                self.assertEqual(await fakes.drain_for(chat, 0.4), [],
                                 'nothing was said, so no turn may be started')
                self.assertEqual(self.fake.requests, [])
                await audio.close()
                await chat.close()


class TuningTest(AudioCase):
    async def test_tuning_reaches_the_upstream_as_a_session_update(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 't1')
                await ws.send(json.dumps({
                    "t": "tune", "threshold": 0.4,
                    "silence_duration_ms": 800, "prefix_padding_ms": 400,
                    "voice": "af_heart"}))
                ev = await speaches.take_type('session.update')
                self.assertEqual(ev['session']['turn_detection'], {
                    "type": "server_vad", "create_response": False,
                    "interrupt_response": True, "threshold": 0.4,
                    "silence_duration_ms": 800, "prefix_padding_ms": 400})
                self.assertEqual(ev['session']['voice'], 'af_heart')
                self.assertEqual(await recv_json(ws), {
                    "t": "tuned", "threshold": 0.4, "prefix_padding_ms": 400,
                    "silence_duration_ms": 800, "voice": "af_heart",
                    "rate": 1.0})
                await ws.close()

    async def test_out_of_range_tuning_is_clamped_not_refused(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 't2')
                await ws.send(json.dumps({
                    "t": "tune", "threshold": 9, "silence_duration_ms": 99999,
                    "prefix_padding_ms": -5, "voice": "../etc/passwd"}))
                ev = await speaches.take_type('session.update')
                td = ev['session']['turn_detection']
                self.assertEqual((td['threshold'], td['silence_duration_ms'],
                                  td['prefix_padding_ms']), (1.0, 5000, 0))
                self.assertNotIn('voice', ev['session'],
                                 'a voice id that is not a plain name must be dropped')
                await ws.close()

    async def test_tuning_survives_a_reconnect_of_the_audio_socket(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                first = await self.open_audio(portal, speaches, 't3')
                await first.send(json.dumps({"t": "tune",
                                             "silence_duration_ms": 800}))
                await speaches.take_type('session.update')
                await first.close()
                second = await portal.connect('audio', 't3')
                ev = await speaches.take_type('session.update')
                self.assertEqual(ev['session']['turn_detection']['silence_duration_ms'],
                                 800, 'a reconnect must not silently revert the '
                                      'turn detection the room was tuned to')
                await second.close()

    async def test_unset_tuning_leaves_the_stock_session(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                ws = await self.open_audio(portal, speaches, 't4')
                await ws.send(json.dumps({"t": "tune", "threshold": "",
                                          "silence_duration_ms": None,
                                          "voice": ""}))
                ev = await speaches.take_type('session.update')
                self.assertEqual(ev, SESSION_UPDATE)
                await ws.close()


class AutoAnswerTest(AudioCase):
    async def test_auto_off_hands_the_utterance_back_as_text(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'n1')
                audio = await self.open_audio(portal, speaches, 'n1')
                await audio.send(json.dumps({"t": "auto", "on": False}))
                await asyncio.sleep(0.1)
                await speaches.send(transcript_event('how long did it take'))

                self.assertEqual(await recv_json(audio),
                                 {"t": "dictated", "text": 'how long did it take'})
                self.assertEqual(await fakes.drain_for(chat, 0.4), [],
                                 'auto-answer is off, so nothing may reach the room')
                self.assertEqual(self.fake.requests, [])
                self.assertIsNone(await speaches.quiet(0.3),
                                  'nothing was answered, so nothing may be spoken')
                self.assertEqual(server.ROOMS['n1'].history, [])
                await audio.close()
                await chat.close()

    async def test_auto_back_on_answers_again(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'n2')
                audio = await self.open_audio(portal, speaches, 'n2')
                await audio.send(json.dumps({"t": "auto", "on": False}))
                await audio.send(json.dumps({"t": "auto", "on": True}))
                await asyncio.sleep(0.1)
                await speaches.send(transcript_event('how long did it take'))

                frames = await collect_until_any(chat, TURN_DONE)
                self.assertIn({"t": "chat_user", "text": 'how long did it take'},
                              frames)
                self.assertEqual(final(frames), WHOLE)
                await audio.close()
                await chat.close()

    async def test_speak_off_answers_in_text_only(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'm1')
                audio = await self.open_audio(portal, speaches, 'm1')
                await audio.send(json.dumps({"t": "speak", "on": False}))
                self.assertEqual((await speaches.take())['type'], 'response.cancel')
                await speaches.send(transcript_event('how long did it take'))

                frames = await collect_until_any(chat, TURN_DONE)
                self.assertEqual(final(frames), WHOLE)
                self.assertIsNone(await speaches.quiet(0.5),
                                  'replies are muted, so nothing may be synthesised')
                self.assertTrue(server.ROOMS['m1'].speak_q.empty())
                await audio.close()
                await chat.close()

    async def test_speak_stop_drops_the_queue_and_cancels_the_response(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(auto_done=False) as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'm2')
                audio = await self.open_audio(portal, speaches, 'm2')
                await speaches.send(transcript_event('how long did it take'))
                await collect_until_any(chat, TURN_DONE)
                await speaches.take_type('response.create')

                await audio.send(json.dumps({"t": "speak_stop"}))
                self.assertEqual((await speaches.take())['type'], 'response.cancel')
                self.assertTrue(server.ROOMS['m2'].speak_q.empty())
                self.assertIsNone(
                    await speaches.quiet(0.5),
                    'the dropped chunks must not be spoken after a stop')
                await audio.close()
                await chat.close()

    async def test_each_chunk_is_announced_before_it_is_spoken(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'm3')
                audio = await self.open_audio(portal, speaches, 'm3')
                await speaches.send(transcript_event('how long did it take'))
                await collect_until_any(chat, TURN_DONE)

                frames = await fakes.drain_for(audio, 1.5)
                said = [f['text'] for f in frames if f.get('t') == 'speaking']
                self.assertEqual(''.join(said), WHOLE,
                                 'the announced chunks must reconstruct the reply, '
                                 'or the browser highlights the wrong span')
                self.assertEqual(frames[-1], {"t": "speak_idle"})
                await audio.close()
                await chat.close()

    async def test_the_opening_chunk_is_cut_short_so_audio_starts_early(self):
        opener = ["Yes. ", "That build took about forty seconds end to end. ",
                  "Nothing else to report."]
        self.fake.push_sse(text_stream(opener))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url), \
                 mock.patch.object(server, 'SPEAK_FIRST_CHARS', 4):
                chat = await open_chat(portal, 'm4')
                audio = await self.open_audio(portal, speaches, 'm4')
                await speaches.send(transcript_event('did it build'))
                await collect_until_any(chat, TURN_DONE)

                frames = await fakes.drain_for(audio, 1.5)
                said = [f['text'] for f in frames if f.get('t') == 'speaking']
                self.assertEqual(
                    said[0].strip(), 'Yes.',
                    'a short opening sentence must go out on its own rather than '
                    'wait for SPEAK_MIN_CHARS of the next one')
                self.assertEqual(''.join(said), ''.join(opener))
                await audio.close()
                await chat.close()

    async def test_a_stray_text_frame_is_not_forwarded_upstream(self):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                audio = await self.open_audio(portal, speaches, 'n3')
                await audio.send('not json')
                await audio.send(json.dumps({"t": "nonsense"}))
                await audio.send(b'\x01\x02')
                ev = await speaches.take()
                self.assertEqual(ev['type'], 'input_audio_buffer.append')
                self.assertEqual(base64.b64decode(ev['audio']), b'\x01\x02')
                self.assertTrue(server.ROOMS['n3'].auto)
                await audio.close()


class SpeakQueueTest(AudioCase):
    async def test_transcript_runs_the_agent_and_speaks_item_then_response(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'q1')
                audio = await self.open_audio(portal, speaches, 'q1')
                await speaches.send(transcript_event('how long did it take'))

                frames = await collect_until_any(chat, TURN_DONE)
                await speaches.take_type('response.create')
                await speaches.take_type('response.create')
                sent = [e for e in speaches.events if e['type'] != 'session.update']
                self.assertEqual([e['type'] for e in sent],
                                 ['conversation.item.create', 'response.create',
                                  'conversation.item.create', 'response.create'])
                self.assertIsNone(await speaches.quiet())
                await audio.close()
                await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertIn({"t": "chat_user", "text": "how long did it take"}, frames)
        self.assertEqual(final(frames), WHOLE)
        self.assertEqual(deltas(frames), WHOLE)

        pairs = self.speak_pairs(sent)
        self.assertEqual(len(pairs), 2)
        spoken = []
        for n, (item, rsp) in enumerate(pairs, start=1):
            self.assertEqual(rsp['type'], 'response.create')
            self.assertEqual(set(rsp) - {'type', 'event_id', 'response'}, set())
            self.assertEqual(item['event_id'], 'portal_spk_%d' % n)
            self.assertEqual(rsp['event_id'], 'portal_rsp_%d' % n)
            self.assertEqual(
                rsp['response']['speak_item_id'], item['item']['id'],
                "speaking must be requested explicitly by item id; a bare "
                "response.create makes the server generate instead, which is "
                "what an ordinary realtime client sends when restoring a session")
            self.assertEqual(item['item']['id'], 'portal_item_%d' % n)
            self.assertEqual(item['item']['type'], 'message')
            self.assertEqual(item['item']['role'], 'assistant')
            self.assertEqual(item['item']['status'], 'completed')
            self.assertEqual(item['item']['content'][0]['type'], 'output_text')
            spoken.append(item['item']['content'][0]['text'])
        self.assertEqual(''.join(spoken), WHOLE)
        self.assertEqual(spoken[0], 'The build finished in forty seconds.')

    async def test_no_second_pair_until_response_done(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(auto_done=False) as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                audio = await self.open_audio(portal, speaches, 'q2')
                await speaches.send(transcript_event('how long did it take'))

                first_item = await speaches.take_type('conversation.item.create')
                first_rsp = await speaches.take()
                self.assertEqual(first_rsp['type'], 'response.create')
                stray = await speaches.quiet(0.5)
                self.assertIsNone(stray, 'a second pair went out before response.done')

                await speaches.send({"type": "response.done",
                                     "response": {"id": "resp_1",
                                                  "status": "completed"}})
                second_item = await speaches.take_type('conversation.item.create')
                self.assertEqual(second_item['event_id'], 'portal_spk_2')
                self.assertEqual(
                    first_item['item']['content'][0]['text']
                    + second_item['item']['content'][0]['text'], WHOLE)
                await audio.close()

    async def test_cancelled_response_drops_the_queue_and_is_not_an_error(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(auto_done=False) as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'q3')
                audio = await self.open_audio(portal, speaches, 'q3')
                await speaches.send(transcript_event('how long did it take'))

                await speaches.take_type('response.create')
                frames = await collect_until_any(chat, TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))

                await speaches.send({
                    "type": "response.done",
                    "response": {"id": "resp_1", "status": "cancelled",
                                 "status_details": {"reason": "barge_in"}}})
                control = await fakes.collect_until(audio, 'speak_cancelled')
                self.assertEqual(control[-1], {"t": "speak_cancelled"})
                self.assertIsNone(await speaches.quiet(0.5),
                                  'a dropped chunk was spoken after a barge-in')

                self.assertTrue(server.ROOMS['q3'].speak_q.empty())
                await audio.close()
                await chat.close()

    async def test_nothing_is_queued_when_no_audio_socket_is_attached(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, 'q4')
                await chat.send(json.dumps({"t": "chat", "text": "hello"}))
                frames = await collect_until_any(chat, TURN_DONE)
                self.assertEqual(final(frames), WHOLE)
                self.assertTrue(server.ROOMS['q4'].speak_q.empty())
                await chat.close()


if __name__ == '__main__':
    unittest.main()


class SpeakTimeoutTest(SpeakQueueTest):
    async def test_a_silent_upstream_unwedges_the_queue_after_speak_timeout(self):
        self.fake.push_sse(text_stream(REPLY))
        async with FakeSpeaches(auto_done=False) as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url), \
                 mock.patch.object(server, 'SPEAK_TIMEOUT', 0.6):
                audio = await self.open_audio(portal, speaches, 'to1')
                await speaches.send(transcript_event('how long did it take'))

                first = await speaches.take_type('conversation.item.create')
                self.assertEqual((await speaches.take())['type'], 'response.create')
                self.assertIsNone(
                    await speaches.quiet(0.3),
                    'the gate must hold while the response is still plausibly running')

                second = await speaches.take_type('conversation.item.create')
                self.assertEqual(
                    second['event_id'], 'portal_spk_2',
                    "an upstream that never sends response.done must not mute the "
                    "assistant forever; SPEAK_TIMEOUT is the only thing that reopens "
                    "the one-outstanding gate, and cancel-before-brackets is a real "
                    "case where no response.done is emitted at all")
                self.assertNotEqual(first['item']['id'], second['item']['id'])
                await audio.close()


class EvictionIsolationTest(AudioCase):
    async def test_an_evicted_lanes_open_bracket_cannot_touch_the_new_lane(self):
        """Lane 1 is caught mid-reply: one chunk spoken with its response
        bracket held open, one chunk stranded in its queue. A mic newcomer
        evicts it; the new lane must get a fresh queue and gate that lane 1's
        wind-down never touches, and its own first speak must run on a fresh
        consumer."""
        second_reply = ["Second lane speaking, ", "loud and clear."]
        self.fake.push_sse(text_stream(REPLY))
        self.fake.push_sse(text_stream(second_reply))
        async with FakeSpeaches(auto_done=False) as speaches, \
                PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                first = await self.open_audio(portal, speaches, 'ev1')
                await speaches.send(transcript_event('how long did it take'))
                await speaches.take_type('conversation.item.create')
                self.assertEqual((await speaches.take())['type'],
                                 'response.create')
                room = server.ROOMS['ev1']
                q1, done1 = room.speak_q, room.speak_done
                for _ in range(60):
                    if not q1.empty():
                        break
                    await asyncio.sleep(0.05)
                self.assertEqual(q1.qsize(), 1,
                                 'lane 1 must hold a stranded chunk while its '
                                 'first chunk is in flight')
                self.assertFalse(done1.is_set())

                second = await self.open_audio(portal, speaches, 'ev1')
                seen = await fakes.collect_until(first, 'evicted')
                self.assertEqual(seen[-1], {"t": "evicted", "by": "mic"})
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(first.recv(), 3.0)
                await asyncio.wait_for(speaches.disconnected.wait(), 3.0)

                self.assertIsNot(room.speak_q, q1,
                                 'the new lane must get its own queue, not '
                                 "inherit the evicted lane's")
                self.assertIsNot(room.speak_done, done1,
                                 'the new lane must get its own gate, not '
                                 "the evicted lane's still-open one")
                self.assertTrue(room.speak_q.empty(),
                                "lane 1's stranded chunk must not leak into "
                                "the new lane's queue")
                self.assertFalse(room.speak_done.is_set(),
                                 "lane 1's wind-down must not open the new "
                                 "lane's gate")
                self.assertEqual(q1.qsize(), 1,
                                 'the stranded chunk stays with the dead lane')
                self.assertIsNotNone(room.audio,
                                     "the evicted lane's wind-down must not "
                                     'null the claim the new lane just made')

                await speaches.send(transcript_event('say it again'))
                item = await speaches.take_type('conversation.item.create')
                self.assertEqual(
                    item['event_id'], 'portal_spk_1',
                    'the new lane runs its own consumer from a fresh sequence; '
                    "portal_spk_2 here would mean the evicted lane's consumer "
                    'is still serving the queue')
                self.assertEqual(item['item']['content'][0]['text'].strip(),
                                 ''.join(second_reply))
                self.assertEqual((await speaches.take())['type'],
                                 'response.create')
                await speaches.bracket()
                self.assertIsNone(await speaches.quiet(0.5),
                                  "lane 1's stranded chunk must never be "
                                  "spoken on the new lane's upstream")
                frames = await fakes.drain_for(second, 1.0)
                said = [f['text'] for f in frames if f.get('t') == 'speaking']
                self.assertEqual([s.strip() for s in said],
                                 [''.join(second_reply)])
                self.assertEqual(frames[-1], {"t": "speak_idle"})
                await second.close()


class HttpTargetTest(unittest.TestCase):
    def test_wss_url_yields_tls_and_bare_host(self):
        self.assertEqual(
            server.to_http_target('wss://stt.test/v1/realtime?intent=transcription'),
            (True, 'stt.test'))

    def test_ws_url_yields_plain_http_and_keeps_the_port(self):
        self.assertEqual(server.to_http_target('ws://stt.test:8000/v1/realtime'),
                         (False, 'stt.test:8000'))

    def test_bare_host_defaults_to_tls(self):
        self.assertEqual(server.to_http_target('stt.test'), (True, 'stt.test'))

    def test_empty_and_none_yield_no_target(self):
        self.assertIsNone(server.to_http_target(''))
        self.assertIsNone(server.to_http_target(None))


class VoicesListingTest(unittest.TestCase):
    def test_a_plain_ws_upstream_is_probed_over_http_not_https(self):
        plain = fakes.FakeHTTPS()
        plain.push_json({'data': [{'id': 'tts-1', 'voices': ['alloy', 'ash']}]})
        https = fakes.FakeHTTPS()
        with mock.patch.object(server, '_VOICES_CACHE', [0.0, []]), \
             mock.patch.object(server, 'SPEACHES_URL', 'ws://stt.test:8000/v1/realtime'), \
             mock.patch('http.client.HTTPConnection', plain), \
             https.patch():
            self.assertEqual(server.list_voices(), ['alloy', 'ash'])
            self.assertEqual(server._VOICES_CACHE[1], ['alloy', 'ash'])
        self.assertEqual([r['host'] for r in plain.requests], ['stt.test:8000'])
        self.assertEqual(plain.requests[0]['path'], '/v1/models')
        self.assertEqual(https.requests, [])


class VoicesSingleFlightTest(unittest.IsolatedAsyncioTestCase):
    async def test_concurrent_cold_cache_requests_share_one_probe(self):
        calls = []

        def probe():
            calls.append(1)
            server._VOICES_CACHE[0] = float('inf')
            server._VOICES_CACHE[1] = ['alloy']
            return ['alloy']

        with mock.patch.object(server, '_VOICES_CACHE', [0.0, []]), \
             mock.patch.object(server, '_VOICES_LOCK', asyncio.Lock()), \
             mock.patch.object(server, 'list_voices', probe):
            got = await asyncio.gather(*[server.voices_cached() for _ in range(5)])
        self.assertEqual(calls, [1])
        self.assertEqual(got, [['alloy']] * 5)
