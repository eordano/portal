"""The ?intent=audio proxy: base64 up, binary down, and the speak queue."""

import asyncio
import base64
import json
import threading
import unittest
from unittest import mock

import websockets

import fakes
from fakes import deltas, final, kinds, text_stream
from fakes import (TURN_DONE, REPLY, WHOLE, FakeSpeaches, PortalServer,
                   collect_until_any, open_chat, recv_binary, recv_json)

import server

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

class AudioCase(fakes.AgentCase):
    ENV = dict(SPEAK_MIN_CHARS=10, META_ON=False)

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
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'a3')
            await ws.close()
            await asyncio.wait_for(speaches.disconnected.wait(), 3.0)
            self.assertEqual(speaches.closes, 1)
            self.assertIsNone(server.ROOMS['a3'].audio)

    async def test_second_audio_socket_evicts_the_first(self):
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b1')
            await ws.send(pcm)
            ev = await speaches.take()
            self.assertEqual(ev['type'], 'input_audio_buffer.append')
            self.assertEqual(base64.b64decode(ev['audio']), pcm)
            await ws.close()

    async def test_output_audio_delta_reaches_the_browser_as_binary(self):
        pcm = b'\x10\x20' * 512
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b2')
            await speaches.send({
                "type": "response.output_audio.delta",
                "response_id": "resp_1", "item_id": "item_x",
                "delta": base64.b64encode(pcm).decode('ascii')})
            self.assertEqual(await recv_binary(ws), pcm)
            await ws.close()

    async def test_vad_edges_become_control_frames(self):
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b3')
            await speaches.send({"type": "input_audio_buffer.speech_started"})
            self.assertEqual(await recv_json(ws), {"t": "speech_started"})
            await speaches.send({"type": "input_audio_buffer.speech_stopped"})
            self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
            await ws.close()

    async def test_replacing_partials_reach_the_browser(self):
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b4')
            for said in ('how long', 'how long did'):
                await speaches.send({
                    "type": "input_audio_buffer.partial_transcription",
                    "item_id": "item_user_1", "transcript": said})
                self.assertEqual(await recv_json(ws),
                                 {"t": "partial", "text": said})
            await ws.close()

    async def test_streamed_partials_accumulate_into_the_utterance(self):
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b5')
            seen = []
            for piece in ('how ', 'long ', 'did it take'):
                await speaches.send({
                    "type": "conversation.item.input_audio_transcription.delta",
                    "item_id": "item_user_1", "delta": piece})
                seen.append((await recv_json(ws))['text'])
            self.assertEqual(seen, ['how ', 'how long ', 'how long did it take'])
            await ws.close()

    async def test_full_partials_suppress_matching_compatibility_deltas(self):
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b-mixed')
            for said, delta in [('how long', 'how long'), ('how long now', ' now')]:
                await speaches.send({
                    "type": "input_audio_buffer.partial_transcription",
                    "item_id": "item_user_1", "transcript": said})
                await speaches.send({
                    "type": "conversation.item.input_audio_transcription.delta",
                    "item_id": "item_user_1", "delta": delta})
                self.assertEqual(await recv_json(ws), {"t": "partial", "text": said})
            await speaches.send({"type": "input_audio_buffer.speech_stopped"})
            self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
            await ws.close()

    async def test_a_new_utterance_does_not_inherit_the_last_partial(self):
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'b7')
            await speaches.send({
                "type": "input_audio_buffer.partial_transcription",
                "item_id": "item_user_1", "transcript": "  "})
            await speaches.send({"type": "input_audio_buffer.speech_stopped"})
            self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
            await ws.close()

    async def test_an_empty_transcript_is_reported_not_dropped(self):
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 't4')
            await ws.send(json.dumps({"t": "tune", "threshold": "",
                                      "silence_duration_ms": None,
                                      "voice": ""}))
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev, SESSION_UPDATE)
            await ws.close()

class AutoAnswerTest(AudioCase):
    async def test_auto_off_hands_the_utterance_back_as_text(self):
        async with fakes.voice() as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'n2')
            audio = await self.open_audio(portal, speaches, 'n2')
            await audio.send(json.dumps({"t": "auto", "on": False}))
            await audio.send(json.dumps({"t": "auto", "on": True}))
            await asyncio.sleep(0.1)
            await speaches.send(transcript_event('how long did it take'))

            frames = await collect_until_any(chat, TURN_DONE)
            self.assertIn({"t": "chat_user", "text": 'how long did it take', "images": []},
                          frames)
            self.assertEqual(final(frames), WHOLE)
            await audio.close()
            await chat.close()

    async def test_speak_off_answers_in_text_only(self):
        self.fake.push_sse(text_stream(REPLY))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'm1')
            audio = await self.open_audio(portal, speaches, 'm1')
            await audio.send(json.dumps({"t": "speak", "on": False}))
            for _ in range(50):
                if not server.ROOMS['m1'].speak_on:
                    break
                await asyncio.sleep(0.01)
            self.assertFalse(server.ROOMS['m1'].speak_on)
            self.assertIsNone(await speaches.quiet(0.15),
                              'idle speak:false must not emit response.cancel')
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
        async with fakes.voice(auto_done=False) as (speaches, portal):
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
        async with fakes.voice() as (speaches, portal):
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
            with mock.patch.multiple(server, SPEACHES_WS=speaches.url,
                                             SPEAK_FIRST_CHARS=4):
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
        async with fakes.voice() as (speaches, portal):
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
    async def test_spoken_message_reaches_each_chat_client_exactly_once(self):
        self.fake.push_sse(text_stream(REPLY))
        async with fakes.voice() as (speaches, portal):
            first = await open_chat(portal, 'voice-multi')
            second = await open_chat(portal, 'voice-multi')
            audio = await self.open_audio(portal, speaches, 'voice-multi')
            await speaches.send(transcript_event('one spoken question'))
            for chat in (first, second):
                frames = await collect_until_any(chat, TURN_DONE)
                heard = [f for f in frames if f['t'] == 'chat_user']
                self.assertEqual(len(heard), 1, heard)
                self.assertEqual(heard[0]['text'], 'one spoken question')
                self.assertLess(kinds(frames).index('chat_user'),
                                kinds(frames).index('chat_start'))
            self.assertEqual(len(self.fake.requests), 1)
            await audio.close()
            await first.close()
            await second.close()

    async def test_transcript_runs_the_agent_and_speaks_item_then_response(self):
        self.fake.push_sse(text_stream(REPLY))
        async with fakes.voice() as (speaches, portal):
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
        self.assertIn({"t": "chat_user", "text": "how long did it take", "images": []}, frames)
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
        async with fakes.voice(auto_done=False) as (speaches, portal):
            audio = await self.open_audio(portal, speaches, 'q2')
            await speaches.send(transcript_event('how long did it take'))

            first_item = await speaches.take_type('conversation.item.create')
            first_rsp = await speaches.take()
            self.assertEqual(first_rsp['type'], 'response.create')
            stray = await speaches.quiet(0.5)
            self.assertIsNone(stray, 'a second pair went out before response.done')

            await speaches.send({"type": "response.created",
                                 "response": {"id": "resp_1",
                                              "status": "in_progress"}})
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
        async with fakes.voice(auto_done=False) as (speaches, portal):
            chat = await open_chat(portal, 'q3')
            audio = await self.open_audio(portal, speaches, 'q3')
            await speaches.send(transcript_event('how long did it take'))

            await speaches.take_type('response.create')
            frames = await collect_until_any(chat, TURN_DONE)
            self.assertNotIn('chat_err', kinds(frames))

            await speaches.send({
                "type": "response.created",
                "response": {"id": "resp_1", "status": "in_progress"}})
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
        async with fakes.voice() as (speaches, portal):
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
            with mock.patch.multiple(server, SPEACHES_WS=speaches.url,
                                             SPEAK_TIMEOUT=0.6):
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

        with mock.patch.multiple(server, _VOICES_CACHE=[0.0, []],
                                         _VOICES_LOCK=asyncio.Lock(),
                                         list_voices=probe):
            got = await asyncio.gather(*[server.voices_cached() for _ in range(5)])
        self.assertEqual(calls, [1])
        self.assertEqual(got, [['alloy']] * 5)

class AudioLaneConcurrencyTest(AudioCase):
    async def test_f01_barge_in_drops_speech_after_llm_turn_finished(self):
        self.fake.push_sse(text_stream(REPLY))
        async with fakes.voice(auto_done=False) as (speaches, portal):
            chat = await open_chat(portal, 'f01')
            audio = await self.open_audio(portal, speaches, 'f01')
            await speaches.send(transcript_event('read two sentences'))
            await collect_until_any(chat, TURN_DONE)
            await speaches.take_type('response.create')

            room = server.ROOMS['f01']
            self.assertFalse(room.speak_q.empty())
            self.assertIsNotNone(room.active_response_id)

            await speaches.send({
                "type": "input_audio_buffer.partial_transcription",
                "item_id": "item_user_2",
                "transcript": "actually stop",
            })
            cancel = await speaches.take_type('response.cancel')
            self.assertEqual(cancel.get('response_id'), 'portal_resp_1')
            self.assertTrue(room.speak_q.empty())
            self.assertIsNone(room.active_response_id)
            self.assertIsNone(await speaches.quiet(0.25))
            await audio.close()
            await chat.close()

    async def test_f02_speak_stop_silences_buffered_tail_and_prepaid(self):
        release = threading.Event()
        first_sent = threading.Event()

        def slow_call(self_, system, history, tools, key, host, model, on_delta=None,
                      force_tool=False, on_tool=None, on_think=None, think=False,
                      traj_tag=None, abort=None):
            if on_delta is not None:
                on_delta("First sentence finished now. ")
                on_delta("Unflushed tail fragment")
            first_sent.set()
            release.wait(5.0)
            return {
                "stop": "end_turn",
                "text": "First sentence finished now. Unflushed tail fragment",
                "tool_uses": [],
                "thinking": "",
                "usage": None,
                "assistant": {
                    "role": "assistant",
                    "content": "First sentence finished now. Unflushed tail fragment",
                },
            }

        with mock.patch.object(server.OpenAIBackend, 'call', slow_call), \
                mock.patch.object(server, 'META_ON', False):
            async with fakes.voice(auto_done=False) as (speaches, portal):
                chat = await open_chat(portal, 'f02a')
                audio = await self.open_audio(portal, speaches, 'f02a')
                await speaches.send(transcript_event('tell me a story'))
                await speaches.take_type('response.create')
                self.assertTrue(first_sent.wait(3.0))

                await audio.send(json.dumps({"t": "speak_stop"}))
                self.assertEqual((await speaches.take_type('response.cancel'))['type'], 'response.cancel')
                release.set()
                await collect_until_any(chat, TURN_DONE)
                self.assertIsNone(await speaches.quiet(0.25))
                self.assertTrue(server.ROOMS['f02a'].speak_q.empty())
                await audio.close()
                await chat.close()

    async def test_f02_emit_delta_rechecks_gen_after_broadcast(self):
        room = server.Room('f02b')
        room.audio = object()
        room.speak_on = True
        room.meta_turn = False
        room.turn_gen = 1
        buf = []
        entered = asyncio.Event()
        proceed = asyncio.Event()

        async def slow_broadcast(r, obj, exclude=None):
            entered.set()
            await proceed.wait()

        with mock.patch.object(server, 'room_broadcast', slow_broadcast):
            task = asyncio.create_task(
                server.emit_delta(room, "This sentence must not leak. ", buf, gen=1))
            await entered.wait()
            room.turn_gen += 1
            proceed.set()
            await task

        self.assertTrue(room.speak_q.empty())
        self.assertEqual(buf, [])

    async def test_f04_speak_timeout_reopens_done_event(self):
        with mock.patch.object(server, 'SPEAK_TIMEOUT', 0.15):
            async with fakes.voice(auto_done=False) as (speaches, portal):
                audio = await self.open_audio(portal, speaches, 'f04')
                room = server.ROOMS['f04']
                await server.speak_text(room, 'Hello timeout.')
                await speaches.take_type('response.create')
                control = await fakes.collect_until(audio, 'speak_idle')
                self.assertEqual(control[-1], {"t": "speak_idle"})
                self.assertTrue(room.speak_done.is_set())
                self.assertIsNone(room.active_response_id)
                await audio.close()

    async def test_f05_delayed_turn1_created_and_done_do_not_corrupt_turn2(self):
        async with fakes.voice(auto_done=False) as (speaches, portal):
            audio = await self.open_audio(portal, speaches, 'f05a')
            room = server.ROOMS['f05a']
            await server.speak_text(room, 'Turn 1 sentence.')
            await speaches.take_type('response.create')

            await audio.send(json.dumps({"t": "speak_stop"}))
            cancel = await speaches.take_type('response.cancel')
            self.assertEqual(cancel.get('response_id'), 'portal_resp_1')

            room.turn_gen += 1
            room.speech_muted_gen = None
            await server.speak_text(room, 'Turn 2 sentence 1.')
            await server.speak_text(room, 'Turn 2 sentence 2.')
            rsp2 = await speaches.take_type('response.create')
            self.assertEqual(rsp2['response']['response_id'], 'portal_resp_2')
            self.assertEqual(room.speak_q.qsize(), 1)

            await speaches.send({"type": "response.created", "response": {"id": "resp_srv_1"}})
            await speaches.send({"type": "response.done", "response": {"id": "resp_srv_1", "status": "cancelled"}})
            await asyncio.sleep(0.08)

            self.assertEqual(room.active_response_id, 'portal_resp_2')
            self.assertEqual(room.speak_q.qsize(), 1)
            self.assertFalse(room.speak_done.is_set())

            await speaches.send({"type": "response.created", "response": {"id": "resp_srv_2"}})
            await speaches.send({"type": "response.done", "response": {"id": "resp_srv_2", "status": "completed"}})
            rsp3 = await speaches.take_type('response.create')
            self.assertEqual(rsp3['response']['response_id'], 'portal_resp_3')
            await audio.close()

    async def test_f05_idle_drop_speech_emits_no_response_cancel(self):
        sent = []

        class DummyUp:
            async def send(self, payload):
                sent.append(json.loads(payload))

        room = server.Room('f05b')
        q = asyncio.Queue()
        done = asyncio.Event()
        await server.drop_speech(DummyUp(), q, done, room)
        self.assertEqual(sent, [])
        self.assertTrue(done.is_set())

    async def test_f06_stale_dial_and_finally_do_not_clobber_new_lane(self):
        room = server.Room('f06a')
        dial1_started = asyncio.Event()
        release_dial1 = asyncio.Event()
        up1_closed = [False]
        up2_ready = asyncio.Event()
        close_ws2 = asyncio.Event()

        class FakeClientWs:
            def __init__(self, hold_event):
                self._hold = hold_event
                self.closed = False
                self.sent = []

            async def send(self, data):
                self.sent.append(data)

            async def close(self):
                self.closed = True
                self._hold.set()

            def __aiter__(self):
                return self

            async def __anext__(self):
                await self._hold.wait()
                raise StopAsyncIteration

        class FakeUpWs:
            def __init__(self, name, on_close=None):
                self.name = name
                self.on_close = on_close
                self.sent = []
                self._closed = asyncio.Event()

            async def send(self, data):
                self.sent.append(json.loads(data))
                if self.name == 'up2':
                    up2_ready.set()

            async def close(self):
                if self.on_close:
                    self.on_close()
                self._closed.set()

            def __aiter__(self):
                return self

            async def __anext__(self):
                await self._closed.wait()
                raise StopAsyncIteration

        up1 = FakeUpWs('up1', on_close=lambda: up1_closed.__setitem__(0, True))
        up2 = FakeUpWs('up2')
        connect_calls = [0]

        async def fake_connect(url, **kw):
            connect_calls[0] += 1
            if connect_calls[0] == 1:
                dial1_started.set()
                await release_dial1.wait()
                return up1
            return up2

        ws1 = FakeClientWs(asyncio.Event())
        ws2 = FakeClientWs(close_ws2)

        with mock.patch.object(server, 'SPEACHES_WS', 'ws://fake'), \
                mock.patch.object(server, 'ws_connect', fake_connect):
            t1 = asyncio.create_task(server.audio_handler(ws1, room))
            await dial1_started.wait()

            t2 = asyncio.create_task(server.audio_handler(ws2, room))
            await up2_ready.wait()
            self.assertIs(room.audio, ws2)
            self.assertIs(room.voice, up2)

            spec2 = server.SpeculativeTurn(room, 'live spec')
            room.speculative = spec2
            room.prepaid_lines.append('Prepaid line.')

            release_dial1.set()
            await t1

            self.assertTrue(up1_closed[0])
            self.assertIs(room.audio, ws2)
            self.assertIs(room.voice, up2)
            self.assertIs(room.speculative, spec2)
            self.assertTrue(spec2.is_speculative)
            self.assertEqual(room.prepaid_lines, ['Prepaid line.'])

            close_ws2.set()
            await up2.close()
            await t2

    async def test_f06_evicted_lane_events_do_not_touch_new_lane_state(self):
        room = server.Room('f06b')
        ws1 = object()
        ws2 = object()
        lane1 = server._AudioLaneState(ws=ws1)
        lane2 = server._AudioLaneState(ws=ws2)
        lane1.active_response_id = 'portal_resp_1'
        lane2.active_response_id = 'portal_resp_2'
        room.audio = ws2
        room._lane = lane2
        room.speak_on = True

        class OneShotWs:
            def __init__(self, msgs):
                self._msgs = list(msgs)
                self.sent = []

            async def send(self, data):
                self.sent.append(data)

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._msgs:
                    raise StopAsyncIteration
                return self._msgs.pop(0)

        class DummyUp:
            def __init__(self, msgs=()):
                self._msgs = list(msgs)
                self.sent = []

            async def send(self, data):
                self.sent.append(json.loads(data))

            def __aiter__(self):
                return self

            async def __anext__(self):
                if not self._msgs:
                    raise StopAsyncIteration
                return self._msgs.pop(0)

        up1_up = DummyUp()
        await server.voice_up(
            OneShotWs([json.dumps({"t": "speak", "on": False}), json.dumps({"t": "speak_stop"})]),
            up1_up, room, lane1.speak_q, lane1.speak_done, lane=lane1,
        )
        up1_down = DummyUp([
            json.dumps({"type": "response.done", "response": {"id": "portal_resp_2", "status": "cancelled"}}),
        ])
        await server.voice_down(
            OneShotWs([]), up1_down, room, lane1.speak_q, lane1.speak_done, lane=lane1,
        )

        self.assertTrue(room.speak_on)
        self.assertEqual(room.active_response_id, 'portal_resp_2')
        self.assertFalse(lane2.speak_done.is_set())

    async def test_f07_pre_closed_ws_does_not_evict_live_mic_lane(self):
        async with fakes.voice() as (speaches, portal):
            live_ws = await self.open_audio(portal, speaches, 'f07')
            room = server.ROOMS['f07']
            live_owner = room.audio
            dials_before = speaches.opens

            class ClosedWs:
                closed = True

                async def send(self, data):
                    raise AssertionError('must not send to pre-closed ws')

                async def close(self):
                    pass

            await server.audio_handler(ClosedWs(), room)
            self.assertIs(room.audio, live_owner)
            self.assertEqual(speaches.opens, dials_before)
            await live_ws.close()

class OpusCodecTest(AudioCase):
    async def test_codec_opus_negotiates_and_passes_binary_through(self):
        async with fakes.voice() as (speaches, portal):
            ws = await fakes.connect(
                f'{portal.url}/?intent=audio&room=opus1&codec=opus',
                ping_interval=None)
            try:
                ev = await speaches.take()
                self.assertEqual(ev, {
                    "type": "session.update",
                    "session": {
                        "turn_detection": {"type": "server_vad",
                                           "create_response": False,
                                           "interrupt_response": True},
                        "input_audio_format": "opus",
                        "output_audio_format": "opus",
                        "speed": 1.0,
                    },
                })
                self.assertEqual(await recv_json(ws),
                                 {"t": "audio_codec", "codec": "opus"})

                up_opus = b'\x78\x01\xaa\xbb\xcc\xdd'
                await ws.send(up_opus)
                append_ev = await speaches.take_type('input_audio_buffer.append')
                self.assertEqual(base64.b64decode(append_ev['audio']), up_opus)

                down_opus = b'\xfc\xff\xfe\x11\x22\x33'
                await speaches.send({
                    "type": "response.output_audio.delta",
                    "response_id": "resp_1", "item_id": "item_x",
                    "delta": base64.b64encode(down_opus).decode('ascii')})
                self.assertEqual(await recv_binary(ws), down_opus)

                await ws.send(json.dumps({
                    "t": "tune", "voice": "af_heart", "rate": 1.25}))
                tune_ev = await speaches.take_type('session.update')
                self.assertEqual(tune_ev['session']['input_audio_format'], 'opus')
                self.assertEqual(tune_ev['session']['output_audio_format'], 'opus')
                self.assertEqual(tune_ev['session']['voice'], 'af_heart')
                self.assertEqual(await recv_json(ws), {
                    "t": "tuned", "voice": "af_heart", "rate": 1.25})
            finally:
                await ws.close()

    async def test_session_updated_pcm16_emits_codec_fallback(self):
        async with fakes.voice() as (speaches, portal):
            ws = await fakes.connect(
                f'{portal.url}/?intent=audio&room=opus2&codec=opus',
                ping_interval=None)
            try:
                await speaches.take_type('session.update')
                self.assertEqual(await recv_json(ws),
                                 {"t": "audio_codec", "codec": "opus"})
                await speaches.send({
                    "type": "session.updated",
                    "session": {
                        "input_audio_format": "pcm16",
                        "output_audio_format": "pcm16",
                    },
                })
                self.assertEqual(await recv_json(ws),
                                 {"t": "audio_codec", "codec": "pcm16"})
                await ws.send(json.dumps({"t": "tune", "silence_duration_ms": 900}))
                tune_ev = await speaches.take_type('session.update')
                self.assertEqual(tune_ev['session']['input_audio_format'], 'pcm16')
                self.assertEqual(tune_ev['session']['output_audio_format'], 'pcm16')
            finally:
                await ws.close()

    async def test_default_pcm16_emits_no_audio_codec_frame(self):
        async with fakes.voice() as (speaches, portal):
            ws = await self.open_audio(portal, speaches, 'pcm-default')
            try:
                await speaches.send({
                    "type": "session.updated",
                    "session": {
                        "input_audio_format": "pcm16",
                        "output_audio_format": "pcm16",
                    },
                })
                await speaches.send({"type": "input_audio_buffer.speech_stopped"})
                self.assertEqual(await recv_json(ws), {"t": "speech_stopped"})
            finally:
                await ws.close()
