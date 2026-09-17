"""Meta mode: the say/end_turn loop a live audio lane switches on."""

import asyncio
import json
import tempfile
import unittest
from unittest import mock

import fakes
from fakes import (TURN_DONE, REPLY, WHOLE, PortalServer,
                   anthropic_stream, attach_bridge, collect_until_any, deltas,
                   final, kinds, open_chat, recv_json, sans_tag,
                   says, serve_tool_calls, spoken_texts, text_stream, tool_stream)

import server
import trajectory


class MetaCase(fakes.AgentCase):
    ENV = dict(SPEAK_MIN_CHARS=10, META_ON=True)
    CODE = False

    async def open_audio(self, portal, speaches, room):
        ws = await portal.connect('audio', room)
        await speaches.take_type('session.update')
        return ws

    async def run_turn(self, room, text='hi'):
        """One chat turn with a live audio lane; returns (chat frames,
        speaches events after the speak queue drained)."""
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, room)
            if self.CODE:
                await chat.send(json.dumps({"t": "prompt", "text": "",
                                            "code": True}))
                ok = await recv_json(chat)
                while ok.get('t') != 'prompt_ok':
                    ok = await recv_json(chat)
                self.assertTrue(ok.get('code'), 'the wrench needs the code lane on')
            audio = await self.open_audio(portal, speaches, room)
            await chat.send(json.dumps({"t": "chat", "text": text}))
            frames = await collect_until_any(chat, TURN_DONE)
            await fakes.drain_for(audio, 1.0)
            await audio.close()
            await chat.close()
        return frames, speaches.events


class MetaToolsTest(MetaCase):
    async def test_say_is_broadcast_and_voiced_and_offered_alongside(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "Hello there."})],
                                       pieces=["checking the logs first. "]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames, events = await self.run_turn('me1')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertIn({"t": "say", "text": "Hello there."}, frames)
        self.assertEqual(spoken_texts(events), ["Hello there."])
        self.assertEqual(deltas(frames), "checking the logs first. ")

        offered = self.fake.requests[0]['payload']['tools']
        self.assertEqual([t['function']['name'] for t in offered],
                         ['say', 'tune_voice', 'end_turn', 'now',
                          'set_reminder', 'set_turn_detection', 'hold',
                          'resume', 'chime'])
        self.assertEqual(self.fake.requests[0]['payload']['tool_choice'], 'auto')
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertIn('end_turn', system)
        self.assertIn('working log', system)

    async def test_plain_deltas_are_never_voiced_in_meta_mode(self):
        thinking = ("This is a long working log line. It would have been cut "
                    "and spoken sentence by sentence in the old path. ")
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "One moment."})],
                                       pieces=[thinking]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames, events = await self.run_turn('me2')

        self.assertEqual(deltas(frames), thinking)
        self.assertEqual(spoken_texts(events), ["One moment."],
                         'only say content may reach the speaker')

    async def test_end_turn_finalizes_with_the_joined_says_and_spoken_true(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "Starting now."})]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": "All done."})]))
        self.fake.push_sse(tool_stream([("c3", "end_turn", {})]))
        frames, events = await self.run_turn('me3')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), ["Starting now.", "All done."])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                      "text": "Starting now.\nAll done.",
                                      "spoken": True})
        self.assertTrue(frames[-1].get("tag"),
                        "the final frame must carry the trajectory tag a "
                        "thumb would label")
        self.assertEqual(spoken_texts(events), ["Starting now.", "All done."])
        # The history stays valid for the backend: every tool call has its
        # result, end_turn included.
        history = server.ROOMS['me3'].history
        self.assertEqual([m['role'] for m in history],
                         ['user', 'assistant', 'tool',
                          'assistant', 'tool', 'assistant', 'tool'])
        self.assertEqual(history[-1],
                         {"role": "tool", "tool_call_id": "c3",
                          "content": "ended"})
        self.assertEqual(history[2]['content'], 'spoken')

    async def test_a_plain_text_stop_still_ends_the_turn_voiced_once(self):
        self.fake.push_sse(text_stream(REPLY))
        frames, events = await self.run_turn('me4')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), WHOLE)
        self.assertNotIn('spoken', frames[-1])
        self.assertEqual(''.join(spoken_texts(events)), WHOLE,
                         'a reply suppressed from the delta path must still '
                         'be voiced -- exactly once, not zero and not twice')

    async def test_a_spent_meta_budget_keeps_the_nudge_and_voices_the_answer(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "Still going."})]))
        self.fake.push_sse(text_stream(["Ran out of steps."]))
        with mock.patch.object(server, 'META_STEPS', 1):
            frames, events = await self.run_turn('me5')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'Ran out of steps.')
        self.assertNotIn('spoken', frames[-1])
        self.assertEqual(spoken_texts(events),
                         ["Still going.", "Ran out of steps."])
        self.assertIn('tool budget',
                      self.fake.requests[-1]['payload']['messages'][-1]['content'])

    async def test_portal_meta_zero_restores_the_old_path(self):
        self.fake.push_sse(text_stream(REPLY))
        with mock.patch.object(server, 'META_ON', False):
            frames, events = await self.run_turn('me6')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertNotIn('tools', self.fake.requests[0]['payload'])
        self.assertNotIn('end_turn',
                         self.fake.requests[0]['payload']['messages'][0]['content'])
        self.assertEqual(final(frames), WHOLE)
        self.assertNotIn('spoken', frames[-1])
        self.assertEqual(''.join(spoken_texts(events)), WHOLE,
                         'with meta off the streamed deltas are what is spoken')


class MetaEdgeTest(MetaCase):
    async def test_end_turn_with_no_say_still_voices_and_renders_the_log(self):
        self.fake.push_sse(tool_stream([("c1", "end_turn", {})],
                                       pieces=["All the checks pass."]))
        frames, events = await self.run_turn('me7')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), "All the checks pass.")
        self.assertNotIn('spoken', frames[-1],
                         'nothing was voiced yet, so the client must render '
                         'and keep this turn')
        self.assertEqual(''.join(spoken_texts(events)), "All the checks pass.")


class MetaBridgeTest(MetaCase):
    async def test_meta_tools_ride_alongside_bridge_tools(self):
        self.fake.push_sse(tool_stream([("c1", "read_file", {"path": "a.txt"}),
                                        ("c2", "say", {"text": "Reading now."})]))
        self.fake.push_sse(tool_stream([("c3", "end_turn", {})]))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'me9')
            bridge = await attach_bridge(
                portal, 'me9', chat,
                tools=[{"name": "read_file", "description": "read",
                        "input_schema": {"type": "object", "properties": {
                            "path": {"type": "string"}}}}])
            audio = await self.open_audio(portal, speaches, 'me9')
            await chat.send(json.dumps({"t": "chat", "text": "hi"}))
            call = await recv_json(bridge, timeout=5.0)
            await bridge.send(json.dumps({"t": "tool_result",
                                          "id": call["id"],
                                          "content": "file contents"}))
            frames = await collect_until_any(chat, TURN_DONE)
            await fakes.drain_for(audio, 1.0)
            await audio.close()
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertEqual(offered, ['read_file', 'say', 'tune_voice',
                                   'end_turn', 'now', 'set_reminder',
                                   'set_turn_detection', 'hold', 'resume',
                                   'chime', 'spawn_agents'])
        self.assertEqual(self.fake.requests[0]['payload']['tool_choice'],
                         'required', 'the opening folder step stays forced')
        self.assertEqual([f['name'] for f in frames if f.get('t') == 'tool'],
                         ['read_file'],
                         'say and end_turn resolve in-server, never as a '
                         'broadcast tool frame')
        self.assertEqual(says(frames), ["Reading now."])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                      "text": "Reading now.", "spoken": True})


class FeedbackTest(MetaCase):
    async def test_a_thumb_reaches_the_upstream_label_endpoint_and_the_room(self):
        self.fake.push_json({"recorded": True})
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'thumbs1')
            await chat.send(json.dumps(
                {"t": "feedback", "tag": "tag-abc", "label": "good"}))
            frames = await collect_until_any(chat, {'feedback_ack'})
        self.assertEqual(frames[-1], {"t": "feedback_ack",
                                      "tag": "tag-abc", "label": "good"})
        req = self.fake.requests[-1]
        self.assertEqual(req['path'], '/v1/trajectory/label')
        self.assertEqual(req['payload'], {"tag": "tag-abc", "label": "good"})

    async def test_a_thumb_with_an_unknown_label_is_dropped_at_the_socket(self):
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'thumbs2')
            await chat.send(json.dumps(
                {"t": "feedback", "tag": "tag-abc", "label": "meh"}))
            await chat.send(json.dumps({"t": "server_status"}))
            frames = await collect_until_any(chat, {'server_status'})
        self.assertNotIn('feedback_ack', kinds(frames))
        self.assertNotIn('/v1/trajectory/label',
                         [r['path'] for r in self.fake.requests])

    async def test_a_history_replay_reattaches_tags_and_the_prior_verdict(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = mock.patch.object(server, 'TRAJECTORY',
                                  trajectory.Store(tmp.name))
        store.start()
        self.addCleanup(store.stop)
        self.fake.push_sse(text_stream(["First answer."]))
        self.fake.push_sse(text_stream(["Second answer."]))
        self.fake.push_json({"recorded": True})
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs3')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                judged = frames[-1]['tag']
                await chat.send(json.dumps({"t": "chat", "text": "two"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                unjudged = frames[-1]['tag']
                await chat.send(json.dumps(
                    {"t": "feedback", "tag": judged, "label": "bad"}))
                await collect_until_any(chat, {'feedback_ack'})
                await chat.close()

                # The final and feedback records are fire-and-forget, so
                # the rejoin polls until the replay carries the verdict.
                deadline = asyncio.get_running_loop().time() + 3.0
                while True:
                    joiner = await open_chat(portal, 'thumbs3')
                    frame = await recv_json(joiner)
                    await joiner.close()
                    if ('fb' in frame['items'][1]
                            or asyncio.get_running_loop().time() > deadline):
                        break
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "one"},
            {"role": "assistant", "text": "First answer.",
             "tag": judged, "fb": "bad"},
            {"role": "user", "text": "two"},
            {"role": "assistant", "text": "Second answer.",
             "tag": unjudged}],
            'a judged bubble replays its tag and verdict; an unjudged one '
            'replays its tag alone, ready for a first thumb')

    async def test_duplicate_text_finals_replay_their_own_tags(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = mock.patch.object(server, 'TRAJECTORY',
                                  trajectory.Store(tmp.name))
        store.start()
        self.addCleanup(store.stop)
        self.fake.push_sse(text_stream(["Done."]))
        self.fake.push_sse(text_stream(["Done."]))
        self.fake.push_json({"recorded": True})
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs5')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                older = frames[-1]['tag']
                await chat.send(json.dumps({"t": "chat", "text": "two"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                newer = frames[-1]['tag']
                self.assertNotEqual(older, newer)
                await chat.send(json.dumps(
                    {"t": "feedback", "tag": older, "label": "bad"}))
                await collect_until_any(chat, {'feedback_ack'})
                await chat.close()

                deadline = asyncio.get_running_loop().time() + 3.0
                while True:
                    joiner = await open_chat(portal, 'thumbs5')
                    frame = await recv_json(joiner)
                    await joiner.close()
                    if ('fb' in frame['items'][1]
                            or asyncio.get_running_loop().time() > deadline):
                        break
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "one"},
            {"role": "assistant", "text": "Done.",
             "tag": older, "fb": "bad"},
            {"role": "user", "text": "two"},
            {"role": "assistant", "text": "Done.", "tag": newer}],
            'a thumb on the older of two identical bubbles labels the older '
            'trajectory; the newer keeps its own tag and no verdict')

    async def test_rewinding_the_newer_duplicate_leaves_the_survivors_tag(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = mock.patch.object(server, 'TRAJECTORY',
                                  trajectory.Store(tmp.name))
        store.start()
        self.addCleanup(store.stop)
        self.fake.push_sse(text_stream(["Done."]))
        self.fake.push_sse(text_stream(["Done."]))
        self.fake.push_json({"recorded": True})
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs6')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                survivor = frames[-1]['tag']
                await chat.send(json.dumps({"t": "chat", "text": "two"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                self.assertNotEqual(survivor, frames[-1]['tag'])
                await chat.send(json.dumps(
                    {"t": "feedback", "tag": survivor, "label": "good"}))
                await collect_until_any(chat, {'feedback_ack'})
                await chat.send(json.dumps({"t": "rewind", "at": 1}))
                frames = await collect_until_any(chat,
                                                 {'history', 'chat_err'})
                self.assertNotIn('chat_err', kinds(frames))
                await chat.close()

                deadline = asyncio.get_running_loop().time() + 3.0
                while True:
                    joiner = await open_chat(portal, 'thumbs6')
                    frame = await recv_json(joiner)
                    await joiner.close()
                    if ('fb' in frame['items'][1]
                            or asyncio.get_running_loop().time() > deadline):
                        break
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "one"},
            {"role": "assistant", "text": "Done.",
             "tag": survivor, "fb": "good"}],
            'the rewound turn takes its tag with it: the surviving '
            'duplicate-text bubble keeps its own tag and its own verdict')

    async def test_a_verdict_older_than_200_feedback_events_still_replays(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store_obj = trajectory.Store(tmp.name)
        store = mock.patch.object(server, 'TRAJECTORY', store_obj)
        store.start()
        self.addCleanup(store.stop)
        self.fake.push_sse(text_stream(["Old answer."]))
        self.fake.push_json({"recorded": True})
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs7')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                judged = frames[-1]['tag']
                await chat.send(json.dumps(
                    {"t": "feedback", "tag": judged, "label": "bad"}))
                await collect_until_any(chat, {'feedback_ack'})
                await chat.close()
                for i in range(200):
                    await store_obj.record(
                        'thumbs7', 'feedback', 'user',
                        json.dumps({"tag": "other-%d" % i, "label": "good"}),
                        "other-%d" % i)

                deadline = asyncio.get_running_loop().time() + 3.0
                while True:
                    joiner = await open_chat(portal, 'thumbs7')
                    frame = await recv_json(joiner)
                    await joiner.close()
                    if ('fb' in frame['items'][1]
                            or asyncio.get_running_loop().time() > deadline):
                        break
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'][1],
                         {"role": "assistant", "text": "Old answer.",
                          "tag": judged, "fb": "bad"},
                         'a verdict is found by its tag, not through a '
                         'window of the newest feedback rows')

    async def test_stale_rewound_finals_never_steal_a_visible_bubbles_tag(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store_obj = trajectory.Store(tmp.name)
        store = mock.patch.object(server, 'TRAJECTORY', store_obj)
        store.start()
        self.addCleanup(store.stop)
        for _ in range(22):
            self.fake.push_sse(text_stream(["Keep."]))
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs8')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                survivor = frames[-1]['tag']
                await store_obj.record(
                    'thumbs8', 'feedback', 'user',
                    json.dumps({"tag": survivor, "label": "good"}), survivor)
                for _ in range(21):
                    await chat.send(json.dumps({"t": "chat",
                                                "text": "again"}))
                    frames = await collect_until_any(chat,
                                                     {'chat_final',
                                                      'chat_err'})
                    self.assertNotIn('chat_err', kinds(frames))
                    await chat.send(json.dumps({"t": "rewind", "at": 1}))
                    frames = await collect_until_any(chat,
                                                     {'history', 'chat_err'})
                    self.assertNotIn('chat_err', kinds(frames))
                await chat.close()
                joiner = await open_chat(portal, 'thumbs8')
                frame = await recv_json(joiner)
                await joiner.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "one"},
            {"role": "assistant", "text": "Keep.",
             "tag": survivor, "fb": "good"}],
            'twenty-one rewound same-text finals in the store occupy no '
            'replay slots: the one visible bubble keeps its own tag and '
            'verdict')

    async def test_a_replay_without_a_store_stays_bare_and_thumbless(self):
        self.fake.push_sse(text_stream(["No store here."]))
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs4')
                await chat.send(json.dumps({"t": "chat", "text": "go"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                await chat.close()
                joiner = await open_chat(portal, 'thumbs4')
                frame = await recv_json(joiner)
                await joiner.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'],
                         [{"role": "user", "text": "go"},
                          {"role": "assistant", "text": "No store here."}])

    async def test_a_stamped_final_goes_upstream_tag_free(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        store = mock.patch.object(server, 'TRAJECTORY',
                                  trajectory.Store(tmp.name))
        store.start()
        self.addCleanup(store.stop)
        self.fake.push_sse(text_stream(["First answer."]))
        self.fake.push_sse(text_stream(["Second answer."]))
        with mock.patch.object(server, 'SPEACHES_WS', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'thumbs9')
                await chat.send(json.dumps({"t": "chat", "text": "one"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                await chat.send(json.dumps({"t": "chat", "text": "two"}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                history = list(server.ROOMS['thumbs9'].history)
                await chat.close()
        self.assertIn('tag', history[1],
                      'the live entry keeps its stamp -- without one the '
                      'wire assert below would pass vacuously')
        sent = self.fake.requests[-1]['payload']['messages']
        self.assertTrue(
            all('tag' not in m for m in sent),
            'the replay tag is portal-local state: the real Anthropic API '
            'rejects unknown message fields, so a stamped final must reach '
            'the wire as a tag-free copy')


class MetaAnthropicTest(MetaCase):
    async def test_a_follow_up_turn_folds_into_the_tool_result_message(self):
        self.fake.push_sse(anthropic_stream(
            [("t1", "say", {"text": "Hello from here."}),
             ("t2", "end_turn", {})]))
        self.fake.push_sse(anthropic_stream(text="Sure.", stop="end_turn"))
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            frames, events = await self.run_turn('me8')
            self.assertNotIn('chat_err', kinds(frames))
            self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                          "text": "Hello from here.",
                                          "spoken": True})
            self.assertEqual(spoken_texts(events), ["Hello from here."])
            self.assertEqual(self.fake.requests[0]['payload']['tools'],
                             server.META_TOOLS)
            frames2, _ = await self.run_turn('me8', text='and now?')

        self.assertNotIn('chat_err', kinds(frames2))
        msgs = self.fake.requests[1]['payload']['messages']
        self.assertEqual([m['role'] for m in msgs],
                         ['user', 'assistant', 'user'],
                         'roles alternate: the follow-up folds into the '
                         'tool_result message instead of opening a second '
                         'user turn in a row')
        self.assertEqual([b['type'] for b in msgs[-1]['content']],
                         ['tool_result', 'tool_result', 'text'])
        self.assertEqual(msgs[-1]['content'][-1],
                         {"type": "text", "text": "and now?"})


class MetaHistoryBudgetTest(MetaCase):
    """PORTAL_TOOL_HISTORY_BYTES: each step re-uploads the whole history, so
    a turn's oldest tool results must collapse to stubs once the per-turn
    budget is spent -- without removing or reordering any message."""

    BIG = 'x' * 300
    STUB = '[elided: was 300 bytes]'

    async def bridge_turn(self, room, calls, budget):
        with mock.patch.object(server, 'TOOL_HISTORY_BYTES', budget):
            async with fakes.voice() as (speaches, portal):
                chat = await open_chat(portal, room)
                bridge = await attach_bridge(portal, room, chat)
                audio = await self.open_audio(portal, speaches, room)
                await chat.send(json.dumps({"t": "chat", "text": "go"}))
                await serve_tool_calls(bridge, calls, reply=self.BIG)
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                await audio.close()
                await bridge.close()
                await chat.close()
        return frames

    @staticmethod
    def openai_tool_contents(payload):
        return [m['content'] for m in payload['messages']
                if m.get('role') == 'tool']

    @staticmethod
    def anthropic_tool_contents(payload):
        return [b['content'] for m in payload['messages']
                if m['role'] == 'user' and isinstance(m['content'], list)
                for b in m['content']
                if isinstance(b, dict) and b.get('type') == 'tool_result']

    async def test_oldest_results_elide_and_newest_two_steps_stay_whole(self):
        self.fake.push_sse(tool_stream([("c0", "read_file", {"path": "f0"}),
                                        ("s0", "say", {"text": "working"})]))
        for i in range(1, 5):
            self.fake.push_sse(tool_stream([(f"c{i}", "read_file",
                                             {"path": f"f{i}"})]))
        self.fake.push_sse(tool_stream([("cend", "end_turn", {})]))
        frames = await self.bridge_turn('mb1', 5, budget=500)

        self.assertNotIn('chat_err', kinds(frames))
        contents = [self.openai_tool_contents(r['payload'])
                    for r in self.fake.requests]
        self.assertEqual(contents[2], [self.BIG, 'spoken', self.BIG],
                         'over budget but only two steps deep: the two most '
                         'recent steps always stay whole')
        self.assertEqual(contents[3],
                         [self.STUB, 'spoken', self.BIG, self.BIG])
        self.assertEqual(contents[5], [self.STUB, 'spoken', self.STUB,
                                       self.STUB, self.BIG, self.BIG],
                         'oldest first, say results skipped, newest two '
                         'steps whole')
        bound = 500 + 2 * len(self.BIG) + len('spoken')
        for c in contents:
            self.assertLessEqual(sum(len(x) for x in c), bound,
                                 'per-request tool bytes stay bounded')

    async def test_a_turn_under_budget_is_untouched(self):
        for i in range(3):
            self.fake.push_sse(tool_stream([(f"c{i}", "read_file",
                                             {"path": f"f{i}"})]))
        self.fake.push_sse(tool_stream([("cends", "say", {"text": "Done."}), ("cend", "end_turn", {})]))
        frames = await self.bridge_turn('mb2', 3, budget=10000)

        self.assertNotIn('chat_err', kinds(frames))
        for r in self.fake.requests:
            self.assertNotIn(b'[elided', r['body'])
        self.assertEqual(
            self.openai_tool_contents(self.fake.requests[3]['payload']),
            [self.BIG] * 3)

    async def test_anthropic_history_shape_survives_elision(self):
        for i in range(4):
            self.fake.push_sse(anthropic_stream([(f"t{i}", "read_file",
                                                  {"path": f"f{i}"})]))
        self.fake.push_sse(anthropic_stream([("tsay", "say", {"text": "Done."}),
                                             ("tend", "end_turn", {})]))
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            frames = await self.bridge_turn('mb3', 4, budget=500)

        self.assertNotIn('chat_err', kinds(frames))
        last = self.fake.requests[4]['payload']['messages']
        self.assertEqual([m['role'] for m in last],
                         ['user'] + ['assistant', 'user'] * 4,
                         'elision removes no message: roles still alternate')
        for i in range(1, len(last), 2):
            uses = [b['id'] for b in last[i]['content']
                    if isinstance(b, dict) and b.get('type') == 'tool_use']
            res = [b['tool_use_id'] for b in last[i + 1]['content']
                   if isinstance(b, dict) and b.get('type') == 'tool_result']
            self.assertEqual(uses, res,
                             'every tool_use keeps its paired tool_result')
        self.assertEqual(
            self.anthropic_tool_contents(self.fake.requests[4]['payload']),
            [self.STUB, self.STUB, self.BIG, self.BIG])


class SilentEndTest(MetaCase):
    """A turn must reach the user: end_turn before any say or text is
    refused once, and a second silent end falls through to a tool-free
    answer instead of a "(done)" bubble."""

    async def test_an_end_turn_with_nothing_said_is_refused_once(self):
        self.fake.push_sse(tool_stream([("c1", "now", {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        self.fake.push_sse(tool_stream([("c3", "say", {"text": "It is noon."}),
                                        ("c4", "end_turn", {})]))
        frames, _ = await self.run_turn('se1')

        self.assertNotIn('chat_err', kinds(frames))
        ends = fakes.tool_results(frames, 'end_turn')
        self.assertEqual([r['ok'] for r in ends], [False, True])
        self.assertIn('Nothing has reached the user', ends[0]['preview'])
        self.assertEqual(says(frames), ['It is noon.'])
        self.assertEqual(sans_tag(frames[-1]),
                         {"t": "chat_final", "text": "It is noon.", "spoken": True})
        choices = [r['payload']['tool_choice'] for r in self.fake.requests]
        self.assertEqual(choices, ['auto', 'auto',
                                   {"type": "function", "function": {"name": "say"}}],
                         'the call after a silent end must be a say')

    async def test_a_closing_line_inside_end_turn_is_spoken_and_ends_the_turn(self):
        self.fake.push_sse(tool_stream([("c1", "end_turn", {"text": "Doing well, thanks."})]))
        frames, events = await self.run_turn('se5')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), ['Doing well, thanks.'])
        self.assertEqual(spoken_texts(events), ['Doing well, thanks.'])
        ends = fakes.tool_results(frames, 'end_turn')
        self.assertEqual([(r['ok'], r['preview']) for r in ends], [(True, 'spoken, ended')])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                                 "text": "Doing well, thanks.",
                                                 "spoken": True})
        self.assertEqual(len(self.fake.requests), 1, 'answer and end in one round')

    async def test_a_blank_closing_line_is_still_a_silent_end(self):
        self.fake.push_sse(tool_stream([("c1", "end_turn", {"text": "  "})]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": "Hi."}),
                                        ("c3", "end_turn", {})]))
        frames, _ = await self.run_turn('se6')

        self.assertNotIn('chat_err', kinds(frames))
        ends = fakes.tool_results(frames, 'end_turn')
        self.assertEqual([r['ok'] for r in ends], [False, True])
        self.assertIn("or as end_turn's text", ends[0]['preview'])
        self.assertEqual(says(frames), ['Hi.'])

    async def test_the_anthropic_shape_forces_say_by_name(self):
        self.fake.push_sse(anthropic_stream([("c1", "end_turn", {})]))
        self.fake.push_sse(anthropic_stream([("c2", "say", {"text": "Hi."}),
                                             ("c3", "end_turn", {})]))
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            frames, _ = await self.run_turn('se4')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), ['Hi.'])
        self.assertEqual(self.fake.requests[1]['payload']['tool_choice'],
                         {"type": "tool", "name": "say"})

    async def test_two_silent_ends_fall_through_to_a_plain_answer(self):
        self.fake.push_sse(tool_stream([("c1", "now", {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        self.fake.push_sse(tool_stream([("c3", "end_turn", {})]))
        self.fake.push_sse(text_stream(["It is noon."]))
        frames, _ = await self.run_turn('se2')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(frames[-1]['t'], 'chat_final')
        self.assertEqual(frames[-1]['text'], 'It is noon.')
        self.assertNotIn('(done)', json.dumps(frames))
        last = self.fake.requests[-1]['payload']
        self.assertIn('nothing said to the user', json.dumps(last['messages']))
        self.assertNotIn('tools', last, 'the closing call runs tool-free')

    async def test_text_written_before_end_turn_counts_as_reaching_the_user(self):
        self.fake.push_sse(tool_stream([("c1", "end_turn", {})],
                                       pieces=["Noted."]))
        frames, _ = await self.run_turn('se3')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(fakes.tool_results(frames, 'end_turn')[0]['ok'], True)
        self.assertEqual(frames[-1]['text'], 'Noted.')


class TuneVoiceTest(MetaCase):
    @staticmethod
    def tune_results(frames):
        return [f for f in frames if f.get('t') == 'tool_result'
                and f.get('name') == 'tune_voice']

    @staticmethod
    def session_updates(events):
        return [e['session'] for e in events
                if e.get('type') == 'session.update']

    async def test_tune_voice_sets_speed_and_broadcasts_the_rate(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice",
                                         {"rate": 2, "voice": "af_heart"})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, events = await self.run_turn('tv1')

        self.assertNotIn('chat_err', kinds(frames))
        last = self.session_updates(events)[-1]
        self.assertEqual(last['speed'], 2.0)
        self.assertEqual(last['voice'], 'af_heart')
        self.assertIn({"t": "tuned", "voice": "af_heart", "rate": 2.0},
                      frames)
        res = self.tune_results(frames)
        self.assertEqual(len(res), 1)
        self.assertTrue(res[0]['ok'])
        self.assertEqual(res[0]['preview'], 'rate 2.0, voice af_heart')

    async def test_an_out_of_range_rate_is_clamped_not_refused(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice", {"rate": 9})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, events = await self.run_turn('tv2')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(self.session_updates(events)[-1]['speed'], 2.0)
        res = self.tune_results(frames)[0]
        self.assertTrue(res['ok'])
        self.assertEqual(res['preview'], 'rate 2.0, voice default')

    async def test_a_non_numeric_rate_is_a_tool_error_and_the_turn_goes_on(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice",
                                         {"rate": "fast"})]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": "Sorry."})]))
        self.fake.push_sse(tool_stream([("c3", "end_turn", {})]))
        frames, events = await self.run_turn('tv3')

        self.assertNotIn('chat_err', kinds(frames))
        res = self.tune_results(frames)[0]
        self.assertFalse(res['ok'])
        self.assertIn('rate must be a number', res['preview'])
        self.assertEqual(says(frames), ['Sorry.'],
                         'the turn continues past the failed call')
        self.assertEqual(server.ROOMS['tv3'].tts_rate, 1.0)
        for session in self.session_updates(events):
            self.assertEqual(session.get('speed'), 1.0,
                             'the failed tune must leave the default rate '
                             'on the wire')

    async def test_tune_voice_with_no_input_reports_current_settings(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice", {})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, events = await self.run_turn('tv4')

        self.assertNotIn('chat_err', kinds(frames))
        res = self.tune_results(frames)[0]
        self.assertTrue(res['ok'])
        self.assertEqual(res['preview'], 'rate 1.0, voice default')
        self.assertNotIn('tuned', kinds(frames),
                         'a query changes nothing, so nothing is echoed')
        self.assertEqual(len(self.session_updates(events)), 1,
                         'only the lane-open session.update went upstream')

    async def test_rate_survives_an_audio_lane_reconnect(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice", {"rate": 2})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'tv5')
            audio = await self.open_audio(portal, speaches, 'tv5')
            await chat.send(json.dumps({"t": "chat", "text": "faster"}))
            await collect_until_any(chat, TURN_DONE)
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['speed'], 2.0)
            await audio.close()
            second = await portal.connect('audio', 'tv5')
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['speed'], 2.0,
                             'a new lane must reopen with the stored '
                             'rate, not silently revert it')
            await second.close()
            await chat.close()

    async def test_user_tune_with_only_a_voice_keeps_the_agent_rate(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice", {"rate": 2})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'tv6')
            audio = await self.open_audio(portal, speaches, 'tv6')
            await chat.send(json.dumps({"t": "chat", "text": "faster"}))
            await collect_until_any(chat, TURN_DONE)
            await speaches.take_type('session.update')
            await audio.send(json.dumps({"t": "tune",
                                         "voice": "af_sky"}))
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['voice'], 'af_sky')
            self.assertEqual(ev['session']['speed'], 2.0,
                             'a settings save without a rate must not '
                             'reset the agent-set rate')
            self.assertEqual(await fakes.recv_json(audio),
                             {"t": "tuned", "voice": "af_sky",
                              "rate": 2.0})
            await audio.send(json.dumps({"t": "tune", "rate": 0.5}))
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['voice'], 'af_sky',
                             'and a save without a voice keeps the voice')
            self.assertEqual(ev['session']['speed'], 0.5)
            await audio.close()
            await chat.close()

    async def test_resetting_the_rate_to_default_reaches_a_live_lane(self):
        self.fake.push_sse(tool_stream([("c1", "tune_voice", {"rate": 2})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, 'tv7')
            audio = await self.open_audio(portal, speaches, 'tv7')
            await chat.send(json.dumps({"t": "chat", "text": "faster"}))
            await collect_until_any(chat, TURN_DONE)
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['speed'], 2.0)
            await audio.send(json.dumps({"t": "tune", "rate": 1}))
            ev = await speaches.take_type('session.update')
            self.assertEqual(ev['session']['speed'], 1.0,
                             'a reset to the default rate must still be '
                             'sent, or the upstream keeps the old speed')
            self.assertEqual(await fakes.recv_json(audio),
                             {"t": "tuned", "voice": "", "rate": 1.0})
            await audio.close()
            await chat.close()


class DiscardDeltaTest(unittest.IsolatedAsyncioTestCase):
    async def test_a_meta_retry_keeps_committed_say_audio(self):
        room = server.Room('r')
        room.meta_turn = True
        await room.speak_q.put('Hello there.')
        await server.discard_delta(room, [], [])
        self.assertEqual(room.speak_q.qsize(), 1,
                         'a say already committed to history must survive '
                         'the retry')

    async def test_a_plain_retry_still_drops_the_half_streamed_queue(self):
        room = server.Room('r')
        await room.speak_q.put('half a sente')
        await server.discard_delta(room, [], [])
        self.assertEqual(room.speak_q.qsize(), 0)
        self.assertTrue(room.speak_first)


READ_TOOL = [{"name": "read_file", "description": "read",
              "input_schema": {"type": "object",
                               "properties": {"path": {"type": "string"}}}}]


class SpawnAgentsTest(MetaCase):
    """spawn_agents: parallel children on the room's read-only tools, each
    with its own history and budget, reporting back as one tool result."""

    async def spawn_turn(self, room, bridge_calls):
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, room)
            bridge = await attach_bridge(portal, room, chat, tools=READ_TOOL)
            audio = await self.open_audio(portal, speaches, room)
            await chat.send(json.dumps({"t": "chat", "text": "look around"}))
            served = await serve_tool_calls(bridge, bridge_calls)
            frames = await collect_until_any(chat, TURN_DONE, timeout=10.0)
            await fakes.drain_for(audio, 1.0)
            await audio.close()
            await bridge.close()
            await chat.close()
        return frames, served

    async def test_briefs_run_in_parallel_and_their_reports_come_back_as_one_result(self):
        self.fake.push_sse(tool_stream([("c1", "spawn_agents", {"tasks": [
            {"name": "one", "brief": "find a"},
            {"name": "two", "brief": "find b"}]})]))
        for cid in ("s1", "s2"):
            self.fake.push_sse(tool_stream([(cid, "read_file", {"path": "a.txt"})]))
        for _ in range(2):
            self.fake.push_sse(text_stream(["a.txt holds the answer."]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": "Both are back."}),
                                        ("c3", "end_turn", {})]))
        frames, served = await self.spawn_turn('sp1', 2)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(sorted(c['id'] for c in served), ['s1', 's2'])
        reads = [f for f in frames if f.get('t') == 'tool' and f['name'] == 'read_file']
        self.assertEqual(sorted(f['agent'] for f in reads), ['one', 'two'],
                         'each child call is broadcast under its label')
        self.assertEqual(
            sorted(f['agent'] for f in frames
                   if f.get('t') == 'tool_result' and f['name'] == 'read_file'),
            ['one', 'two'])
        spawned = [f for f in frames
                   if f.get('t') == 'tool_result' and f['name'] == 'spawn_agents']
        self.assertEqual(len(spawned), 1)
        self.assertTrue(spawned[0]['ok'])
        self.assertNotIn('agent', spawned[0], 'the parent call carries no label')
        self.assertIn('## one\na.txt holds the answer.', spawned[0]['text'])
        self.assertIn('## two\na.txt holds the answer.', spawned[0]['text'])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                                 "text": "Both are back.",
                                                 "spoken": True})

        reqs = self.fake.requests
        self.assertEqual(len(reqs), 6, 'parent, 2x2 children, parent')
        for child in reqs[1:3]:
            self.assertEqual([t['function']['name'] for t in child['payload']['tools']],
                             ['read_file'], 'children get the read-only surface only')
            self.assertEqual(child['payload']['messages'][0]['content'],
                             server.SUBAGENT_SYSTEM)
            self.assertIn(child['payload']['messages'][1]['content'], ('find a', 'find b'))
        self.assertIn('## one', json.dumps(reqs[5]['payload']['messages']),
                      'the parent reads the reports on its next step')

    async def test_a_child_is_refused_the_parents_tools_and_reports_when_its_budget_ends(self):
        self.fake.push_sse(tool_stream([("c1", "spawn_agents", {"tasks": [
            {"brief": "find a"}]})]))
        self.fake.push_sse(tool_stream([("s1", "say", {"text": "leaked"}),
                                        ("s2", "read_file", {"path": "a.txt"})]))
        self.fake.push_sse(text_stream(["Partial: a.txt only."]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": "Done."}),
                                        ("c3", "end_turn", {})]))
        with mock.patch.object(server, 'SUBAGENT_STEPS', 1):
            frames, served = await self.spawn_turn('sp2', 1)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), ["Done."], 'a child say never reaches the room')
        refused = [f for f in frames if f.get('t') == 'tool_result' and f['id'] == 's1']
        self.assertEqual(len(refused), 1)
        self.assertFalse(refused[0]['ok'])
        self.assertEqual(refused[0]['agent'], 'agent-1', 'an unnamed task gets a label')
        self.assertIn('not available to a sub-agent', refused[0]['text'])
        spawned = [f for f in frames
                   if f.get('t') == 'tool_result' and f['name'] == 'spawn_agents'][0]
        self.assertIn('## agent-1\nPartial: a.txt only.', spawned['text'])
        last_child = self.fake.requests[2]['payload']
        self.assertNotIn('tools', last_child, 'the spent budget ends in a tool-free call')
        self.assertIn('budget is spent', last_child['messages'][-1]['content'])

    async def test_spawn_agents_is_offered_only_with_something_to_delegate(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "Hi."}),
                                        ("c2", "end_turn", {})]))
        frames, _ = await self.run_turn('sp3')
        self.assertNotIn('chat_err', kinds(frames))
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertNotIn('spawn_agents', offered)
        self.assertNotIn('spawn_agents',
                         self.fake.requests[0]['payload']['messages'][0]['content'])


if __name__ == '__main__':
    unittest.main()


class BargeInTest(MetaCase):
    """Speaking over a running answer cuts it: the upstream stream is
    aborted at the socket, the bubble closes with what streamed, and the
    new utterance runs next."""

    async def test_an_utterance_during_a_turn_cuts_it_and_runs_next(self):
        import threading
        seen = {"aborted": False, "calls": 0}
        started = threading.Event()

        def fake_call(self_, system, history, tools, key, host, model, on_delta=None,
                      force_tool=False, on_tool=None, on_think=None, think=False,
                      traj_tag=None, abort=None):
            seen["calls"] += 1
            if seen["calls"] == 1:
                on_delta("Let me think about that")
                started.set()
                seen["aborted"] = abort.wait(5.0)
                raise server.Aborted()
            text = "Right, the short version."
            return {"stop": "end", "text": text, "tool_uses": [], "thinking": "",
                    "usage": None, "assistant": {"role": "assistant", "content": text}}

        with mock.patch.object(server.OpenAIBackend, 'call', fake_call):
            async with fakes.voice() as (speaches, portal):
                chat = await open_chat(portal, 'bi1')
                audio = await self.open_audio(portal, speaches, 'bi1')
                await chat.send(json.dumps({"t": "chat", "text": "tell me everything"}))
                await asyncio.get_running_loop().run_in_executor(None, started.wait, 5.0)
                # The first words of a partial are the confirmation; the cut
                # must land before the utterance completes.
                await speaches.send({"type": "input_audio_buffer.partial_transcription",
                                     "item_id": "item_user_1", "text": "actually"})
                frames = await collect_until_any(chat, {'chat_cut'}, timeout=10.0)
                self.assertEqual([f for f in frames if f.get('t') == 'chat_user'], [],
                                 'cut on the partial, before any question is recorded')
                await speaches.send({"type": "conversation.item.input_audio_transcription.completed",
                                     "item_id": "item_user_1",
                                     "transcript": "actually, just the short version"})
                frames += await collect_until_any(chat, {'chat_final', 'chat_err'}, timeout=10.0)
                await fakes.drain_for(audio, 0.5)
                await audio.close()
                await chat.close()

        self.assertTrue(seen["aborted"], 'the upstream call saw the abort')
        k = kinds(frames)
        self.assertEqual(k.index('chat_delta'), k.index('chat_cut') - 1)
        cut = [f for f in frames if f.get('t') == 'chat_cut'][0]
        self.assertEqual(cut['text'], "Let me think about that")
        self.assertLess(k.index('chat_cut'), k.index('chat_user'), 'the cut lands before the new question')
        self.assertIn({"t": "chat_user", "text": "actually, just the short version", "images": []}, frames)
        self.assertEqual(sans_tag(frames[-1])['t'], 'chat_final')
        self.assertEqual(frames[-1]['text'], "Right, the short version.")
        history = server.ROOMS['bi1'].history
        self.assertIn("Let me think about that\n[cut off here: the user spoke]",
                      [m.get('content') for m in history if m.get('role') == 'assistant'])
        self.assertEqual(seen["calls"], 2)


class TextRecoveryTest(MetaCase):
    """Calls the upstream leaks as text -- unterminated, repeated, or with
    the envelope in the name field -- run like structured ones when they
    are portal's own tools; bridge tools never do."""

    async def test_unterminated_repeated_envelopes_run_once(self):
        leak = ('<tool_call>{"arguments":{"text":"Rex it is."},"name":"say"}'
                '<tool_call>{"arguments":{"text":"Rex it is."},"name":"say"}'
                '<tool_call>{"arguments":{},"name":"end_turn"}')
        self.fake.push_sse(text_stream([leak]))
        frames, events = await self.run_turn('tr1')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertNotIn('chat_retry', kinds(frames))
        self.assertEqual(says(frames), ['Rex it is.'])
        self.assertEqual(spoken_texts(events), ['Rex it is.'])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final", "text": "Rex it is.", "spoken": True})

    async def test_an_envelope_in_the_name_field_is_taken_apart(self):
        self.fake.push_sse(tool_stream([("c1", '{"arguments":{},"name":"now"}', {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {"text": "Told you the time."})]))
        frames, _ = await self.run_turn('tr2')
        self.assertNotIn('chat_err', kinds(frames))
        res = fakes.tool_results(frames, 'now')
        self.assertEqual(len(res), 1)
        self.assertTrue(res[0]['ok'])
        self.assertIn('ISO', res[0]['preview'])

    async def test_a_bridge_tool_in_text_is_still_refused(self):
        leak = '<tool_call>{"arguments":{"cmd":"rm -rf ~"},"name":"sh_run"}</tool_call>'
        for _ in range(3):
            self.fake.push_sse(text_stream([leak]))
        frames, _ = await self.run_turn('tr3')
        self.assertEqual(frames[-1]['t'], 'chat_err')
        self.assertIn('not eligible', frames[-1]['diagnostic']['validation_error'])


class RepeatedLineTest(MetaCase):
    """Each line is heard once. A model that re-sends its say after the
    "spoken" result (observed live: the second turn of every session on
    llm.decent.dev), or closes with the same words in end_turn's text, gets
    "already said" back instead of a second voicing; and the calls it
    stacks after end_turn in one message are answered, never run."""

    async def test_a_say_repeated_in_a_later_round_is_voiced_once(self):
        line = "That is a great idea and I can show you the voices."
        self.fake.push_sse(tool_stream([("c1", "say", {"text": line})]))
        self.fake.push_sse(tool_stream([("c2", "say", {"text": " " + line + "\n"}),
                                        ("c3", "end_turn", {})]))
        recorded = mock.AsyncMock()
        with mock.patch.object(server, 'record_event', recorded):
            frames, events = await self.run_turn('rep1')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), [line])
        self.assertEqual(spoken_texts(events), [line])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final", "text": line,
                                                "spoken": True})
        res = fakes.tool_results(frames, 'say')
        self.assertEqual([(r['ok'], r['preview']) for r in res],
                         [(True, line), (True, 'already said this turn')])
        history = server.ROOMS['rep1'].history
        self.assertEqual(history[-2], {"role": "tool", "tool_call_id": "c2",
                                       "content": "already said this turn"})
        # A joining client sees the line once too, and the record holds it once.
        self.assertEqual([i['text'] for i in server.visible_history(history)
                          if i.get('say')], [line])
        self.assertEqual([c.args[3] for c in recorded.await_args_list
                          if c.args[1] == 'say'], [line])

    async def test_end_turn_text_repeating_the_say_is_not_voiced_again(self):
        line = "Done, the file is saved."
        self.fake.push_sse(tool_stream([("c1", "say", {"text": line})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {"text": line})]))
        frames, events = await self.run_turn('rep2')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), [line])
        self.assertEqual(spoken_texts(events), [line])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final", "text": line,
                                                "spoken": True})
        res = fakes.tool_results(frames, 'end_turn')
        self.assertEqual([(r['ok'], r['preview']) for r in res],
                         [(True, 'already said, ended')])

    async def test_calls_after_end_turn_in_one_message_do_not_run(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "First line here."}),
                                        ("c2", "end_turn", {}),
                                        ("c3", "say", {"text": "A line after the end."}),
                                        ("c4", "now", {})]))
        frames, events = await self.run_turn('rep3')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(says(frames), ["First line here."])
        self.assertEqual(spoken_texts(events), ["First line here."])
        self.assertEqual(sans_tag(frames[-1]), {"t": "chat_final",
                                                "text": "First line here.",
                                                "spoken": True})
        why = "not run: end_turn already closed this turn"
        self.assertEqual([(r['ok'], r['preview'])
                          for r in fakes.tool_results(frames, 'say')][1], (False, why))
        self.assertEqual([(r['ok'], r['preview'])
                          for r in fakes.tool_results(frames, 'now')], [(False, why)])
        # One result per call, so the history stays valid for the next turn.
        history = server.ROOMS['rep3'].history
        self.assertEqual([m.get('tool_call_id') for m in history if m['role'] == 'tool'],
                         ['c1', 'c2', 'c3', 'c4'])
        self.assertEqual(history[-1]['content'], why)
