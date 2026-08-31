"""Meta mode: the say/end_turn loop a live audio lane switches on."""

import asyncio
import json
import tempfile
import unittest
from unittest import mock

import fakes
from fakes import (TURN_DONE, REPLY, WHOLE, FakeHTTPS, FakeSpeaches, PortalServer,
                   attach_bridge, collect_until_any, open_chat, openai_chunk,
                   recv_json, serve_tool_calls)

import server
import trajectory

from test_chat import deltas, final, kinds, text_stream


def tool_stream(calls, pieces=()):
    """An OpenAI SSE body that thinks in `pieces` and then calls `calls`."""
    chunks = [openai_chunk({"role": "assistant", "content": ""})]
    chunks += [openai_chunk({"content": p}) for p in pieces]
    for i, (cid, name, args) in enumerate(calls):
        chunks.append(openai_chunk({"tool_calls": [
            {"index": i, "id": cid, "type": "function",
             "function": {"name": name, "arguments": json.dumps(args)}}]}))
    chunks.append(openai_chunk({}, finish_reason="tool_calls"))
    return chunks


def anthropic_stream(calls=(), text='', stop='tool_use'):
    """An Anthropic SSE body that says `text` and then calls `calls`."""
    frames = []
    idx = 0
    if text:
        frames += [
            {"type": "content_block_start", "index": idx,
             "content_block": {"type": "text", "text": ""}},
            {"type": "content_block_delta", "index": idx,
             "delta": {"type": "text_delta", "text": text}},
            {"type": "content_block_stop", "index": idx}]
        idx += 1
    for cid, name, args in calls:
        frames += [
            {"type": "content_block_start", "index": idx,
             "content_block": {"type": "tool_use", "id": cid,
                               "name": name, "input": {}}},
            {"type": "content_block_delta", "index": idx,
             "delta": {"type": "input_json_delta",
                       "partial_json": json.dumps(args)}},
            {"type": "content_block_stop", "index": idx}]
        idx += 1
    frames.append({"type": "message_delta", "delta": {"stop_reason": stop}})
    return frames


def spoken_texts(events):
    """What actually reached the synthesiser, in order."""
    return [e['item']['content'][0]['text']
            for e in events if e.get('type') == 'conversation.item.create']


def says(frames):
    return [f['text'] for f in frames if f.get('t') == 'say']


def sans_tag(frame):
    """chat_final carries a per-attempt trajectory tag (a fresh uuid), so
    equality asserts strip it and pin everything that is deterministic."""
    f = dict(frame)
    f.pop("tag", None)
    return f


class MetaCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEAK_MIN_CHARS=10, META_ON=True)
        self.env.start()
        self.addCleanup(self.env.stop)

    async def open_audio(self, portal, speaches, room):
        ws = await portal.connect('audio', room)
        await speaches.take_type('session.update')
        return ws

    async def run_turn(self, room, text='hi'):
        """One chat turn with a live audio lane; returns (chat frames,
        speaches events after the speak queue drained)."""
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, room)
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
                                   'chime'])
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
            async with FakeSpeaches() as speaches, PortalServer() as portal:
                with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
        self.fake.push_sse(tool_stream([("cend", "end_turn", {})]))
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
        self.fake.push_sse(anthropic_stream([("tend", "end_turn", {})]))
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
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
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
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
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
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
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


if __name__ == '__main__':
    unittest.main()
