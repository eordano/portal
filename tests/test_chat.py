"""The agent loop over a real ?intent=realtime socket, with a faked LLM."""

import asyncio
import json
import threading
import unittest
from unittest import mock

import fakes
from fakes import (TURN_DONE, FakeHTTPS, PortalServer, attach_bridge, collect_until_any,
                   drain_for, open_chat, openai_chunk, recv_json,
                   serve_tool_calls)

import server

from test_streaming import INTERLEAVED_OPENAI_CHUNKS


def text_stream(pieces, finish_reason='stop'):
    return ([openai_chunk({"role": "assistant", "content": ""})]
            + [openai_chunk({"content": p}) for p in pieces]
            + [openai_chunk({}, finish_reason=finish_reason)])


def tool_call_stream(name, args):
    return [openai_chunk({"role": "assistant", "content": ""}),
            openai_chunk({"tool_calls": [
                {"index": 0, "id": "call_w", "type": "function",
                 "function": {"name": name, "arguments": json.dumps(args)}}]}),
            openai_chunk({}, finish_reason="tool_calls")]


def kinds(frames):
    return [f.get('t') for f in frames]


def deltas(frames):
    return ''.join(f['text'] for f in frames if f.get('t') == 'chat_delta')


def final(frames):
    finals = [f for f in frames if f.get('t') == 'chat_final']
    assert len(finals) == 1, 'expected exactly one chat_final, got %d' % len(finals)
    return finals[0]['text']


class ChatCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEACHES_WS='')
        self.env.start()
        self.addCleanup(self.env.stop)

    async def ask(self, portal, room, text='hi'):
        ws = await open_chat(portal, room)
        await ws.send(json.dumps({"t": "chat", "text": text}))
        frames = await collect_until_any(ws, TURN_DONE)
        await ws.close()
        return frames


class BrainOffTest(ChatCase):
    """Auto-answer off: a sent message is recorded and nothing runs until a
    reader asks for a turn with t:generate (the in-conversation brain button).
    The model must not be called at all in between."""

    async def test_a_send_with_answer_false_records_but_never_calls_the_model(self):
        self.fake.push_sse(text_stream(["Should not be used."]))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'b1')
            await ws.send(json.dumps({"t": "chat", "text": "note this",
                                      "answer": False}))
            frames = await fakes.drain_for(ws, 0.4)
            self.assertNotIn('chat_start', kinds(frames))
            self.assertNotIn('chat_final', kinds(frames))
            self.assertEqual(self.fake.requests, [],
                             'brain off must not reach the model at all')
            await ws.close()

    async def test_generate_answers_the_recorded_message(self):
        self.fake.push_sse(text_stream(["Noted."]))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'b2')
            await ws.send(json.dumps({"t": "chat", "text": "what broke?",
                                      "answer": False}))
            await fakes.drain_for(ws, 0.3)
            await ws.send(json.dumps({"t": "generate"}))
            frames = await collect_until_any(ws, TURN_DONE)
            self.assertNotIn('chat_err', kinds(frames))
            self.assertEqual(final(frames), 'Noted.')
            # The recorded message is what got answered, and it is carried
            # exactly once -- a generate must not re-append it.
            sent = self.fake.requests[0]['payload']['messages']
            users = [m for m in sent if m['role'] == 'user']
            self.assertEqual([m['content'] for m in users], ['what broke?'])
            await ws.close()

    async def test_generate_with_nothing_unanswered_is_an_error(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'b3')
            await ws.send(json.dumps({"t": "generate"}))
            frames = await collect_until_any(ws, {'chat_err'})
            err = [f for f in frames if f['t'] == 'chat_err'][0]
            self.assertIn('no unanswered message', err['e'])
            self.assertEqual(self.fake.requests, [])
            await ws.close()

    async def test_a_send_without_the_flag_still_answers(self):
        self.fake.push_sse(text_stream(["Sure."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'b4', 'hello')
            self.assertEqual(final(frames), 'Sure.')


class StreamingTurnTest(ChatCase):
    async def test_deltas_concatenate_to_chat_final(self):
        pieces = ["The build ", "finished in forty seconds. ",
                  "Nothing else to report."]
        self.fake.push_sse(text_stream(pieces))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c1')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(kinds(frames)[0], 'chat_start')
        self.assertEqual(kinds(frames)[-1], 'chat_final')
        self.assertGreater(kinds(frames).count('chat_delta'), 1)
        self.assertEqual(kinds(frames).count('chat_final'), 1)
        self.assertEqual(deltas(frames), final(frames))
        self.assertEqual(final(frames), ''.join(pieces))

    async def test_delta_order_is_generation_order(self):
        pieces = ["one ", "two ", "three ", "four ", "five."]
        self.fake.push_sse(text_stream(pieces))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c2')
        self.assertEqual([f['text'] for f in frames if f.get('t') == 'chat_delta'],
                         pieces)

    async def test_no_delta_arrives_after_chat_final(self):
        """The deltas are dispatched from the executor thread, so nothing but an
        explicit wait keeps chat_final from overtaking them."""
        pieces = ["Hi there.", "\n"]
        self.fake.push_sse(text_stream(pieces))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'c10')
            await ws.send(json.dumps({"t": "chat", "text": "hi"}))
            frames = await drain_for(ws, 1.0)
            await ws.close()
        self.assertEqual(kinds(frames),
                         ['chat_start', 'chat_delta', 'chat_delta', 'chat_final'])

    async def test_chat_final_strips_what_the_deltas_carried_verbatim(self):
        """Divergence from the contract's equality, pinned rather than assumed:
        chat_final is stripped, the deltas are not."""
        self.fake.push_sse(text_stream(["Hi there.", "\n"]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c3')
        self.assertEqual(deltas(frames), 'Hi there.\n')
        self.assertEqual(final(frames), 'Hi there.')
        self.assertEqual(deltas(frames).strip(), final(frames))

    async def test_empty_reply_is_an_error_not_an_empty_final(self):
        self.fake.push_sse(text_stream([]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c4')
        self.assertEqual(kinds(frames)[-1], 'chat_err')
        self.assertNotIn('chat_final', kinds(frames))

    async def test_upstream_failure_is_retried_then_surfaces_as_chat_err(self):
        for _ in range(3):
            self.fake.push_raw(json.dumps({"error": {"message": "nope"}}), status=500)
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c5')
        self.assertEqual(kinds(frames)[-1], 'chat_err')
        self.assertIn('llm.test/v1/chat/completions 500', frames[-1]['e'])
        self.assertEqual(kinds(frames).count('chat_retry'), 2)
        self.assertEqual(len(self.fake.requests), 3)

    async def test_a_failure_that_another_attempt_cannot_fix_is_not_retried(self):
        self.fake.push_raw(json.dumps({"error": {"message": "bad key"}}), status=401)
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c5b')
        self.assertEqual(kinds(frames), ['chat_start', 'chat_err'])
        self.assertEqual(len(self.fake.requests), 1)

    async def test_a_reply_that_dies_mid_stream_is_asked_again(self):
        """The failure this pins is the one that reads worst: a sentence half
        arrives, the model server OOMs, and the turn ends on a litellm
        traceback. The retry replaces the half sentence rather than continuing
        it, so the client is told to drop what it has."""
        oom = ('litellm.MidStreamFallbackError: litellm.APIConnectionError: '
               'DriverError(CUDA_ERROR_OUT_OF_MEMORY, "out of memory")')
        self.fake.push_sse([openai_chunk({"content": "The build fin"}),
                            {"error": {"message": oom}}])
        self.fake.push_sse(text_stream(["The build finished in forty seconds."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c5c')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'The build finished in forty seconds.')
        retries = [f for f in frames if f.get('t') == 'chat_retry']
        self.assertEqual(len(retries), 1)
        self.assertIn('GPU memory', retries[0]['e'])
        self.assertEqual(retries[0]['attempt'], 1)
        # The abandoned fragment is still in the transcript of the socket --
        # it is the chat_retry that tells the client to throw it away.
        self.assertEqual(kinds(frames).index('chat_retry'),
                         kinds(frames).index('chat_delta') + 1)
        self.assertEqual(len(self.fake.requests), 2)
        # Nothing from the failed attempt reaches the history the retry sends.
        self.assertEqual([m['role'] for m in self.fake.requests[1]['payload']['messages']],
                         ['system', 'user'])


class NonStreamingTurnTest(ChatCase):
    async def test_stream_off_keeps_the_old_transport_and_emits_no_deltas(self):
        self.env.stop()
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=False, SPEACHES_WS='')
        self.env.start()
        self.fake.push_json({"choices": [{"message": {
            "role": "assistant", "content": "plain answer"}}]})
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c6')
        self.assertEqual(kinds(frames), ['chat_start', 'chat_final'])
        self.assertEqual(final(frames), 'plain answer')
        self.assertNotIn('stream', self.fake.requests[0]['payload'])


class ToolTurnTest(ChatCase):
    async def test_streamed_tool_call_runs_the_tool_and_the_turn_continues(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["a.txt says hello", " and src has foo."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'c7')
            bridge = await attach_bridge(portal, 'c7', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            calls = await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual([c['name'] for c in calls], ['read_file', 'grep'])
        self.assertEqual([c['input'] for c in calls],
                         [{"path": "a.txt"}, {"pattern": "foo", "path": "src"}])
        announced = [f for f in frames if f.get('t') == 'tool']
        self.assertEqual([a['name'] for a in announced], ['read_file', 'grep'])
        self.assertEqual(final(frames), 'a.txt says hello and src has foo.')
        self.assertEqual(deltas(frames), final(frames))

        self.assertIs(self.fake.requests[0]['payload']['stream'], True)
        self.assertIs(self.fake.requests[1]['payload']['stream'], True)
        second = self.fake.requests[1]['payload']['messages']
        self.assertEqual([m['role'] for m in second][-2:], ['tool', 'tool'])
        self.assertEqual(second[-1]['content'], 'file contents')
        self.assertEqual([t['function']['name']
                          for t in second[-3]['tool_calls']],
                         ['read_file', 'grep'])

    async def test_tool_preamble_streams_but_chat_final_is_the_last_round_only(self):
        """Divergence from the contract's equality, pinned rather than assumed:
        text emitted before a tool call is streamed as deltas, while chat_final
        carries only the text of the round that ended the turn."""
        preamble = "Let me look at that file."
        self.fake.push_sse(
            [openai_chunk({"content": preamble})]
            + INTERLEAVED_OPENAI_CHUNKS[1:])
        self.fake.push_sse(text_stream(["Read it."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'c8')
            bridge = await attach_bridge(portal, 'c8', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'Read it.')
        self.assertEqual(deltas(frames), preamble + 'Read it.')

    async def test_the_opening_step_of_a_folder_turn_must_call_a_tool(self):
        """A model left to choose says it will read the folder and then does
        not, so the first step is required to call and the rest are free --
        a turn where every step is required could never produce an answer."""
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["a.txt says hello"]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'c9')
            bridge = await attach_bridge(portal, 'c9', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(self.fake.requests[0]['payload']['tool_choice'], 'required')
        self.assertEqual(self.fake.requests[1]['payload']['tool_choice'], 'auto')

    async def test_no_bridge_means_no_tools_are_offered(self):
        self.fake.push_sse(text_stream(["No file access here."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'c9')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertNotIn('tools', self.fake.requests[0]['payload'])

    async def test_the_system_prompt_names_the_attached_folder_and_its_tools(self):
        """A model told only that it "may have file tools" answers "what is in
        this folder?" with an invented listing under an invented path. The
        prompt carries the root and the tool names for every turn."""
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["a.txt says hello"]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'sys1')
            bridge = await attach_bridge(portal, 'sys1', chat)
            await chat.send(json.dumps({"t": "chat", "text": "what is in this folder?"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        system = self.fake.requests[0]['payload']['messages'][0]
        self.assertEqual(system['role'], 'system')
        self.assertIn('/srv/project', system['content'])
        self.assertIn('read_file', system['content'])
        self.assertIn('grep', system['content'])

    async def test_without_a_bridge_the_prompt_forbids_guessing_at_files(self):
        self.fake.push_sse(text_stream(["No folder is attached."]))
        async with PortalServer() as portal:
            await self.ask(portal, 'sys2', 'what is in this folder?')
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertIn('No console bridge is attached', system)
        self.assertNotIn('/srv/project', system)

    async def test_a_spent_tool_budget_still_ends_in_an_answer(self):
        """Eight rounds of reading and then "(stopped: tool-call limit
        reached)" throws the reading away. The last call drops the tools, so
        the model has to answer from what it already has."""
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Read two of them; docs/ is unread."]))
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_TOOL_STEPS', 1):
                chat = await open_chat(portal, 'budget')
                bridge = await attach_bridge(portal, 'budget', chat)
                await chat.send(json.dumps({"t": "chat", "text": "explore it"}))
                await serve_tool_calls(bridge, 2)
                frames = await collect_until_any(chat, TURN_DONE)
                await bridge.close()
                await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'Read two of them; docs/ is unread.')
        last = self.fake.requests[1]['payload']
        self.assertNotIn('tools', last)
        self.assertIn('tool budget', last['messages'][-1]['content'])

    async def hello_status(self, root_msg):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'grants')
            bridge = await portal.connect('bridge', 'grants')
            await bridge.send(json.dumps(root_msg))
            while True:
                status = await recv_json(chat)
                if status.get('t') == 'bridge' and status.get('connected'):
                    break
            await bridge.close()
            await chat.close()
        return status

    async def test_write_tools_are_stripped_when_write_was_not_granted(self):
        status = await self.hello_status({
            't': 'hello', 'root': 'project', 'write': False,
            'tools': [
                {'name': 'read_file', 'input_schema': {'type': 'object'}},
                {'name': 'write_file', 'input_schema': {'type': 'object'}},
                {'name': 'edit_file', 'input_schema': {'type': 'object'}},
            ],
        })
        self.assertIs(status['write'], False)
        self.assertEqual(status['tools'], ['read_file'])

    async def test_a_write_grant_admits_only_the_two_write_tools(self):
        status = await self.hello_status({
            't': 'hello', 'root': 'project', 'write': True,
            'tools': [
                {'name': 'read_file', 'input_schema': {'type': 'object'}},
                {'name': 'write_file', 'input_schema': {'type': 'object'}},
                {'name': 'rm_rf', 'input_schema': {'type': 'object'}},
            ],
        })
        self.assertIs(status['write'], True)
        self.assertEqual(status['tools'], ['read_file', 'write_file'])

    async def test_a_write_granted_bridge_round_trips_write_file(self):
        """write_file is a bridge tool like the readers: the server offers it
        to the model, forwards the call untouched, and mirrors the frames."""
        self.fake.push_sse(tool_call_stream(
            'write_file', {"path": "notes.txt", "content": "hi"}))
        self.fake.push_sse(text_stream(["Wrote notes.txt."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'w1')
            bridge = await attach_bridge(
                portal, 'w1', chat,
                tools=fakes.BRIDGE_TOOLS + fakes.WRITE_BRIDGE_TOOLS, write=True)
            await chat.send(json.dumps({"t": "chat", "text": "write hi"}))
            calls = await serve_tool_calls(bridge, 1,
                                           reply='wrote 2 bytes to notes.txt')
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual([(c['name'], c['input']) for c in calls],
                         [('write_file', {"path": "notes.txt", "content": "hi"})])
        announced = [f for f in frames if f.get('t') == 'tool']
        self.assertEqual([(a['name'], a['input']) for a in announced],
                         [('write_file', {"path": "notes.txt", "content": "hi"})])
        results = [f for f in frames if f.get('t') == 'tool_result']
        self.assertEqual([(r['name'], r['ok'], r['preview']) for r in results],
                         [('write_file', True, 'wrote 2 bytes to notes.txt')])
        self.assertEqual(final(frames), 'Wrote notes.txt.')
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertIn('write_file', offered)
        self.assertIn('edit_file', offered)
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertNotIn('read-only', system)
        self.assertIn('write_file', system)

class ExecBridgeTest(ChatCase):
    """The console-power tools (sh_run, tmux_*, claude_*, agent_run) are
    pass-through bridge tools like the file ones: the server admits the names,
    forwards calls untouched, and mirrors the frames. All gating --
    ask/allow/deny, the audit log -- lives at the bridge."""

    EXEC_CAPS = ['tmux', 'shell', 'claude', 'agent']

    async def exec_round_trip(self, room, name, args, reply):
        self.fake.push_sse(tool_call_stream(name, args))
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, room)
            bridge = await attach_bridge(portal, room, chat,
                                         tools=fakes.EXEC_BRIDGE_TOOLS,
                                         caps=self.EXEC_CAPS)
            await chat.send(json.dumps({"t": "chat", "text": "do it"}))
            calls = await serve_tool_calls(bridge, 1, reply=reply)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()
        self.assertNotIn('chat_err', kinds(frames))
        return calls, frames

    async def test_an_exec_bridge_round_trips_sh_run(self):
        calls, frames = await self.exec_round_trip(
            'x1', 'sh_run', {"cmd": "git status"}, 'clean\nexit 0')
        self.assertEqual([(c['name'], c['input']) for c in calls],
                         [('sh_run', {"cmd": "git status"})])
        announced = [f for f in frames if f.get('t') == 'tool']
        self.assertEqual([(a['name'], a['input']) for a in announced],
                         [('sh_run', {"cmd": "git status"})])
        results = [f for f in frames if f.get('t') == 'tool_result']
        self.assertEqual([(r['name'], r['ok']) for r in results],
                         [('sh_run', True)])
        self.assertEqual(final(frames), 'Done.')
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        for name in ('sh_run', 'tmux_list', 'tmux_read', 'tmux_run',
                     'tmux_send', 'claude_list', 'claude_ask', 'agent_run'):
            self.assertIn(name, offered)
        # An exec-only bridge must not force the opening step: with no file
        # tools, "required" would compel an arbitrary ask-gated command that
        # blocks a minute waiting for the human to deny it.
        self.assertEqual(self.fake.requests[0]['payload']['tool_choice'],
                         'auto')

    async def test_an_exec_bridge_round_trips_claude_ask(self):
        calls, frames = await self.exec_round_trip(
            'xc', 'claude_ask', {"pane": "0:3.2", "prompt": "what broke?"},
            '\u25cf The lockfile drifted.')
        self.assertEqual([(c['name'], c['input']) for c in calls],
                         [('claude_ask', {"pane": "0:3.2",
                                          "prompt": "what broke?"})])
        results = [f for f in frames if f.get('t') == 'tool_result']
        self.assertEqual([(r['name'], r['ok']) for r in results],
                         [('claude_ask', True)])

    async def test_an_exec_bridge_round_trips_tmux_run(self):
        calls, frames = await self.exec_round_trip(
            'x2', 'tmux_run', {"pane": "0:1.2", "cmd": "npm test"},
            'all green')
        self.assertEqual([(c['name'], c['input']) for c in calls],
                         [('tmux_run', {"pane": "0:1.2", "cmd": "npm test"})])
        results = [f for f in frames if f.get('t') == 'tool_result']
        self.assertEqual([(r['name'], r['ok'], r['preview']) for r in results],
                         [('tmux_run', True, 'all green')])
        self.assertEqual(final(frames), 'Done.')

    async def hello_status(self, root_msg):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'xcaps')
            bridge = await portal.connect('bridge', 'xcaps')
            await bridge.send(json.dumps(root_msg))
            while True:
                status = await recv_json(chat)
                if status.get('t') == 'bridge' and status.get('connected'):
                    break
            await bridge.close()
            await chat.close()
        return status

    async def test_exec_names_are_admitted_and_unknown_names_still_refused(self):
        status = await self.hello_status({
            't': 'hello', 'root': 'project',
            'tools': fakes.EXEC_BRIDGE_TOOLS + [
                {'name': 'rm_rf', 'input_schema': {'type': 'object'}}],
            'caps': self.EXEC_CAPS,
        })
        self.assertEqual(status['tools'],
                         [t['name'] for t in fakes.EXEC_BRIDGE_TOOLS])
        self.assertEqual(status['caps'], self.EXEC_CAPS)

    async def test_garbage_caps_are_dropped_not_relayed(self):
        status = await self.hello_status({
            't': 'hello', 'root': 'project', 'tools': fakes.BRIDGE_TOOLS,
            'caps': {'shell': True},
        })
        self.assertEqual(status['caps'], [])

    async def test_exec_calls_wait_out_the_bridge_approval_window(self):
        """An ask-gated call blocks at the bridge for up to 60s of human
        approval before it runs; the server-side wait must exceed that or an
        approved call times out anyway. The bridge TUI can promote any tool
        to 'ask', so even fs tools get a wait past the approval window.
        Observed by spying on the timeout actually handed to
        asyncio.wait_for."""
        room = server.Room('tmo')
        sent = []

        class FakeWS:
            async def send(self, data):
                sent.append(json.loads(data))
        room.bridge = FakeWS()
        seen = []
        real_wait = asyncio.wait_for

        async def spy(fut, timeout):
            seen.append(timeout)
            if not fut.done():
                fut.set_result({"content": "ok"})
            return await real_wait(fut, 1)

        with mock.patch.object(server.asyncio, 'wait_for', spy):
            r1 = await server.call_bridge_tool(
                room, {"id": "a", "name": "sh_run",
                       "input": {"cmd": "true"}})
            r2 = await server.call_bridge_tool(
                room, {"id": "b", "name": "read_file",
                       "input": {"path": "a"}})
        self.assertEqual(r1, {"content": "ok"})
        self.assertEqual(r2, {"content": "ok"})
        self.assertEqual([m['name'] for m in sent], ['sh_run', 'read_file'])
        self.assertEqual(seen, [server.EXEC_TOOL_TIMEOUT,
                                server.ASK_TOOL_TIMEOUT])
        self.assertGreater(server.EXEC_TOOL_TIMEOUT, 60)
        self.assertGreater(server.ASK_TOOL_TIMEOUT, 60)


class ConfigKeyTest(ChatCase):
    async def test_unapproved_host_is_rejected_before_it_changes_config(self):
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_KEY', 'sk-server-secret'), \
                 mock.patch.object(server, 'AGENT_HOST', 'api.example.com'), \
                 mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                                   frozenset({'api.example.com'})):
                ws = await open_chat(portal, 'k1')
                await ws.send(json.dumps({'t': 'config', 'host': 'evil.tld'}))
                err = await recv_json(ws)
                self.assertEqual(err['t'], 'config_err')
                self.assertIn('evil.tld', err['e'])
                await ws.close()

    async def test_model_config_and_key_are_scoped_to_the_sending_socket(self):
        self.fake.push_sse(text_stream(['custom']))
        self.fake.push_sse(text_stream(['default']))
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_KEY', 'sk-server-secret'), \
                 mock.patch.object(server, 'AGENT_HOST', 'api.example.com'), \
                 mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                                   frozenset({'api.example.com', 'custom.example.com'})):
                custom = await open_chat(portal, 'k2')
                default = await open_chat(portal, 'k2')
                await custom.send(json.dumps({
                    't': 'config', 'api': 'openai',
                    'host': 'custom.example.com', 'model': 'custom-model',
                    'key': 'sk-custom'}))
                self.assertEqual((await recv_json(custom))['t'], 'config_ok')

                await custom.send(json.dumps({'t': 'chat', 'text': 'one'}))
                await collect_until_any(custom, TURN_DONE)
                await collect_until_any(default, TURN_DONE)
                await default.send(json.dumps({'t': 'chat', 'text': 'two'}))
                await collect_until_any(default, TURN_DONE)
                await custom.close()
                await default.close()

        self.assertEqual([r['host'] for r in self.fake.requests],
                         ['custom.example.com', 'api.example.com'])
        self.assertEqual(
            [r['headers'].get('Authorization') for r in self.fake.requests],
            ['Bearer sk-custom', 'Bearer sk-server-secret'])


class HistoryReplayTest(ChatCase):
    async def turn(self, ws, text, reply):
        self.fake.push_sse(text_stream([reply]))
        await ws.send(json.dumps({"t": "chat", "text": text}))
        frames = await collect_until_any(ws, TURN_DONE)
        self.assertNotIn('chat_err', kinds(frames))

    async def test_prior_turns_replay_to_a_joining_client_in_order(self):
        async with PortalServer() as portal:
            first = await open_chat(portal, 'h1')
            await self.turn(first, 'one', 'First answer.')
            await self.turn(first, 'two', 'Second answer.')
            second = await portal.connect('realtime', 'h1')
            frames = [await recv_json(second) for _ in range(3)]
            await second.close()
            await first.close()
        self.assertEqual(kinds(frames), ['bridge', 'config_ok', 'history'])
        self.assertEqual(frames[2]['items'], [
            {"role": "user", "text": "one"},
            {"role": "assistant", "text": "First answer."},
            {"role": "user", "text": "two"},
            {"role": "assistant", "text": "Second answer."}])

    async def test_tool_machinery_and_images_stay_out_of_the_replay(self):
        # Both backends' shapes at once: Anthropic content lists (image,
        # tool_use, tool_result blocks) and an OpenAI role-"tool" message.
        room = server.get_room('h2')
        room.history.extend([
            {"role": "user", "content": [
                {"type": "image", "source": {"type": "base64",
                                             "media_type": "image/png",
                                             "data": "AAAA"}},
                {"type": "text", "text": "what is this?"}]},
            {"role": "assistant", "content": [
                {"type": "text", "text": "Looking now."},
                {"type": "tool_use", "id": "t1", "name": "read_file",
                 "input": {"path": "a"}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1",
                 "content": "secret file body"}]},
            {"role": "tool", "tool_call_id": "t2", "content": "secret too"},
            {"role": "assistant", "content": "A red square."},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h2')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "what is this?"},
            {"role": "assistant", "text": "Looking now."},
            {"role": "assistant", "text": "A red square."}])
        self.assertNotIn('secret', json.dumps(frame))

    async def test_an_empty_room_sends_no_history_frame(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h3')
            quiet = await drain_for(ws, 0.3)
            await ws.close()
        self.assertNotIn('history', kinds(quiet))

    async def test_replay_keeps_only_the_most_recent_twenty_items(self):
        room = server.get_room('h4')
        for i in range(15):
            room.history.append({"role": "user", "content": "q%d" % i})
            room.history.append({"role": "assistant", "content": "a%d" % i})
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h4')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(len(frame['items']), 20)
        self.assertEqual(frame['items'][0], {"role": "user", "text": "q5"})
        self.assertEqual(frame['items'][-1],
                         {"role": "assistant", "text": "a14"})

    async def test_a_reconnecting_client_receives_the_frame(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h5')
            await self.turn(ws, 'hello', 'Hi there.')
            await ws.close()
            again = await portal.connect('realtime', 'h5')
            frames = [await recv_json(again) for _ in range(3)]
            await again.close()
        self.assertEqual(frames[2]['t'], 'history')
        self.assertEqual(frames[2]['items'], [
            {"role": "user", "text": "hello"},
            {"role": "assistant", "text": "Hi there."}])

    async def test_a_packed_file_replays_as_its_label_not_its_contents(self):
        # The client's wire shape for an attached file: typed text, a blank
        # line, then the "[file NAME]" header and the file body.
        room = server.get_room('h6')
        room.history.extend([
            {"role": "user", "content": "deploy this\n\n"
             "[file upload-test.txt]\ndeployment checklist:\n- step one"},
            {"role": "assistant", "content": "On it."},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h6')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "deploy this (1 file: upload-test.txt)"},
            {"role": "assistant", "text": "On it."}])
        self.assertNotIn('checklist', json.dumps(frame))

    async def test_two_packed_files_replay_as_one_label_naming_both(self):
        room = server.get_room('h7')
        room.history.append(
            {"role": "user", "content":
             "[file a.txt]\nalpha body\n\n[file b.md]\nbeta body"})
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h7')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'],
                         [{"role": "user", "text": "(2 files: a.txt, b.md)"}])
        self.assertNotIn('alpha', json.dumps(frame))
        self.assertNotIn('beta', json.dumps(frame))

    async def test_an_inline_file_mention_is_not_taken_for_a_block(self):
        # A block header owns its whole line; a "[file x]" spoken
        # mid-sentence is conversation and replays untouched.
        room = server.get_room('h8')
        room.history.append(
            {"role": "user", "content":
             "please rename [file x] to [file y] in the docs"})
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h8')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'history')
        self.assertEqual(frame['items'], [
            {"role": "user",
             "text": "please rename [file x] to [file y] in the docs"}])


def anthropic_text_stream(text):
    return [
        {"type": "content_block_start", "index": 0,
         "content_block": {"type": "text", "text": ""}},
        {"type": "content_block_delta", "index": 0,
         "delta": {"type": "text_delta", "text": text}},
        {"type": "content_block_stop", "index": 0},
        {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
    ]


class RewindTest(ChatCase):
    async def turn(self, ws, text, reply):
        self.fake.push_sse(text_stream([reply]))
        await ws.send(json.dumps({"t": "chat", "text": text}))
        frames = await collect_until_any(ws, TURN_DONE)
        self.assertNotIn('chat_err', kinds(frames))

    async def test_rewind_truncates_and_resets_every_client(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw1')
            await self.turn(ws, 'one', 'First answer.')
            await self.turn(ws, 'two', 'Second answer.')
            other = await open_chat(portal, 'rw1')
            joined = await recv_json(other)
            self.assertEqual(joined['t'], 'history')
            await ws.send(json.dumps({"t": "rewind", "at": 1}))
            mine = await recv_json(ws)
            theirs = await recv_json(other)
            await other.close()
            await ws.close()
        for frame in (mine, theirs):
            self.assertEqual(frame['t'], 'history')
            self.assertIs(frame['reset'], True)
            self.assertEqual(frame['items'], [
                {"role": "user", "text": "one"},
                {"role": "assistant", "text": "First answer."}])
        self.assertEqual(server.ROOMS['rw1'].history, [
            {"role": "user", "content": "one"},
            {"role": "assistant", "content": "First answer."}])

    async def test_a_follow_up_after_rewinding_to_a_user_message_stays_openai_valid(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw2')
            await self.turn(ws, 'one', 'First answer.')
            await self.turn(ws, 'two', 'Second answer.')
            await ws.send(json.dumps({"t": "rewind", "at": 2}))
            frame = await recv_json(ws)
            self.assertEqual(frame['items'][-1],
                             {"role": "user", "text": "two"})
            await self.turn(ws, 'three', 'Third answer.')
            await ws.close()
        msgs = self.fake.requests[-1]['payload']['messages']
        self.assertEqual([m['role'] for m in msgs],
                         ['system', 'user', 'assistant', 'user'],
                         'the follow-up folds into the trailing user message '
                         'instead of opening a second user turn')
        self.assertEqual(msgs[-1]['content'], 'two\n\nthree')
        self.assertNotIn('Second answer.', json.dumps(msgs))

    async def test_the_anthropic_shape_stays_valid_after_rewind_and_follow_up(self):
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'rw3')
                for q, a in (('one', 'First answer.'),
                             ('two', 'Second answer.')):
                    self.fake.push_sse(anthropic_text_stream(a))
                    await ws.send(json.dumps({"t": "chat", "text": q}))
                    frames = await collect_until_any(
                        ws, TURN_DONE)
                    self.assertNotIn('chat_err', kinds(frames))
                await ws.send(json.dumps({"t": "rewind", "at": 2}))
                frame = await recv_json(ws)
                self.assertIs(frame['reset'], True)
                self.fake.push_sse(anthropic_text_stream('Third answer.'))
                await ws.send(json.dumps({"t": "chat", "text": "three"}))
                frames = await collect_until_any(ws,
                                                 TURN_DONE)
                self.assertNotIn('chat_err', kinds(frames))
                await ws.close()
        msgs = self.fake.requests[-1]['payload']['messages']
        roles = [m['role'] for m in msgs]
        self.assertEqual(roles[0], 'user',
                         'the API rejects an assistant-first history')
        for a, b in zip(roles, roles[1:]):
            self.assertNotEqual(a, b, 'roles alternate after a rewind')
        flat = json.dumps(msgs)
        self.assertIn('three', flat)
        self.assertNotIn('Second answer.', flat)

    async def test_rewind_never_strands_a_tool_use(self):
        # Both backends' dangling shapes: an Anthropic tool_use content block
        # and an OpenAI tool_calls key. Cutting at either assistant message
        # walks back past it rather than keeping a call with no result.
        room = server.get_room('rw4')
        room.history.extend([
            {"role": "user", "content": "q"},
            {"role": "assistant", "content": [
                {"type": "text", "text": "Looking now."},
                {"type": "tool_use", "id": "t1", "name": "read_file",
                 "input": {"path": "a"}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t1",
                 "content": "body"}]},
            {"role": "assistant", "content": "Calling again.",
             "tool_calls": [{"id": "c1", "type": "function",
                             "function": {"name": "grep",
                                          "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "c1", "content": "hits"},
            {"role": "assistant", "content": "A red square."},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw4')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "rewind", "at": 2}))
            frame = await recv_json(ws)
            await ws.close()
        self.assertIs(frame['reset'], True)
        kept = server.ROOMS['rw4'].history
        self.assertEqual(len(kept), 3, kept)
        self.assertNotIn('tool_calls', kept[-1])
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "q"},
            {"role": "assistant", "text": "Looking now."}])

    async def test_rewind_out_of_range_is_refused(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw5')
            await self.turn(ws, 'one', 'First answer.')
            for at in (2, -1, None, 'x', True):
                await ws.send(json.dumps({"t": "rewind", "at": at}))
                err = await recv_json(ws)
                self.assertEqual(err['t'], 'chat_err', at)
                self.assertIn('nothing to rewind', err['e'])
            await ws.close()
        self.assertEqual(len(server.ROOMS['rw5'].history), 2,
                         'a refused rewind changes nothing')

    async def test_rewind_during_a_running_turn_is_refused(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw6')
            await self.turn(ws, 'one', 'First answer.')
            room = server.ROOMS['rw6']
            await room.turn_lock.acquire()
            try:
                await ws.send(json.dumps({"t": "rewind", "at": 0}))
                err = await recv_json(ws)
            finally:
                room.turn_lock.release()
            await ws.close()
        self.assertEqual(err['t'], 'chat_err')
        self.assertIn('still running', err['e'])
        self.assertEqual(len(server.ROOMS['rw6'].history), 2,
                         'the rewind is refused, not queued')


class ModelsRequestTest(ChatCase):
    async def test_a_draft_naming_the_default_host_reuses_the_server_key(self):
        self.fake.push_json({'data': [{'id': 'm-1'}, {'id': 'm-2'}]})
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_KEY', 'sk-server-secret'), \
                 mock.patch.object(server, 'AGENT_HOST', 'api.example.com'), \
                 mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                                   frozenset({'api.example.com'})):
                ws = await open_chat(portal, 'md1')
                await ws.send(json.dumps({'t': 'models', 'host': 'api.example.com'}))
                got = await recv_json(ws)
                await ws.close()
        self.assertEqual(got['t'], 'models')
        self.assertEqual(got['models'], ['m-1', 'm-2'])
        self.assertEqual(got['host'], 'api.example.com')
        self.assertEqual(self.fake.requests[0]['path'], '/v1/models')
        self.assertEqual(self.fake.requests[0]['headers'].get('Authorization'),
                         'Bearer sk-server-secret')

    async def test_a_draft_api_outside_backends_falls_back_to_the_server_api(self):
        self.fake.push_json({'data': [{'id': 'claude-x'}]})
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_API', 'anthropic'), \
                 mock.patch.object(server, 'AGENT_KEY', 'sk-server-secret'), \
                 mock.patch.object(server, 'AGENT_HOST', 'api.example.com'), \
                 mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                                   frozenset({'api.example.com'})):
                ws = await open_chat(portal, 'md2')
                await ws.send(json.dumps({'t': 'models', 'api': 'grpc'}))
                got = await recv_json(ws)
                await ws.close()
        self.assertEqual(got['models'], ['claude-x'])
        headers = self.fake.requests[0]['headers']
        self.assertEqual(headers.get('x-api-key'), 'sk-server-secret')
        self.assertNotIn('Authorization', headers)

    async def test_a_newer_models_request_supersedes_the_in_flight_one(self):
        gate = threading.Event()
        started = []

        def slow_list(asked):
            started.append(asked['host'])
            gate.wait(5)
            return ['m-' + asked['host']]

        async with PortalServer() as portal:
            with mock.patch.object(server, 'list_models', slow_list), \
                 mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                                   frozenset({'llm.test', 'llm2.test'})):
                ws = await open_chat(portal, 'md3')
                await ws.send(json.dumps({'t': 'models', 'host': 'llm.test'}))
                for _ in range(300):
                    if started:
                        break
                    await asyncio.sleep(0.01)
                self.assertEqual(started, ['llm.test'])
                await ws.send(json.dumps({'t': 'models', 'host': 'llm2.test'}))
                for _ in range(300):
                    if len(started) == 2:
                        break
                    await asyncio.sleep(0.01)
                self.assertEqual(started, ['llm.test', 'llm2.test'])
                gate.set()
                frames = await drain_for(ws, 0.7)
                await ws.close()
        models = [f for f in frames if f.get('t') == 'models']
        self.assertEqual([m['models'] for m in models], [['m-llm2.test']],
                         'only the newest listing may answer; the superseded '
                         'one must be dropped, not queued behind it')


if __name__ == '__main__':
    unittest.main()


def thoughts(frames):
    return ''.join(f['text'] for f in frames if f.get('t') == 'think_delta')


class ThinkingTurnTest(ChatCase):
    """The reasoning lane end to end: its own frame type, in generation order
    with the answer, out of the speak queue, and out of history."""

    async def test_reasoning_arrives_as_think_delta_before_the_answer(self):
        self.fake.push_sse([
            openai_chunk({"role": "assistant", "content": ""}),
            openai_chunk({"reasoning_content": "They want "}),
            openai_chunk({"reasoning_content": "the count."}),
            openai_chunk({"content": "Four."}),
            openai_chunk({}, finish_reason="stop"),
        ])
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'th1')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(thoughts(frames), 'They want the count.')
        self.assertEqual(final(frames), 'Four.')
        seen = kinds(frames)
        self.assertLess(seen.index('think_delta'), seen.index('chat_delta'))
        self.assertEqual(seen[-1], 'chat_final')

    async def test_thinking_is_not_spoken_and_not_kept_in_history(self):
        self.fake.push_sse([
            openai_chunk({"reasoning_content": "internal monologue"}),
            openai_chunk({"content": "Hello."}),
            openai_chunk({}, finish_reason="stop"),
        ])
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'th2')
            room = server.ROOMS['th2']
            history = list(room.history)
        self.assertEqual(thoughts(frames), 'internal monologue')
        self.assertNotIn('internal monologue', json.dumps(history))
        self.assertEqual(deltas(frames), 'Hello.')

    async def test_a_think_delta_carries_a_block_id(self):
        """Two thoughts in one turn must be separable by the reader; the id is
        the only thing that tells them apart."""
        self.fake.push_sse([openai_chunk({"reasoning_content": "hm"}),
                            openai_chunk({"content": "ok"}),
                            openai_chunk({}, finish_reason="stop")])
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'th3')
        thought = [f for f in frames if f.get('t') == 'think_delta']
        self.assertTrue(thought)
        self.assertTrue(all(isinstance(f.get('id'), str) for f in thought))


class ThinkConfigTest(ChatCase):
    """The client toggles the intent; the server owns the spelling."""

    def test_on_and_off_override_the_server_default(self):
        with mock.patch.object(server, 'AGENT_THINK', False), \
             mock.patch.multiple(server, AGENT_ALLOWED_HOSTS={'llm.test'},
                                 AGENT_HOST='llm.test'):
            on, err = server.resolve_agent_config({"think": "on"})
            self.assertIsNone(err)
            self.assertIs(on['think'], True)
            off, _ = server.resolve_agent_config({"think": "off"})
            self.assertIs(off['think'], False)

    def test_an_absent_or_unknown_value_falls_back_to_the_server_default(self):
        with mock.patch.object(server, 'AGENT_THINK', True), \
             mock.patch.multiple(server, AGENT_ALLOWED_HOSTS={'llm.test'},
                                 AGENT_HOST='llm.test'):
            for msg in ({}, {"think": ""}, {"think": "maybe"}):
                cfg, err = server.resolve_agent_config(msg)
                self.assertIsNone(err)
                self.assertIs(cfg['think'], True, msg)

    def test_config_status_reports_it_so_the_settings_sheet_can_show_it(self):
        status = server.config_status({"api": "openai", "host": "llm.test",
                                       "model": "m", "key": "", "think": True})
        self.assertIs(status['think'], True)


WARMING_503 = json.dumps({
    "error": {"message": "speaches-plus is loading models; this route is not "
                         "ready yet. Poll /health/ready for the per-subsystem "
                         "report.",
              "type": "service_unavailable",
              "code": "model_load_in_progress"},
    "status": "starting",
})
VHOST_WARMING_503 = json.dumps({
    "error": {"message": "the model server is starting or restarting; retry "
                         "shortly",
              "type": "service_unavailable", "code": "upstream_warming"},
    "status": "starting",
})


class WarmingTest(ChatCase):
    """A model server that is up but still loading is not a failed call. It
    answers 503 with its own words -- model_load_in_progress from
    speaches-plus, upstream_warming from the vhost in front of it -- and the
    reader needs to be told that, because the alternative is a turn that sits
    there saying nothing while a 27B checkpoint comes off disk."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.warm = mock.patch.multiple(server, AGENT_WARMUP_POLL=0.01,
                                        AGENT_WARMUP_WAIT=5.0)
        self.warm.start()
        self.addCleanup(self.warm.stop)

    async def test_a_warming_upstream_is_waited_out_and_announced(self):
        self.fake.push_raw(WARMING_503, status=503)
        self.fake.push_raw(WARMING_503, status=503)
        self.fake.push_sse(text_stream(["Ready now."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'w1')
        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'Ready now.')
        warms = [f for f in frames if f.get('t') == 'chat_warming']
        self.assertEqual(len(warms), 2)
        self.assertIn('starting up', warms[0]['e'])
        self.assertGreaterEqual(warms[0]['waiting'], 0)
        self.assertEqual(len(self.fake.requests), 3)

    async def test_the_vhost_spelling_is_recognised_too(self):
        self.fake.push_raw(VHOST_WARMING_503, status=503)
        self.fake.push_sse(text_stream(["Up."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'w2')
        self.assertEqual(final(frames), 'Up.')
        self.assertEqual(kinds(frames).count('chat_warming'), 1)

    async def test_warming_does_not_spend_the_mid_reply_retries(self):
        """The budgets are separate on purpose: three retries meant for a
        reply that died mid-sentence are gone in seconds, and a boot takes
        minutes. Waiting through a load must still leave a dropped reply its
        own attempts."""
        for _ in range(4):
            self.fake.push_raw(WARMING_503, status=503)
        self.fake.push_raw(json.dumps({"error": {"message": "nope"}}),
                           status=500)
        self.fake.push_sse(text_stream(["Answered."]))
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'w3')
        self.assertEqual(final(frames), 'Answered.')
        self.assertEqual(kinds(frames).count('chat_warming'), 4)
        self.assertEqual(kinds(frames).count('chat_retry'), 1)
        self.assertEqual(len(self.fake.requests), 6)

    async def test_a_load_that_never_finishes_ends_as_a_readable_error(self):
        with mock.patch.object(server, 'AGENT_WARMUP_WAIT', 0.05):
            for _ in range(40):
                self.fake.push_raw(WARMING_503, status=503)
            async with PortalServer() as portal:
                frames = await self.ask(portal, 'w4')
        self.assertEqual(kinds(frames)[-1], 'chat_err')
        self.assertIn('starting up', frames[-1]['e'])

    async def test_a_plain_503_is_still_an_ordinary_retry(self):
        """Only the upstream's warming vocabulary takes the waiting path; a
        bare 503 is the overload it always was."""
        for _ in range(3):
            self.fake.push_raw(json.dumps({"error": {"message": "busy"}}),
                               status=503)
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'w5')
        self.assertEqual(kinds(frames)[-1], 'chat_err')
        self.assertNotIn('chat_warming', kinds(frames))
        self.assertEqual(kinds(frames).count('chat_retry'), 2)

    def test_explain_leads_with_waiting_not_with_backing_off(self):
        line = server.explain(f"llm.test/v1/chat/completions 503: {WARMING_503}")
        self.assertIn('starting up', line)
        self.assertNotIn('overloaded', line)
        self.assertTrue(server.warming(WARMING_503))
        self.assertFalse(server.warming('503 service unavailable'))
