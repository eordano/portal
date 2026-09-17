"""The agent loop over a real ?intent=realtime socket, with a faked LLM."""

import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
from unittest import mock

import fakes
from fakes import (TURN_DONE, PortalServer, anthropic_text_stream, attach_bridge,
                   collect_until_any, deltas, drain_for, final, kinds, open_chat,
                   openai_chunk, recv_json, serve_tool_calls, text_stream,
                   tool_call_stream)

import server

from test_streaming import INTERLEAVED_OPENAI_CHUNKS


class ChatCase(fakes.AgentCase):
    ENV = dict(SPEACHES_WS='')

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
                         ['chat_start', 'chat_delta', 'chat_delta', 'chat_call', 'chat_final'])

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
        self.assertEqual(kinds(frames), ['chat_start', 'chat_call', 'chat_final'])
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

    async def test_a_say_call_leaked_as_text_is_unwrapped_not_shown_as_markup(self):
        """The budget-spent call runs tool-free, and a model in the say habit
        writes the call out as text there: the reply is the text inside the
        wrapper, never the <tool_call> markup (observed live -- the whole
        final bubble arrived as <tool_call><function=say>... and would have
        been spoken as markup too)."""
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream([
            "<tool_call>\n<function=say>\n<parameter=text>\n"
            "Here's where I landed.\n</parameter>\n</function>\n</tool_call>"]))
        async with PortalServer() as portal:
            with mock.patch.object(server, 'AGENT_TOOL_STEPS', 1):
                chat = await open_chat(portal, 'leak')
                bridge = await attach_bridge(portal, 'leak', chat)
                await chat.send(json.dumps({"t": "chat", "text": "explore it"}))
                await serve_tool_calls(bridge, 2)
                frames = await collect_until_any(chat, TURN_DONE)
                await bridge.close()
                await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), "Here's where I landed.")

    def test_unwrap_say_takes_whole_wrappers_only(self):
        wrapped = ("<tool_call><function=say><parameter=text>Hi there."
                   "</parameter></function></tool_call>")
        self.assertEqual(server.unwrap_say(wrapped), 'Hi there.')
        # A stream cut mid-wrapper loses the closing tags first.
        self.assertEqual(server.unwrap_say(
            "<tool_call>\n<function=say>\n<parameter=text>\nHalf a reply"),
            'Half a reply')
        # A reply that merely mentions the syntax is not a wrapper.
        for text in ('the syntax is <tool_call><function=say>...',
                     '<tool_call><function=say><parameter=text>x'
                     '</parameter></function></tool_call> trailing words',
                     'plain reply', ''):
            self.assertEqual(server.unwrap_say(text), text)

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
                     'tmux_wait', 'tmux_send', 'claude_list', 'claude_ask',
                     'agent_run'):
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


class RoomPromptTest(ChatCase):
    async def test_prompt_and_switched_on_skills_ride_every_turn_in_the_room(self):
        # The prompt frame is room state like the voice tune: a second socket
        # in the same room, and so a voice turn, runs under it; the ack goes
        # to every client and carries sizes and names, never the text.
        self.fake.push_sse(text_stream(['ok']))
        async with PortalServer() as portal:
            setter = await open_chat(portal, 'p1')
            other = await open_chat(portal, 'p1')
            await setter.send(json.dumps({
                "t": "prompt", "text": "Answer in Spanish.",
                "skills": [{"name": "haiku", "text": "Reply as a haiku."},
                           {"name": "", "text": "nameless is dropped"},
                           "junk", {"name": "empty", "text": ""}]}))
            ack = await recv_json(setter)
            theirs = await recv_json(other)
            await other.send(json.dumps({"t": "chat", "text": "hi"}))
            await collect_until_any(other, TURN_DONE)
            await setter.close()
            await other.close()
        self.assertEqual(ack, {"t": "prompt_ok", "chars": 18, "skills": ["haiku"],
                               "compact": server.COMPACT_TOKENS, "code": False})
        self.assertEqual(theirs, ack)
        payload = self.fake.requests[0]['payload']
        system = payload.get('system') or payload['messages'][0]['content']
        self.assertIn("Instructions from the user of this room:\nAnswer in Spanish.", system)
        self.assertIn("### Skill: haiku\nReply as a haiku.", system)
        self.assertNotIn("nameless", system)

    async def test_an_empty_prompt_frame_clears_the_room_and_sizes_are_bounded(self):
        async with PortalServer() as portal:
            with mock.patch.object(server, 'PROMPT_MAX_CHARS', 10), \
                 mock.patch.object(server, 'SKILLS_MAX', 1):
                ws = await open_chat(portal, 'p2')
                await ws.send(json.dumps({
                    "t": "prompt", "text": "x" * 50,
                    "skills": [{"name": "a", "text": "y" * 50},
                               {"name": "b", "text": "z"}]}))
                ack = await recv_json(ws)
                room = server.ROOMS['p2']
                self.assertEqual((len(room.prompt), room.skills),
                                 (10, [{"name": "a", "text": "y" * 10}]))
                await ws.send(json.dumps({"t": "prompt", "text": "", "skills": None}))
                cleared = await recv_json(ws)
                await ws.close()
        self.assertEqual(ack, {"t": "prompt_ok", "chars": 10, "skills": ["a"],
                               "compact": server.COMPACT_TOKENS, "code": False})
        self.assertEqual(cleared, {"t": "prompt_ok", "chars": 0, "skills": [],
                                   "compact": server.COMPACT_TOKENS, "code": False})
        self.assertEqual((room.prompt, room.skills), ('', []))

    async def test_a_json_infinity_budget_means_the_default_not_a_dead_socket(self):
        # Python's json parser reads 1e999 as infinity, and int(inf) raises
        # OverflowError: unguarded, that killed the handler after the prompt
        # had already applied. It is a bad number like any other.
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'p3')
            await ws.send('{"t": "prompt", "text": "hi", "compact_tokens": 1e999}')
            ack = await recv_json(ws)
            await ws.close()
        self.assertEqual(ack, {"t": "prompt_ok", "chars": 2, "skills": [],
                               "compact": server.COMPACT_TOKENS, "code": False})


def completion(text):
    """A non-streaming chat completion, which is how the summary call is
    made: one plain POST, no SSE."""
    return {"choices": [{"message": {"role": "assistant", "content": text},
                         "finish_reason": "stop"}]}


class AutoCompactTest(ChatCase):
    def seed(self, name, turns):
        # Short questions, long answers: what folds is the replies, and the
        # budgets below sit above the prompt's own overhead (~350 tokens
        # estimated) so a compaction can actually bring the room under it.
        room = server.get_room(name)
        for i in range(turns):
            room.history.append({"role": "user", "content": f"question {i}"})
            room.history.append({"role": "assistant", "content": f"answer {i} " * 60})
        return room

    async def test_a_long_history_is_summarised_before_the_turn_runs(self):
        # The room's budget is crossed, so the first upstream call is the
        # summary under the room's compression prompt over a text transcript
        # of the old messages, and the turn itself then runs on the compacted
        # history. Every client gets the redraw and the size line first.
        room = self.seed('ac1', 8)
        self.fake.push_json(completion('They talked about eight things.'))
        self.fake.push_sse(text_stream(['Nine.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ac1')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "prompt", "text": "",
                                      "compact_prompt": "Squash it.",
                                      "compact_tokens": 800}))
            self.assertEqual((await recv_json(ws))['compact'], 800)
            await ws.send(json.dumps({"t": "chat", "text": "question 8"}))
            frames = await collect_until_any(ws, TURN_DONE)
            await ws.close()
        self.assertEqual(kinds(frames)[:3], ['history', 'compacted', 'chat_start'])
        self.assertIs(frames[0]['reset'], True)
        self.assertIs(frames[0]['compact'], True,
                      'the redraw says it is a compaction, so clients do not '
                      'cut a reply still being spoken')
        self.assertEqual(frames[1]['dropped'], 10)
        self.assertLess(frames[1]['after'], frames[1]['before'])
        self.assertEqual(final(frames), 'Nine.')
        summary_call = self.fake.requests[0]['payload']['messages']
        self.assertEqual(summary_call[0]['content'], 'Squash it.')
        self.assertIn('user: question 0\nassistant: answer 0', summary_call[1]['content'])
        self.assertIn('assistant: answer 7', summary_call[1]['content'],
                      'the whole head is summarised, kept user words included')
        self.assertEqual(room.history[0]['content'],
                         '[conversation summary] They talked about eight things.'
                         + ''.join(f'\n\nquestion {i}' for i in range(2, 9)))
        self.assertEqual([m['role'] for m in room.history], ['user', 'assistant'],
                         "the user's last six messages and this turn's are one entry; "
                         "every reply folded")
        turn_call = self.fake.requests[1]['payload']['messages']
        self.assertEqual(len(turn_call), 2)
        self.assertEqual(turn_call[1]['content'], room.history[0]['content'])

    async def test_under_budget_nothing_happens_and_a_failed_summary_costs_only_the_compaction(self):
        room = self.seed('ac2', 8)
        self.fake.push_sse(text_stream(['Fine.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ac2')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "chat", "text": "more"}))
            frames = await collect_until_any(ws, TURN_DONE)
            self.assertEqual(kinds(frames)[0], 'chat_start')
            self.assertEqual(len(room.history), 18)
            # Over budget but the summary call answers empty: the turn still
            # runs, on the long history.
            room.compact_tokens = 800
            self.fake.push_json(completion(''))
            self.fake.push_sse(text_stream(['Still fine.']))
            await ws.send(json.dumps({"t": "chat", "text": "again"}))
            frames = await collect_until_any(ws, TURN_DONE)
            await ws.close()
        self.assertEqual(kinds(frames)[0], 'chat_start')
        self.assertEqual(final(frames), 'Still fine.')
        self.assertEqual(len(room.history), 20)

    async def test_compress_now_keeps_the_tail_and_a_short_room_says_so(self):
        room = self.seed('ac3', 6)
        self.fake.push_json(completion('Six exchanges, all answered.'))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ac3')
            other = await open_chat(portal, 'ac3')
            await recv_json(ws)
            await recv_json(other)
            await ws.send(json.dumps({"t": "compact"}))
            redraw, done = await recv_json(ws), await recv_json(ws)
            theirs = [await recv_json(other), await recv_json(other)]
            await ws.send(json.dumps({"t": "compact"}))
            again = await recv_json(ws)
            await ws.close()
            await other.close()
        self.assertEqual(redraw['t'], 'history')
        self.assertEqual((done['t'], done['why'], done['dropped']), ('compacted', 'user', 6))
        self.assertEqual(done['summary'], 'Six exchanges, all answered.')
        self.assertEqual(done['prompt'], server.COMPACT_PROMPT)
        self.assertIn('user: question 0\nassistant: answer 0', done['transcript'])
        self.assertIn('assistant: answer 5', done['transcript'])
        self.assertEqual([f['t'] for f in theirs], ['history', 'compacted'])
        self.assertEqual(len(room.history), 1)
        self.assertEqual(room.history[0]['content'],
                         '[conversation summary] Six exchanges, all answered.'
                         + ''.join(f'\n\nquestion {i}' for i in range(6)))
        self.assertEqual(room.history[0]['summary'], 'Six exchanges, all answered.')
        self.assertNotIn('summary', server.wire_history(room.history)[0])
        self.assertEqual((again['t'], again['dropped']), ('compacted', 0))
        self.assertEqual(len(self.fake.requests), 1)

    async def test_a_corrected_summary_replaces_the_folded_one_for_everyone(self):
        room = self.seed('ac4', 6)
        self.fake.push_json(completion('Six exchanges.'))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ac4')
            other = await open_chat(portal, 'ac4')
            await recv_json(ws)
            await recv_json(other)
            await ws.send(json.dumps({"t": "compact"}))
            for _ in range(2):
                await recv_json(ws)
                await recv_json(other)
            await ws.send(json.dumps({"t": "compact_edit", "summary": "Six exchanges, two unresolved."}))
            mine, theirs = await recv_json(ws), await recv_json(other)
            await ws.send(json.dumps({"t": "compact_edit", "summary": ""}))
            refused = await recv_json(ws)
            await ws.close()
            await other.close()
        self.assertEqual((mine['t'], mine['reset']), ('history', True))
        self.assertTrue(theirs['items'][0]['text'].startswith(
            '[conversation summary] Six exchanges, two unresolved.\n\nquestion 0'))
        self.assertTrue(room.history[0]['content'].startswith(
            '[conversation summary] Six exchanges, two unresolved.\n\nquestion 0'))
        self.assertNotIn('all answered', room.history[0]['content'])
        self.assertEqual(refused['t'], 'chat_err')

    async def test_a_second_compaction_resummarises_the_first_and_a_stuck_room_is_skipped(self):
        room = self.seed('ac6', 8)
        self.fake.push_json(completion('First summary.'))
        self.fake.push_sse(text_stream(['Nine. ' * 600]))
        self.fake.push_json(completion('Second summary.'))
        self.fake.push_sse(text_stream(['Ten.']))
        self.fake.push_sse(text_stream(['Eleven.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ac6')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "prompt", "text": "", "compact_tokens": 700}))
            await recv_json(ws)
            await ws.send(json.dumps({"t": "chat", "text": "question 8"}))
            await collect_until_any(ws, TURN_DONE)
            await ws.send(json.dumps({"t": "chat", "text": "question 9"}))
            second = await collect_until_any(ws, TURN_DONE)
            # Now the prompt and tools alone outgrow the budget: no more
            # summary calls, the turn just runs.
            room.compact_tokens = 1
            await ws.send(json.dumps({"t": "chat", "text": "question 10"}))
            third = await collect_until_any(ws, TURN_DONE)
            await ws.close()
        self.assertEqual(kinds(second)[:2], ['history', 'compacted'])
        head = room.history[0]['content']
        self.assertTrue(head.startswith('[conversation summary] Second summary.'))
        self.assertNotIn('First summary.', head, 'the old summary is not nested, it is re-summarised')
        self.assertEqual(kinds(third)[0], 'chat_start')
        self.assertIs(room.compact_stuck, True)
        self.assertEqual(len(self.fake.requests), 5)

    def test_a_fresh_room_has_no_summary_to_edit(self):
        room = server.get_room('ac5')
        room.history.append({"role": "user", "content": "[conversation summary] fake"})
        self.assertFalse(server.replace_summary(room, "x"),
                         'only a compaction-stamped entry is editable')

    def test_the_transcript_keeps_pasted_file_bodies(self):
        # The replay collapses a pasted file to its "(1 file: ...)" label,
        # but the summary is written over this transcript and the fold's
        # download serves it: the contents must be there, not the label.
        history = [
            {"role": "user",
             "content": "deploy this\n\n[file config.yaml]\nport: 8080\nname: portal"},
            {"role": "assistant", "content": "Deployed."},
        ]
        text = server.transcript(history)
        self.assertIn("port: 8080", text)
        self.assertIn("name: portal", text)
        self.assertNotIn("(1 file", text)
        self.assertEqual(server.visible_history(history)[0]['text'],
                         "deploy this (1 file: config.yaml)",
                         'the replay still shows the label, never the body')


class TokenCountTest(unittest.TestCase):
    def test_counts_come_from_the_cli_one_process_for_every_text(self):
        # A stand-in for tokencount that counts words, in the CLI's own
        # output shape: one "count path" line per file.
        with tempfile.TemporaryDirectory() as d:
            fake = os.path.join(d, 'tokencount')
            with open(fake, 'w') as f:
                f.write('#!/bin/sh\nshift 2\nfor f in "$@"; do printf "%8d %s\\n" $(wc -w < "$f") "$f"; done\n')
            os.chmod(fake, 0o755)
            with mock.patch.object(server, 'TOKENCOUNT', fake), \
                 mock.patch.object(server, 'AGENT_API', 'anthropic'):
                counts, model = server.count_tokens(['one two three', '', 'cuatro cinco'])
        self.assertEqual((counts, model), ([3, 0, 2], 'claude'))

    def test_no_cli_or_a_broken_one_falls_back_to_the_estimate(self):
        with mock.patch.object(server, 'TOKENCOUNT', ''):
            self.assertEqual(server.count_tokens(['12345678', 'abc']), ([2, 0], None))
        with mock.patch.object(server, 'TOKENCOUNT', '/nonexistent/tokencount'):
            self.assertEqual(server.count_tokens(['12345678']), ([2], None))

    def test_a_nul_byte_neither_costs_the_count_nor_the_batch(self):
        # The CLI skips a file with a NUL in it as binary; unstripped, one
        # tool result that read a binary made the whole batch KeyError into
        # the estimate. NULs are stripped before writing, and a path the CLI
        # still skips falls back to its own estimate, not the batch's.
        with tempfile.TemporaryDirectory() as d:
            fake = os.path.join(d, 'tokencount')
            with open(fake, 'w') as f:
                f.write('#!/bin/sh\nshift 2\nfor f in "$@"; do printf "%8d %s\\n" $(wc -w < "$f") "$f"; done\n')
            os.chmod(fake, 0o755)
            skipper = os.path.join(d, 'skipper')
            with open(skipper, 'w') as f:
                f.write('#!/bin/sh\nshift 3\nfor f in "$@"; do printf "%8d %s\\n" $(wc -w < "$f") "$f"; done\n')
            os.chmod(skipper, 0o755)
            with mock.patch.object(server, 'TOKENCOUNT', fake), \
                 mock.patch.object(server, 'AGENT_API', 'anthropic'):
                self.assertEqual(server.count_tokens(['one\0two three']),
                                 ([2], 'claude'))
            with mock.patch.object(server, 'TOKENCOUNT', skipper), \
                 mock.patch.object(server, 'AGENT_API', 'anthropic'):
                counts, model = server.count_tokens(['12345678', 'one two'])
        self.assertEqual((counts, model), ([2, 2], 'claude'),
                         'the skipped first text is its own estimate, the '
                         'answered second keeps its CLI count')


PNG_1PX = ('data:image/png;base64,iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJ'
           'AAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==')


class ContextRingTest(ChatCase):
    def test_retained_reasoning_counts_toward_the_context_budget(self):
        room = server.get_room('cx-reasoning')
        room.history = [{'role': 'assistant', 'content': 'Done.',
                         'reasoning_content': 'Already searched this directory.'},
                        {'role': 'user', 'content': 'Continue.'}]
        with mock.patch.object(server, 'TOKENCOUNT', ''):
            chars, tokens, _, _ = server.context_breakdown(room)
        self.assertEqual(chars['thinking'], len('Already searched this directory.'))
        self.assertGreater(tokens['thinking'], 0)
        self.assertEqual(chars['replies'], len('Done.'))

    async def test_every_turn_ends_with_the_context_split_and_a_join_gets_one(self):
        self.fake.push_sse(text_stream(['Twelve words.']))
        # The dev shell carries tokencount; the estimate is what this test
        # pins, so the CLI is switched off for it.
        with mock.patch.object(server, 'TOKENCOUNT', ''):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'cx1')
                await ws.send(json.dumps({"t": "chat", "text": "count these words"}))
                frames = await collect_until_any(ws, TURN_DONE)
                other = await open_chat(portal, 'cx1')
                joined = await recv_json(other)
                await ws.close()
                await other.close()
        # The split rides the frame that ends the turn, so the ring settles
        # on the same frame the answer does.
        ctx = frames[-1]['context']
        self.assertEqual(frames[-1]['t'], 'chat_final')
        self.assertGreater(ctx['chars']['system'], 0)
        self.assertEqual(ctx['chars']['user'], len('count these words'))
        self.assertEqual(ctx['chars']['replies'], len('Twelve words.'))
        self.assertEqual(ctx['budget'], server.COMPACT_TOKENS)
        self.assertIsNone(ctx['tokenizer'], 'counts are estimates with the CLI off')
        self.assertEqual(ctx['tokens']['user'], len('count these words') // 4)
        self.assertEqual(ctx['turn'], {"steps": 1, "thinking": 0, "tool_calls": 0,
                                       "tool_results": 0, "reply": len('Twelve words.')})
        self.assertIsNone(ctx['usage'], 'the fake stream reports no usage')
        self.assertEqual(ctx['total'], sum(ctx['tokens'].values()))
        self.assertEqual(ctx['chars_total'], sum(ctx['chars'].values()))
        # A join learns the fill from its replay, not from an extra frame.
        self.assertEqual(joined['t'], 'history')
        self.assertEqual(joined['context']['chars'], ctx['chars'])
        self.assertEqual(joined['context']['messages'], 2)

    async def test_each_tool_round_refreshes_the_split_before_the_turn_ends(self):
        """A turn of several tool rounds fills the ring with results long
        before its reply lands, so every round ends on a context frame."""
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        with mock.patch.object(server, 'TOKENCOUNT', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'cx2')
                bridge = await attach_bridge(portal, 'cx2', chat)
                await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
                await serve_tool_calls(bridge, 2)
                frames = await collect_until_any(chat, TURN_DONE)
                await bridge.close()
                await chat.close()
        self.assertNotIn('chat_err', kinds(frames))
        mid = [f for f in frames if f.get('t') == 'context']
        self.assertEqual(len(mid), 1, 'one refresh per tool round')
        ctx = mid[0]['context']
        # Both results are in history by the time the frame goes out, and
        # the frame follows the tool_result frames it accounts for.
        self.assertEqual(ctx['chars']['tool_results'],
                         len('\n'.join(['file contents'] * 2)))
        self.assertEqual(ctx['messages'], 4)
        self.assertEqual(ctx['turn']['tool_calls'], 2)
        self.assertEqual(ctx['turn']['tool_results'], 2 * len('file contents'))
        self.assertGreater(frames.index(mid[0]),
                           max(i for i, f in enumerate(frames)
                               if f.get('t') == 'tool_result'))
        self.assertEqual(frames[-1]['t'], 'chat_final')
        self.assertEqual(frames[-1]['context']['messages'], 5)

    def test_usage_reads_either_backends_shape(self):
        self.assertEqual(server.usage_of({"input_tokens": 12, "output_tokens": 3}),
                         {"in": 12, "out": 3, "cached": 0})
        self.assertEqual(server.usage_of({"prompt_tokens": 7, "completion_tokens": 1,
                                          "total_tokens": 8}),
                         {"in": 7, "out": 1, "cached": 0})
        self.assertEqual(server.usage_of({"input_tokens": 12, "output_tokens": 3,
                                          "cache_read_input_tokens": 9}),
                         {"in": 12, "out": 3, "cached": 9})
        self.assertEqual(server.usage_of({"prompt_tokens": 7, "completion_tokens": 1,
                                          "prompt_tokens_details": {"cached_tokens": 5}}),
                         {"in": 7, "out": 1, "cached": 5})
        self.assertIsNone(server.usage_of(None))
        self.assertIsNone(server.usage_of({"prompt_tokens": "many"}))


class PicturePreviewTest(ChatCase):
    async def test_pictures_reach_other_clients_and_the_replay_while_in_context(self):
        # answer:false records the message and tells the other client, which
        # gets the pictures to draw. A join replays them for every pictured
        # message the model still sees, and an image-only message keeps a
        # bubble to hang them on.
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'pv1')
            other = await open_chat(portal, 'pv1')
            await ws.send(json.dumps({"t": "chat", "text": "what is this?",
                                      "images": [PNG_1PX], "answer": False}))
            theirs = await recv_json(other)
            await ws.send(json.dumps({"t": "chat", "text": "",
                                      "images": [PNG_1PX, PNG_1PX], "answer": False}))
            await recv_json(other)
            third = await open_chat(portal, 'pv1')
            replay = await recv_json(third)
            await ws.close()
            await other.close()
            await third.close()
        self.assertEqual(theirs['t'], 'chat_user')
        self.assertEqual(theirs['images'], [PNG_1PX])
        self.assertEqual(replay['t'], 'history')
        # An unanswered second message folds into the first (one user
        # entry, roles must alternate), so its pictures join that bubble.
        self.assertEqual(replay['items'], [
            {"role": "user", "text": "what is this?", "images": [PNG_1PX] * 3}])

    def test_pictures_the_model_no_longer_sees_replay_as_a_count(self):
        block = {"type": "image", "source": {"type": "base64",
                                             "media_type": "image/png",
                                             "data": "AAAA"}}
        history = []
        for i in range(server.RECENT_IMAGES_MAX + 1):
            history.append({"role": "user", "content": [block, {"type": "text", "text": f"pic {i}"}]})
            history.append({"role": "assistant", "content": "seen"})
        history.append({"role": "user", "content": [block, block]})
        items = server.visible_history(history)
        self.assertEqual(items[0], {"role": "user", "text": "pic 0", "pictures": 1})
        self.assertEqual(items[2], {"role": "user", "text": "pic 1", "pictures": 1})
        self.assertEqual(items[4]['images'], ["data:image/png;base64,AAAA"])
        self.assertEqual(items[-1], {"role": "user", "text": "(2 captures)",
                                     "images": ["data:image/png;base64,AAAA"] * 2},
                         'an image-only message keeps a bubble to hang them on')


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

    async def test_tool_results_stay_out_of_the_replay(self):
        # Both backends' shapes at once: Anthropic content lists (image,
        # tool_use, tool_result blocks) and an OpenAI role-"tool" message.
        # The call itself replays as a tool item with its result's size,
        # the way the live fold showed it; the body never leaves the server.
        # A picture the model still sees replays with its bubble.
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
            {"role": "user", "text": "what is this?",
             "images": ["data:image/png;base64,AAAA"]},
            {"role": "assistant", "text": "Looking now."},
            {"role": "tool", "name": "read_file", "input": {"path": "a"},
             "ok": True, "bytes": 16},
            {"role": "assistant", "text": "A red square."}])
        self.assertNotIn('secret', json.dumps(frame))
        self.assertEqual(frame['context']['images'], 1)

    async def test_spoken_lines_and_failed_calls_replay_as_the_live_view_showed_them(self):
        # A voice turn answers through the say tool, so its words live in
        # tool_use blocks; a join replays each as an assistant bubble, and a
        # failed call as a tool item carrying the error the live fold showed.
        # end_turn is plumbing and leaves no trace. OpenAI tool_calls carry
        # their arguments as JSON text and replay parsed.
        room = server.get_room('h2b')
        room.history.extend([
            {"role": "user", "content": "hi there"},
            {"role": "assistant", "content": [
                {"type": "tool_use", "id": "s1", "name": "say",
                 "input": {"text": "Hello!"}},
                {"type": "tool_use", "id": "t1", "name": "grep",
                 "input": {"pattern": "x"}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "s1", "content": "spoken"},
                {"type": "tool_result", "tool_use_id": "t1",
                 "content": "no such path", "is_error": True}]},
            {"role": "assistant", "content": "",
             "tool_calls": [
                 {"id": "c1", "type": "function", "function": {
                     "name": "say", "arguments": "{\"text\": \"Bye.\"}"}},
                 {"id": "c2", "type": "function", "function": {
                     "name": "end_turn", "arguments": "{}"}}]},
            {"role": "tool", "tool_call_id": "c1", "content": "spoken"},
            {"role": "tool", "tool_call_id": "c2", "content": "ended"},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'h2b')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "hi there"},
            {"role": "assistant", "text": "Hello!", "say": True},
            {"role": "tool", "name": "grep", "input": {"pattern": "x"},
             "ok": False, "bytes": 12, "result": "no such path"},
            {"role": "assistant", "text": "Bye.", "say": True}])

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
        # Both backends' shapes: an Anthropic tool_use content block and an
        # OpenAI tool_calls key. Rewinding to an assistant bubble whose entry
        # ends on a call keeps the results that answer it -- the round stays
        # whole -- and only a call with no result to keep walks back.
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
        self.assertEqual(len(kept), 5, kept)
        self.assertEqual(kept[-1],
                         {"role": "tool", "tool_call_id": "c1", "content": "hits"},
                         'the grep call keeps the result that answers it')
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "q"},
            {"role": "assistant", "text": "Looking now."},
            {"role": "tool", "name": "read_file", "input": {"path": "a"},
             "ok": True, "bytes": 4},
            {"role": "assistant", "text": "Calling again."},
            {"role": "tool", "name": "grep", "input": {},
             "ok": True, "bytes": 4}])

    async def test_rewind_to_a_call_whose_result_is_gone_walks_back(self):
        # A turn that died between the call and its result leaves a dangling
        # tool_calls entry with nothing answering it; rewinding to that
        # bubble cannot keep the call, so the cut walks back past it.
        room = server.get_room('rw4c')
        room.history.extend([
            {"role": "user", "content": "q"},
            {"role": "assistant", "content": "Calling again.",
             "tool_calls": [{"id": "c1", "type": "function",
                             "function": {"name": "grep",
                                          "arguments": "{}"}}]},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw4c')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "rewind", "at": 1}))
            frame = await recv_json(ws)
            await ws.close()
        self.assertIs(frame['reset'], True)
        self.assertEqual(server.ROOMS['rw4c'].history,
                         [{"role": "user", "content": "q"}])
        self.assertEqual(frame['items'], [{"role": "user", "text": "q"}])

    async def test_rewind_counts_spoken_bubbles_the_way_the_log_does(self):
        # The client numbers every user and assistant bubble it shows, say
        # lines included, so the server has to count the same way: `at` 2
        # is the second spoken line, not the entry after it.
        room = server.get_room('rw4b')
        room.history.extend([
            {"role": "user", "content": "q"},
            {"role": "assistant", "content": [
                {"type": "tool_use", "id": "s1", "name": "say",
                 "input": {"text": "One."}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "s1", "content": "spoken"}]},
            {"role": "assistant", "content": [
                {"type": "tool_use", "id": "s2", "name": "say",
                 "input": {"text": "Two."}}]},
            {"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "s2", "content": "spoken"}]},
            {"role": "user", "content": "later"},
            {"role": "assistant", "content": "Fine."},
        ])
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rw4b')
            await recv_json(ws)
            await ws.send(json.dumps({"t": "rewind", "at": 2}))
            frame = await recv_json(ws)
            await ws.close()
        self.assertIs(frame['reset'], True)
        # The entry holding "Two." ends on its say call, but the result
        # answering it is right there in the history: it is kept with the
        # entry, so rewinding to "Two." keeps "Two." instead of walking
        # back past the whole entry.
        self.assertEqual(len(server.ROOMS['rw4b'].history), 5)
        self.assertEqual(frame['items'], [
            {"role": "user", "text": "q"},
            {"role": "assistant", "text": "One.", "say": True},
            {"role": "assistant", "text": "Two.", "say": True}])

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

    async def test_thinking_is_not_spoken_and_stays_off_the_wire(self):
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
        self.assertNotIn('internal monologue', json.dumps(server.wire_history(history)))
        self.assertEqual(history[-1]['thought'], 'internal monologue')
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


THOUGHT = {"type": "thinking", "thinking": "let me see", "signature": "sig"}


def thinking_turn(text, tool=False):
    content = [dict(THOUGHT)]
    if tool:
        content.append({"type": "tool_use", "id": "t1", "name": "read_file",
                        "input": {"path": "a"}})
    else:
        content.append({"type": "text", "text": text})
    return {"role": "assistant", "content": content, "thought": "let me see"}


class OldThinkingTest(unittest.TestCase):
    """Thinking blocks of finished turns stay in the stored history for the
    reader and leave the wire, with the portal-local thought field; the
    current turn keeps its blocks, which must go back with its tool rounds."""

    def test_finished_turns_lose_their_thinking_on_the_wire(self):
        history = [{"role": "user", "content": "one"}, thinking_turn("first"),
                   {"role": "user", "content": "two"}, thinking_turn("", tool=True),
                   {"role": "user", "content": [
                       {"type": "tool_result", "tool_use_id": "t1", "content": "x"}]}]
        wire = server.wire_history(history)
        self.assertEqual([b['type'] for b in wire[1]['content']], ['text'])
        self.assertEqual([b['type'] for b in wire[3]['content']],
                         ['thinking', 'tool_use'])
        self.assertNotIn('thought', wire[1])
        self.assertNotIn('thought', wire[3])
        self.assertEqual([b['type'] for b in history[1]['content']],
                         ['thinking', 'text'])

    def test_a_nudged_tool_round_does_not_open_a_turn(self):
        history = [{"role": "user", "content": "one"}, thinking_turn("", tool=True),
                   {"role": "user", "content": [
                       {"type": "tool_result", "tool_use_id": "t1", "content": "x"},
                       {"type": "text", "text": "now answer"}]}]
        self.assertEqual(server.turn_start(history), 0)
        wire = server.wire_history(history)
        self.assertEqual(wire[1]['content'][0]['type'], 'thinking')

    def test_the_replay_carries_each_turns_thinking(self):
        history = [{"role": "user", "content": "one"}, thinking_turn("", tool=True),
                   {"role": "user", "content": [
                       {"type": "tool_result", "tool_use_id": "t1", "content": "x"}]},
                   thinking_turn("done"),
                   {"role": "user", "content": "two"},
                   {"role": "assistant", "content": "plain"}]
        items = server.visible_history(history)
        self.assertEqual([it['role'] for it in items],
                         ['user', 'thinking', 'tool', 'thinking', 'assistant',
                          'user', 'assistant'])
        self.assertEqual([it['text'] for it in items if it['role'] != 'tool'],
                         ['one', 'let me see', 'let me see', 'done', 'two', 'plain'])
        self.assertEqual(items[2], {"role": "tool", "name": "read_file",
                                    "input": {"path": "a"}, "ok": True, "bytes": 1})


def calls_stream(calls):
    """One OpenAI reply carrying several tool calls: (id, name, args)."""
    return ([openai_chunk({"role": "assistant", "content": ""})]
            + [openai_chunk({"tool_calls": [
                {"index": i, "id": cid, "type": "function",
                 "function": {"name": name, "arguments": json.dumps(args)}}]})
               for i, (cid, name, args) in enumerate(calls)]
            + [openai_chunk({}, finish_reason="tool_calls")])


class ToolArgumentTest(ChatCase):
    """Arguments are checked against the offered schema before any tool
    runs; the rejection is visible to the model for one call and then the
    failed round leaves the upstream history."""

    def test_the_validator_speaks_the_declared_shape(self):
        v = server.validate_tool_input
        schema = {"type": "object", "properties": {"path": {"type": "string"},
                  "lines": {"type": "integer"}}, "required": ["path"]}
        self.assertIsNone(v(schema, {"path": "a", "lines": 3}))
        self.assertEqual(v(schema, {"path": "a", "start_line": 9}),
                         "unknown argument start_line; this tool takes: path, lines")
        self.assertEqual(v(schema, {}), "path is required")
        self.assertEqual(v(schema, {"path": "a", "lines": True}),
                         "lines must be an integer, got bool")
        self.assertEqual(v(schema, "a"), "arguments must be a JSON object")
        self.assertIsNone(v({"type": "object", "properties": {}}, {}))
        self.assertIsNone(v({"type": "object", "properties": {},
                             "additionalProperties": True}, {"any": 1}))
        self.assertEqual(v(server.SPAWN_TOOL["input_schema"],
                           {"tasks": [{"brief": "x", "extra": 1}]}),
                         "tasks[0]: unknown argument extra; this tool takes: name, brief")

    async def ask_with_bridge(self, room, bridge_calls):
        async with PortalServer() as portal:
            chat = await open_chat(portal, room)
            bridge = await attach_bridge(portal, room, chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            served = await serve_tool_calls(bridge, bridge_calls)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()
        return frames, served

    async def test_an_undeclared_argument_never_reaches_the_bridge_and_is_forgotten_after_the_retry(self):
        self.fake.push_sse(calls_stream([("c1", "read_file",
                                          {"path": "a.txt", "start_line": 1219})]))
        self.fake.push_sse(calls_stream([("c2", "read_file", {"path": "a.txt"})]))
        self.fake.push_sse(text_stream(["Read it."]))
        frames, served = await self.ask_with_bridge('ta1', 1)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), "Read it.")
        self.assertEqual([c["input"] for c in served], [{"path": "a.txt"}],
                         'the bridge only ever saw the valid call')
        refused = [f for f in frames if f.get('t') == 'tool_result' and f['id'] == 'c1']
        self.assertEqual(len(refused), 1)
        self.assertFalse(refused[0]['ok'])
        self.assertEqual(refused[0]['text'],
                         'unknown argument start_line; this tool takes: path')
        reqs = self.fake.requests
        self.assertEqual(len(reqs), 3)
        second = json.dumps(reqs[1]['payload']['messages'])
        self.assertIn('unknown argument start_line', second,
                      'the model sees the rejection on the very next call')
        third = json.dumps(reqs[2]['payload']['messages'])
        self.assertNotIn('start_line', third, 'and never again')
        self.assertIn('file contents', third)
        self.assertIn('read a.txt', third)
        roles = [m['role'] for m in reqs[2]['payload']['messages']]
        self.assertEqual(roles, ['system', 'user', 'assistant', 'tool'])
        history = server.ROOMS['ta1'].history
        self.assertEqual(sum(1 for m in history if m.get('void')), 2,
                         'the room keeps the round for the reader, marked void')

    async def test_a_mixed_round_keeps_its_good_result_and_stubs_the_rejection(self):
        self.fake.push_sse(calls_stream([
            ("c1", "read_file", {"path": "a.txt"}),
            ("c2", "grep", {"pattern": "x", "regex": True})]))
        self.fake.push_sse(text_stream(["Done."]))
        frames, served = await self.ask_with_bridge('ta2', 1)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual([c["name"] for c in served], ["read_file"])
        holders = {h['tool_call_id']: h['content']
                   for h in server.turn_result_holders(server.ROOMS['ta2'].history)}
        self.assertEqual(holders['c1'], 'file contents')
        self.assertEqual(holders['c2'], '[rejected call, retried]')
        self.assertFalse(any(m.get('void') for m in server.ROOMS['ta2'].history))

    async def test_leaked_markup_in_plain_chat_is_retried_and_never_seeds_the_next_call(self):
        leak = '<tool_call>{"name":"grep","arguments":{"pattern":"x"}}</tool_call>'
        self.fake.push_sse(text_stream([leak]))
        self.fake.push_sse(calls_stream([("c1", "grep", {"pattern": "x"})]))
        self.fake.push_sse(text_stream(["Found."]))
        frames, served = await self.ask_with_bridge('ta3', 1)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(kinds(frames).count('chat_retry'), 1)
        self.assertEqual(final(frames), "Found.")
        reqs = self.fake.requests
        second = json.dumps(reqs[1]['payload']['messages'])
        self.assertIn('<tool_call>', second)
        self.assertIn('did not contain a valid tool call', second)
        self.assertIn('Validation error:', second)
        self.assertIn('assistant tool_calls entry', second)
        self.assertIn('Resubmit the intended tool grep', second)
        self.assertIn('Nothing in that response was executed or saved', second)
        self.assertEqual(len(served), 1)

        third = json.dumps(reqs[2]['payload']['messages'])
        self.assertNotIn('<tool_call>', third)
        self.assertNotIn('did not contain a valid tool call', third)
        self.assertEqual([m['role'] for m in reqs[2]['payload']['messages']],
                         ['system', 'user', 'assistant', 'tool'])


class McpForwardTest(ChatCase):
    async def test_forwarded_mcp_tools_are_accepted_and_exec_class(self):
        tools = [{"name": "mcp_unity_screenshot", "description": "[unity] shot",
                  "input_schema": {"type": "object", "properties": {}, "additionalProperties": True}},
                 {"name": "weird", "description": "?", "input_schema": {"type": "object"}}]
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'mf1')
            bridge = await attach_bridge(portal, 'mf1', chat, tools=tools)
            names = [t['name'] for t in server.ROOMS['mf1'].tools]
            await bridge.close()
            await chat.close()
        self.assertEqual(names, ['mcp_unity_screenshot'],
                         'an mcp_ tool rides through, an unknown name is dropped')
        self.assertTrue(server.exec_class('mcp_unity_screenshot'))
        self.assertFalse(server.exec_class('read_file'))


class MultiClientTest(ChatCase):
    """Several browser sessions in one room: every tab sees every turn,
    tabs come and go mid-turn, a tab that stops reading is dropped rather
    than waited on, and a replaced bridge fails its calls in flight."""

    async def test_the_other_tab_sees_the_question_and_the_answer(self):
        self.fake.push_sse(text_stream(["Hello ", "both."]))
        async with PortalServer() as portal:
            a = await open_chat(portal, 'mc1')
            b = await open_chat(portal, 'mc1')
            await a.send(json.dumps({"t": "chat", "text": "hi from a"}))
            fa = await collect_until_any(a, TURN_DONE)
            fb = await collect_until_any(b, TURN_DONE)
            await a.close()
            await b.close()
        for frames in (fa, fb):
            self.assertEqual(deltas(frames), "Hello both.")
            self.assertEqual(final(frames), "Hello both.")
        self.assertIn({"t": "chat_user", "text": "hi from a", "images": []}, fb)
        self.assertNotIn('chat_user', kinds(fa), 'the sender drew its own bubble')
        self.assertEqual(kinds(fb).index('chat_user'), kinds(fb).index('chat_start') - 1,
                         'the question lands before the turn opens')

    async def test_a_tab_joining_mid_turn_gets_the_record_and_the_rest(self):
        self.fake.push_sse(text_stream(["one ", "two ", "three."]))
        async with PortalServer() as portal:
            a = await open_chat(portal, 'mc2')
            await a.send(json.dumps({"t": "chat", "text": "count"}))
            first = await recv_json(a)
            while first.get('t') != 'chat_start':
                first = await recv_json(a)
            b = await open_chat(portal, 'mc2')
            fa = await collect_until_any(a, TURN_DONE)
            fb = await drain_for(b, 1.5)
            await a.close()
            await b.close()
        self.assertEqual(final(fa), "one two three.")
        history = [f for f in fb if f.get('t') == 'history']
        self.assertEqual(len(history), 1, 'the joiner gets the record first')
        items = history[0]['items']
        self.assertEqual(items[0], {'role': 'user', 'text': 'count'})
        # The replay is built before the socket joins the room, so a fast
        # turn may already be in it; a slower one arrives live afterwards.
        if len(items) > 1:
            self.assertEqual(items[1]['text'], 'one two three.')
        else:
            self.assertEqual(kinds(fb)[0], 'history')
            self.assertEqual(final(fb), 'one two three.')

    async def test_a_tab_leaving_mid_turn_costs_the_others_nothing(self):
        self.fake.push_sse(text_stream(["still ", "here."]))
        async with PortalServer() as portal:
            a = await open_chat(portal, 'mc3')
            b = await open_chat(portal, 'mc3')
            await a.send(json.dumps({"t": "chat", "text": "go"}))
            opened = await recv_json(b)
            while opened.get('t') != 'chat_start':
                opened = await recv_json(b)
            await a.close()
            fb = await collect_until_any(b, TURN_DONE)
            await b.close()
        self.assertNotIn('chat_err', kinds(fb))
        self.assertEqual(final(fb), "still here.")

    async def test_a_tab_that_stops_reading_is_dropped_not_waited_on(self):
        class Stuck:
            """A socket whose send never returns: the shape of a tab whose
            buffers are full and whose reader is gone."""
            sends = 0
            closed = False
            async def send(self, data):
                Stuck.sends += 1
                await asyncio.sleep(3600)
            async def close(self):
                Stuck.closed = True
        self.fake.push_sse(text_stream(["one ", "two ", "three."]))
        with mock.patch.object(server, 'SEND_TIMEOUT', 0.3):
            async with PortalServer() as portal:
                live = await open_chat(portal, 'mc4')
                room = server.ROOMS['mc4']
                stuck = Stuck()
                room.clients.add(stuck)
                await live.send(json.dumps({"t": "chat", "text": "go"}))
                started = time.monotonic()
                fl = await collect_until_any(live, TURN_DONE, timeout=10.0)
                took = time.monotonic() - started
                await drain_for(live, 0.5)
                self.assertNotIn(stuck, room.clients, 'the stalled tab left the room')
                self.assertEqual(len(room.clients), 1)
                await live.close()
        self.assertEqual(final(fl), "one two three.")
        self.assertEqual(Stuck.sends, 1, 'dropped on the first stall, never waited on again')
        self.assertTrue(Stuck.closed)
        self.assertLess(took, 3.0, 'one stalled tab must not hold the turn')

    async def test_a_replaced_bridge_fails_its_call_in_flight(self):
        self.fake.push_sse(tool_call_stream('read_file', {'path': 'a.txt'}))
        self.fake.push_sse(text_stream(["Moving on."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'mc5')
            old = await attach_bridge(portal, 'mc5', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read"}))
            call = await recv_json(old, timeout=5.0)
            self.assertEqual(call['name'], 'read_file')
            new = await portal.connect('bridge', 'mc5')
            await new.send(json.dumps({"t": "hello", "root": "/srv/project",
                                       "write": False, "tools": fakes.BRIDGE_TOOLS}))
            frames = await collect_until_any(chat, TURN_DONE)
            await new.close()
            await chat.close()
        self.assertNotIn('chat_err', kinds(frames))
        res = fakes.tool_results(frames, 'read_file')[0]
        self.assertFalse(res['ok'])
        self.assertIn('bridge replaced', res['text'])
        self.assertEqual(final(frames), "Moving on.")


class MessageUsageTest(ChatCase):
    async def test_usage_reaches_live_message_and_replay_but_not_model_history(self):
        usage = {"prompt_tokens": 120, "completion_tokens": 7,
                 "prompt_tokens_details": {"cached_tokens": 40}}
        self.fake.push_sse(text_stream(['Hello.']) + [{"choices": [], "usage": usage}])
        async with PortalServer() as portal:
            frames = await self.ask(portal, 'usage-message')
            history = server.ROOMS['usage-message'].history
            call = next(f for f in frames if f['t'] == 'chat_call')
            expected = {"in": 120, "out": 7, "cached": 40}
            # The call's wall time rides with its counts, for the tok/s figure.
            secs = call['usage'].pop('secs')
            self.assertIsInstance(secs, float)
            self.assertGreaterEqual(secs, 0)
            self.assertEqual(call['usage'], expected)
            replayed = dict(server.visible_history(history)[-1]['usage'])
            self.assertEqual(replayed.pop('secs'), secs)
            self.assertEqual(replayed, expected)
            self.assertNotIn('usage', server.wire_history(history)[-1])
            self.assertTrue(self.fake.requests[0]['payload']['stream_options']['include_usage'])

    def test_replay_collapses_text_repeated_in_say_and_preserves_end_turn_text(self):
        usage = {"in": 100, "out": 10, "cached": 0}
        history = [{"role": "assistant", "usage": usage, "content": [
            {"type": "text", "text": "Hello."},
            {"type": "tool_use", "id": "s", "name": "say", "input": {"text": "Hello."}},
            {"type": "tool_use", "id": "e", "name": "end_turn", "input": {"text": "Goodbye."}},
        ]}]
        items = server.visible_history(history)
        self.assertEqual([i['text'] for i in items], ['Hello.', 'Goodbye.'])
        self.assertTrue(all(i['usage'] == usage for i in items))
