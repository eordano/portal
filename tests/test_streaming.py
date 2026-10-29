"""SSE transport and the two stream reassemblers, with no socket in sight."""

import json
import unittest
from types import SimpleNamespace
from unittest import mock

from fakes import HttpCase, openai_chunk, sse_body

import server


RECORDED_OPENAI_TOOL_MESSAGE = {
    "role": "assistant",
    "content": None,
    "tool_calls": [
        {"id": "call_a", "type": "function",
         "function": {"name": "read_file", "arguments": '{"path": "a.txt"}'}},
        {"id": "call_b", "type": "function",
         "function": {"name": "grep",
                      "arguments": '{"pattern": "foo", "path": "src"}'}},
    ],
}

INTERLEAVED_OPENAI_CHUNKS = [
    openai_chunk({"role": "assistant", "content": ""}),
    openai_chunk({"tool_calls": [
        {"index": 0, "id": "call_a", "type": "function",
         "function": {"name": "read_file", "arguments": ""}}]}),
    openai_chunk({"tool_calls": [
        {"index": 0, "function": {"arguments": '{"path"'}}]}),
    openai_chunk({"tool_calls": [
        {"index": 1, "id": "call_b", "type": "function",
         "function": {"name": "grep", "arguments": ""}}]}),
    openai_chunk({"tool_calls": [
        {"index": 1, "function": {"arguments": '{"pattern": "f'}}]}),
    openai_chunk({"tool_calls": [
        {"index": 0, "function": {"arguments": ': "a.txt"}'}}]}),
    openai_chunk({"tool_calls": [
        {"index": 1, "function": {"arguments": 'oo", "path"'}}]}),
    openai_chunk({"tool_calls": [
        {"index": 1, "function": {"arguments": ': "src"}'}}]}),
    openai_chunk({}, finish_reason="tool_calls"),
]

RECORDED_ANTHROPIC_CONTENT = [
    {"type": "text", "text": "Checking that now."},
    {"type": "tool_use", "id": "toolu_1", "name": "list_dir", "input": {}},
]

ANTHROPIC_PING_AND_EMPTY_TOOL = [
    {"type": "message_start", "message": {"id": "msg_1", "role": "assistant"}},
    {"type": "content_block_start", "index": 0,
     "content_block": {"type": "text", "text": ""}},
    {"type": "content_block_delta", "index": 0,
     "delta": {"type": "text_delta", "text": "Checking "}},
    {"type": "ping"},
    {"type": "content_block_delta", "index": 0,
     "delta": {"type": "text_delta", "text": "that now."}},
    {"type": "content_block_stop", "index": 0},
    {"type": "content_block_start", "index": 1,
     "content_block": {"type": "tool_use", "id": "toolu_1", "name": "list_dir",
                       "input": {}}},
    {"type": "content_block_stop", "index": 1},
    {"type": "message_delta", "delta": {"stop_reason": "tool_use"}},
    {"type": "message_stop"},
]


class PostSseTest(HttpCase):

    def drain(self, host='llm.test', path='/v1/x'):
        return list(server._post_sse(host, path, {"a": 1}, {}))

    def test_framing_ignores_comments_metadata_and_blank_lines(self):
        self.fake.push_raw(sse_body([
            ': keep-alive',
            'event: message',
            'id: 42',
            'retry: 500',
            'data:{"a": 1}',
            '',
            'data: {"b": 2}',
            '',
            'data: not json at all',
            '',
        ], done=False))
        self.assertEqual(self.drain(), [{"a": 1}, {"b": 2}])

    def test_done_sentinel_stops_the_stream(self):
        self.fake.push_raw(sse_body([
            'data: {"a": 1}',
            '',
            'data: [DONE]',
            '',
            'data: {"never": true}',
            '',
        ], done=False))
        self.assertEqual(self.drain(), [{"a": 1}])

    def test_non_200_raises_the_same_string_as_post_json(self):
        body = json.dumps({"error": {"message": "model not found"}})
        self.fake.push_raw(body, status=404)
        self.fake.push_raw(body, status=404)
        with self.assertRaises(Exception) as via_json:
            server._post_json('llm.test', '/v1/chat/completions', {"a": 1}, {})
        with self.assertRaises(Exception) as via_sse:
            next(server._post_sse('llm.test', '/v1/chat/completions', {"a": 1}, {}))
        self.assertEqual(str(via_sse.exception), str(via_json.exception))
        self.assertIn('llm.test/v1/chat/completions 404', str(via_sse.exception))
        self.assertEqual(self.fake.closes, 2)

    def test_connection_closes_when_the_consumer_abandons_the_generator(self):
        self.fake.push_sse([{"a": 1}, {"b": 2}, {"c": 3}])
        gen = server._post_sse('llm.test', '/v1/x', {"a": 1}, {})
        self.assertEqual(next(gen), {"a": 1})
        self.assertEqual(self.fake.closes, 0)
        gen.close()
        self.assertEqual(self.fake.closes, 1)

    def test_accept_header_and_body_are_sent(self):
        self.fake.push_sse([])
        self.drain()
        req = self.fake.requests[0]
        self.assertEqual(req['headers']['Accept'], 'text/event-stream')
        self.assertEqual(req['payload'], {"a": 1})


class OpenAiStreamTest(HttpCase):
    BACKEND = server.OpenAIBackend

    def test_parallel_tool_calls_reassemble_to_the_recorded_message(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        seen = []
        msg = self.backend.stream('llm.test', {"stream": True}, {}, seen.append)
        self.assertEqual(msg, RECORDED_OPENAI_TOOL_MESSAGE)
        self.assertEqual(json.dumps(msg, sort_keys=True),
                         json.dumps(RECORDED_OPENAI_TOOL_MESSAGE, sort_keys=True))
        self.assertEqual(seen, [])

    def test_call_parses_the_reassembled_message_like_the_recorded_one(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        streamed = self.backend.call('sys', [], None, 'k', 'llm.test', 'm',
                                     lambda p: None)
        self.fake.push_json({"choices": [
            {"message": RECORDED_OPENAI_TOOL_MESSAGE, "finish_reason": "tool_calls"}]})
        recorded = self.backend.call('sys', [], None, 'k', 'llm.test', 'm')
        self.assertEqual(streamed, recorded)
        self.assertEqual(streamed['stop'], 'tool_use')
        self.assertEqual([t['input'] for t in streamed['tool_uses']],
                         [{"path": "a.txt"}, {"pattern": "foo", "path": "src"}])

    def test_text_deltas_are_reported_in_order_and_concatenate(self):
        pieces = ["Hello", " there", ", friend."]
        self.fake.push_sse([openai_chunk({"content": p}) for p in pieces]
                           + [openai_chunk({}, finish_reason="stop")])
        seen = []
        msg = self.backend.stream('llm.test', {"stream": True}, {}, seen.append)
        self.assertEqual(seen, pieces)
        self.assertEqual(msg['content'], ''.join(pieces))
        self.assertNotIn('tool_calls', msg)

    def test_mid_stream_error_after_a_200_raises(self):
        self.fake.push_sse([openai_chunk({"content": "par"}),
                            {"error": {"message": "upstream exploded"}}])
        with self.assertRaises(Exception) as ctx:
            self.backend.stream('llm.test', {"stream": True}, {}, lambda p: None)
        self.assertIn('upstream exploded', str(ctx.exception))

    def test_no_on_delta_keeps_the_non_streaming_request_shape(self):
        self.fake.push_json({"choices": [
            {"message": {"role": "assistant", "content": "plain"}}]})
        out = self.backend.call('sys', [{"role": "user", "content": "hi"}],
                                None, 'k', 'llm.test', 'm')
        self.assertEqual(out['text'], 'plain')
        payload = self.fake.requests[0]['payload']
        self.assertNotIn('stream', payload)
        self.assertEqual(self.fake.requests[0]['headers'].get('Accept'), None)

    def test_on_delta_sets_stream_true(self):
        self.fake.push_sse([openai_chunk({"content": "x"})])
        self.backend.call('sys', [], None, 'k', 'llm.test', 'm', lambda p: None)
        self.assertIs(self.fake.requests[0]['payload']['stream'], True)


class AnthropicStreamTest(HttpCase):
    BACKEND = server.AnthropicBackend

    def test_ping_is_ignored_and_a_no_argument_tool_becomes_empty_input(self):
        self.fake.push_sse(ANTHROPIC_PING_AND_EMPTY_TOOL)
        seen = []
        resp = self.backend.stream('llm.test', {"stream": True}, {}, seen.append)
        self.assertEqual(resp['content'], RECORDED_ANTHROPIC_CONTENT)
        self.assertEqual(resp['stop_reason'], 'tool_use')
        self.assertEqual(''.join(seen), 'Checking that now.')

    def test_partial_json_fragments_parse_once_at_content_block_stop(self):
        self.fake.push_sse([
            {"type": "content_block_start", "index": 0,
             "content_block": {"type": "tool_use", "id": "toolu_9",
                               "name": "grep", "input": {}}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta", "partial_json": '{"pat'}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta", "partial_json": 'tern": "f'}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta", "partial_json": 'oo"}'}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "tool_use"}},
        ])
        resp = self.backend.stream('llm.test', {"stream": True}, {}, lambda p: None)
        self.assertEqual(resp['content'], [
            {"type": "tool_use", "id": "toolu_9", "name": "grep",
             "input": {"pattern": "foo"}}])

    def test_call_matches_the_non_streaming_parse(self):
        self.fake.push_sse(ANTHROPIC_PING_AND_EMPTY_TOOL)
        streamed = self.backend.call('sys', [], None, 'k', 'llm.test', 'm',
                                     lambda p: None)
        self.fake.push_json({"content": RECORDED_ANTHROPIC_CONTENT,
                             "stop_reason": "tool_use"})
        recorded = self.backend.call('sys', [], None, 'k', 'llm.test', 'm')
        self.assertEqual(streamed, recorded)
        self.assertEqual(streamed['tool_uses'],
                         [{"id": "toolu_1", "name": "list_dir", "input": {}}])

    def test_mid_stream_error_after_a_200_raises(self):
        self.fake.push_sse([
            {"type": "content_block_start", "index": 0,
             "content_block": {"type": "text", "text": ""}},
            {"type": "error", "error": {"type": "overloaded_error",
                                        "message": "slow down"}},
        ])
        with self.assertRaises(Exception) as ctx:
            self.backend.stream('llm.test', {"stream": True}, {}, lambda p: None)
        self.assertIn('slow down', str(ctx.exception))

    def test_no_on_delta_keeps_the_non_streaming_request_shape(self):
        self.fake.push_json({"content": [{"type": "text", "text": "plain"}],
                             "stop_reason": "end_turn"})
        out = self.backend.call('sys', [{"role": "user", "content": "hi"}],
                                None, 'k', 'llm.test', 'm')
        self.assertEqual(out['text'], 'plain')
        self.assertNotIn('stream', self.fake.requests[0]['payload'])


class SentenceCutTest(unittest.TestCase):
    def cut(self, text, minimum=10):
        with mock.patch.object(server, 'SPEAK_MIN_CHARS', minimum):
            return server.sentence_cut(text)

    def test_no_cut_inside_a_decimal_number(self):
        text = 'Pi is 3.14159 and it never terminates in the usual sense.'
        self.assertEqual(self.cut(text), 0)

    def test_no_cut_below_the_minimum(self):
        text = 'Short. But the rest keeps going for a while now.'
        self.assertEqual(self.cut(text, minimum=40), 0)

    def test_cut_keeps_a_closing_quote_with_its_sentence(self):
        text = 'He said "run the build." Then it finished.'
        cut = self.cut(text)
        self.assertEqual(text[:cut], 'He said "run the build."')

    def test_newline_terminates_a_chunk(self):
        text = 'Line one that is long enough\nrest of it'
        cut = self.cut(text)
        self.assertEqual(text[:cut], 'Line one that is long enough\n')

    def test_trailing_sentence_is_left_for_the_flush(self):
        text = 'The build finished in forty seconds.'
        self.assertEqual(self.cut(text), 0)


class TransientTest(unittest.TestCase):
    OOM = ('llm.example/v1/chat/completions stream: {"message": '
           '"litellm.MidStreamFallbackError: litellm.APIConnectionError: '
           'DriverError(CUDA_ERROR_OUT_OF_MEMORY, \\"out of memory\\")"}')

    def test_a_gpu_that_ran_out_of_memory_is_worth_another_attempt(self):
        self.assertTrue(server.transient(self.OOM))

    def test_a_rejected_key_is_not(self):
        self.assertFalse(server.transient(
            'llm.example/v1/chat/completions 401: {"error": "invalid api key"}'))

    def test_a_number_inside_a_longer_one_is_not_a_status(self):
        self.assertFalse(server.transient(
            "maximum context length is 8192 tokens, you requested 8500"))

    def test_the_reader_gets_a_sentence_and_keeps_the_upstream_words(self):
        said = server.explain(self.OOM, attempts=3)
        self.assertTrue(said.startswith('the model server ran out of GPU memory'))
        self.assertIn('after 3 attempts', said)
        self.assertIn('CUDA_ERROR_OUT_OF_MEMORY', said)

    def test_an_unrecognised_failure_is_passed_through_trimmed(self):
        self.assertEqual(server.explain('something\n  odd  happened'),
                         'something odd happened')


class NudgeTest(unittest.TestCase):
    def test_anthropic_tool_results_take_the_instruction_as_a_block(self):
        """Roles alternate in an Anthropic history, and its tool results are
        already a user message -- a second one in a row is a 400."""
        history = [{"role": "user", "content": [{"type": "tool_result",
                                                 "tool_use_id": "t1",
                                                 "content": "ok"}]}]
        server.nudge(history, 'answer now')
        self.assertEqual(len(history), 1)
        self.assertEqual(history[0]["content"][-1],
                         {"type": "text", "text": 'answer now'})

    def test_an_openai_tool_message_gets_a_user_message_after_it(self):
        history = [{"role": "tool", "tool_call_id": "t1", "content": "ok"}]
        server.nudge(history, 'answer now')
        self.assertEqual(history[-1], {"role": "user", "content": 'answer now'})


class SystemPromptTest(unittest.TestCase):
    def room(self, bridge, tools=(), root=''):
        # Only the three fields system_for reads: a real Room binds asyncio
        # locks to the loop it is built on, and there is none here.
        return SimpleNamespace(bridge=bridge, tools=list(tools), root=root)

    def test_an_attached_folder_is_named_with_its_tools(self):
        said = server.system_for(self.room(
            object(), [{"name": "list_dir"}, {"name": "grep"}], '/srv/project'))
        self.assertIn('/srv/project', said)
        self.assertIn('list_dir, grep', said)
        self.assertIn(str(server.AGENT_TOOL_STEPS), said)

    def test_a_bridge_with_no_usable_tools_reads_as_no_file_access(self):
        said = server.system_for(self.room(object(), [], '/srv/project'))
        self.assertIn('No console bridge is attached', said)
        self.assertNotIn('/srv/project', said)

    def test_no_bridge_at_all_says_so(self):
        self.assertIn('No console bridge is attached',
                      server.system_for(self.room(None)))

    def test_reaching_other_claude_sessions_is_briefed_as_peers(self):
        said = server.system_for(self.room(
            object(), [{"name": "claude_list"}, {"name": "claude_ask"}], '/srv/p'))
        self.assertIn('OTHER Claude Code sessions', said)
        self.assertIn('busy pane', said)

    def test_a_bridge_without_the_claude_tools_gets_no_such_brief(self):
        said = server.system_for(self.room(
            object(), [{"name": "list_dir"}, {"name": "tmux_read"}], '/srv/p'))
        self.assertNotIn('OTHER Claude Code sessions', said)


if __name__ == '__main__':
    unittest.main()


ANTHROPIC_TWO_THOUGHTS = [
    {"type": "content_block_start", "index": 0,
     "content_block": {"type": "thinking", "thinking": ""}},
    {"type": "content_block_delta", "index": 0,
     "delta": {"type": "thinking_delta", "thinking": "First I "}},
    {"type": "content_block_delta", "index": 0,
     "delta": {"type": "thinking_delta", "thinking": "check the folder."}},
    {"type": "content_block_delta", "index": 0,
     "delta": {"type": "signature_delta", "signature": "sig"}},
    {"type": "content_block_stop", "index": 0},
    {"type": "content_block_start", "index": 1,
     "content_block": {"type": "thinking", "thinking": ""}},
    {"type": "content_block_delta", "index": 1,
     "delta": {"type": "thinking_delta", "thinking": "Then I answer."}},
    {"type": "content_block_stop", "index": 1},
    {"type": "content_block_start", "index": 2,
     "content_block": {"type": "text", "text": ""}},
    {"type": "content_block_delta", "index": 2,
     "delta": {"type": "text_delta", "text": "Done."}},
    {"type": "content_block_stop", "index": 2},
    {"type": "message_delta", "delta": {"stop_reason": "end_turn"}},
]


class AnthropicThinkingTest(HttpCase):
    """Reasoning is a third stream alongside the answer text and the tool
    arguments: it must reach on_think, stay out of on_delta, and survive into
    the assistant block that goes back into history."""
    BACKEND = server.AnthropicBackend

    def test_thinking_deltas_are_keyed_per_block_and_never_reach_on_delta(self):
        self.fake.push_sse(ANTHROPIC_TWO_THOUGHTS)
        said, thought = [], []
        resp = self.backend.stream('llm.test', {"stream": True}, {},
                                   said.append, None,
                                   lambda i, p: thought.append((i, p)))
        self.assertEqual(said, ["Done."])
        self.assertEqual(thought, [(0, "First I "), (0, "check the folder."),
                                   (1, "Then I answer.")])
        self.assertEqual(
            [b for b in resp['content'] if b.get('type') == 'thinking'],
            [{"type": "thinking", "thinking": "First I check the folder.",
              "signature": "sig"},
             {"type": "thinking", "thinking": "Then I answer."}])

    def test_call_joins_the_blocks_and_keeps_them_in_the_assistant_message(self):
        self.fake.push_sse(ANTHROPIC_TWO_THOUGHTS)
        out = self.backend.call('sys', [], None, 'k', 'llm.test', 'm',
                                lambda p: None, False, None, lambda i, p: None,
                                True)
        self.assertEqual(out['thinking'],
                         "First I check the folder.\n\nThen I answer.")
        self.assertEqual(out['text'], 'Done.')
        kept = [b['type'] for b in out['assistant']['content']]
        self.assertEqual(kept, ['thinking', 'thinking', 'text'])

    def test_thinking_off_sends_no_thinking_and_keeps_the_forced_tool(self):
        self.fake.push_json({"content": [{"type": "text", "text": "x"}],
                             "stop_reason": "end_turn"})
        self.backend.call('sys', [], [{"name": "list_dir"}], 'k', 'llm.test',
                          'm', None, True)
        payload = self.fake.requests[0]['payload']
        self.assertNotIn('thinking', payload)
        self.assertEqual(payload['tool_choice'], {"type": "any"})

    def test_thinking_on_asks_adaptively_and_drops_the_forced_tool(self):
        """tool_choice "any" is refused upstream while thinking is on, so the
        opening nudge is what gives way -- not the reader's request to see the
        reasoning."""
        self.fake.push_json({"content": [{"type": "text", "text": "x"}],
                             "stop_reason": "end_turn"})
        self.backend.call('sys', [], [{"name": "list_dir"}], 'k', 'llm.test',
                          'm', None, True, None, None, True)
        payload = self.fake.requests[0]['payload']
        self.assertEqual(payload['thinking'],
                         {"type": "adaptive", "display": "summarized"})
        self.assertNotIn('tool_choice', payload)

    def test_display_is_summarized_or_a_current_model_thinks_into_the_void(self):
        """Anthropic defaults display to "omitted" on 4.7 and later, which
        streams thinking blocks whose text is empty. Asking for it is the
        whole point of the button."""
        with mock.patch.object(server, 'AGENT_THINK_BUDGET', 0):
            self.assertEqual(server.think_config()['display'], 'summarized')

    def test_a_budget_selects_the_older_form_and_leaves_the_answer_room(self):
        with mock.patch.multiple(server, AGENT_THINK_BUDGET=90000,
                                         AGENT_MAX_TOKENS=16000):
            cfg = server.think_config()
        self.assertEqual(cfg['type'], 'enabled')
        self.assertLess(cfg['budget_tokens'], 16000)

    def test_a_non_streaming_reply_still_reports_what_it_thought(self):
        self.fake.push_json({"content": [
            {"type": "thinking", "thinking": "Quietly."},
            {"type": "text", "text": "Hello."}], "stop_reason": "end_turn"})
        out = self.backend.call('sys', [], None, 'k', 'llm.test', 'm')
        self.assertEqual(out['thinking'], 'Quietly.')
        self.assertEqual(out['text'], 'Hello.')


class OpenAiReasoningTest(HttpCase):
    """An OpenAI-shaped reasoning model sends its thinking unasked, on a field
    beside the content. It goes to the reader and never back into history."""
    BACKEND = server.OpenAIBackend

    def test_reasoning_content_reaches_on_think_and_not_the_answer(self):
        self.fake.push_sse([
            openai_chunk({"role": "assistant", "content": ""}),
            openai_chunk({"reasoning_content": "Let me "}),
            openai_chunk({"reasoning_content": "count."}),
            openai_chunk({"content": "Four."}),
            openai_chunk({}, finish_reason="stop"),
        ])
        said, thought = [], []
        msg = self.backend.stream('llm.test', {"stream": True}, {},
                                  said.append, None,
                                  lambda i, p: thought.append((i, p)))
        self.assertEqual(said, ["Four."])
        self.assertEqual([p for _, p in thought], ["Let me ", "count."])
        self.assertEqual(msg['content'], "Four.")
        self.assertEqual(msg['reasoning_content'], "Let me count.")

    def test_the_reasoning_field_is_read_too(self):
        self.fake.push_sse([openai_chunk({"reasoning": "hmm"}),
                            openai_chunk({"content": "ok"}),
                            openai_chunk({}, finish_reason="stop")])
        thought = []
        self.backend.stream('llm.test', {"stream": True}, {}, lambda p: None,
                            None, lambda i, p: thought.append(p))
        self.assertEqual(thought, ["hmm"])

    def test_reasoning_is_reported_but_kept_out_of_history(self):
        self.fake.push_sse([
            openai_chunk({"reasoning_content": "working"}),
            openai_chunk({"content": "answer"}),
            openai_chunk({}, finish_reason="stop"),
        ])
        out = self.backend.call('sys', [], None, 'k', 'llm.test', 'm',
                                lambda p: None, False, None, lambda i, p: None)
        self.assertEqual(out['thinking'], 'working')
        self.assertEqual(out['assistant'], {"role": "assistant",
                                            "content": "answer"})

    def test_laguna_reasoning_survives_tool_rounds_and_later_user_turns(self):
        gw = frozenset({'gateway.test'})
        for field in ('reasoning_content', 'reasoning'):
            with self.subTest(field=field), mock.patch.object(server, 'SPEACHES_HOSTS', gw):
                self.fake.push_sse([
                    openai_chunk({field: 'Search completed; next read the matching file.'}),
                    openai_chunk({'content': 'Found the file.'}),
                    openai_chunk({}, finish_reason='stop'),
                ])
                out = self.backend.call('sys', [], None, '', 'gateway.test',
                                        'llm-default', lambda p: None)
                self.assertEqual(out['assistant']['reasoning_content'],
                                 'Search completed; next read the matching file.')
                history = [out['assistant'], {'role': 'user', 'content': 'Continue.'}]
                self.fake.push_sse([openai_chunk({'content': 'Continuing.'}),
                                    openai_chunk({}, finish_reason='stop')])
                self.backend.call('sys', server.wire_history(history), None, '',
                                  'gateway.test', 'llm-default', lambda p: None)
                sent = self.fake.requests[-1]['payload']['messages'][1]
                self.assertEqual(sent['reasoning_content'], out['thinking'])
                self.assertEqual(sent['content'], 'Found the file.')
                self.fake.push_sse([openai_chunk({'content': 'Other provider.'}),
                                    openai_chunk({}, finish_reason='stop')])
                self.backend.call('sys', server.wire_history(history), None, '',
                                  'llm.test', 'other-model', lambda p: None)
                self.assertNotIn('reasoning_content',
                                 self.fake.requests[-1]['payload']['messages'][1])
                self.assertIn('reasoning_content', history[0])

    def test_no_thinking_request_field_is_sent_to_an_openai_host(self):
        """Portal points at arbitrary OpenAI-shaped servers; a reasoning
        parameter one of them has never heard of is a 400, and the reasoning
        arrives without asking anyway."""
        self.fake.push_sse([openai_chunk({"content": "x"}),
                            openai_chunk({}, finish_reason="stop")])
        self.backend.call('sys', [], None, 'k', 'llm.test', 'm',
                          lambda p: None, False, None, None, True)
        payload = self.fake.requests[0]['payload']
        self.assertNotIn('thinking', payload)
        self.assertNotIn('reasoning_effort', payload)
