"""The observability contract: /voices, the models query, streamed tool
arguments, and tool results the user can see and the model can trust."""

import asyncio
import json
import unittest
from unittest import mock

import fakes
from fakes import final, kinds, text_stream, tool_stream
from fakes import (TURN_DONE, FakeHTTPS, PortalServer, attach_bridge, collect_until_any,
                   drain_for, open_chat, openai_chunk, recv_json,
                   serve_tool_calls)

import server

from test_chat import ChatCase
from test_meta import MetaCase
from test_streaming import INTERLEAVED_OPENAI_CHUNKS

SPEACHES_MODELS = {
    "object": "list",
    "data": [
        {"id": "deepdml/faster-whisper-large-v3-turbo-ct2", "object": "model",
         "task": "automatic-speech-recognition"},
        {"id": "speaches-ai/Kokoro-82M-v1.0-ONNX", "object": "model",
         "task": "text-to-speech", "sample_rate": 24000,
         "voices": ["af_heart", "af_bella", "af_sky"]},
        {"id": "silero_vad_v6", "object": "model", "task": "vad"},
    ],
}


async def http_get(port, path):
    reader, writer = await asyncio.open_connection('127.0.0.1', port)
    writer.write(('GET %s HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n'
                  % path).encode())
    await writer.drain()
    raw = await asyncio.wait_for(reader.read(), 5.0)
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass
    head, _, body = raw.partition(b'\r\n\r\n')
    status = int(head.split(b' ', 2)[1])
    return status, body


def tool_deltas(frames, name):
    return [f['args'] for f in frames
            if f.get('t') == 'tool_delta' and f.get('name') == name]


def tool_results(frames):
    return [(f['name'], f['ok'], f['preview'], f['bytes'])
            for f in frames if f.get('t') == 'tool_result']


class VoicesTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        fakes.reset_voices(self)

    async def get_voices(self, portal):
        status, body = await http_get(portal.port, '/voices')
        self.assertEqual(status, 200)
        return json.loads(body)

    async def test_voices_come_from_the_audio_upstreams_model_listing(self):
        self.fake.push_json(SPEACHES_MODELS)
        with mock.patch.multiple(
                server, SPEACHES_URL='https://audio.test/v1/realtime?intent=x',
                SPEACHES_WS='wss://audio.test'):
            async with PortalServer() as portal:
                doc = await self.get_voices(portal)
        self.assertEqual(doc, {"voices": ["af_heart", "af_bella", "af_sky"]})
        req = self.fake.requests[0]
        self.assertEqual((req['method'], req['host'], req['path']),
                         ('GET', 'audio.test', '/v1/models'))

    async def test_a_successful_listing_is_cached(self):
        self.fake.push_json(SPEACHES_MODELS)
        with mock.patch.multiple(
                server, SPEACHES_URL='https://audio.test/v1/realtime',
                SPEACHES_WS='wss://audio.test'):
            async with PortalServer() as portal:
                first = await self.get_voices(portal)
                second = await self.get_voices(portal)
        self.assertEqual(first, second)
        self.assertEqual(len(self.fake.requests), 1,
                         'the second /voices must be served from the cache')

    async def test_no_audio_upstream_answers_an_empty_list(self):
        with mock.patch.multiple(server, SPEACHES_URL='', SPEACHES_WS=''):
            async with PortalServer() as portal:
                doc = await self.get_voices(portal)
        self.assertEqual(doc, {"voices": []})
        self.assertEqual(self.fake.requests, [])

    async def test_an_upstream_failure_degrades_to_an_empty_list_not_a_500(self):
        self.fake.push_raw(b'boom', status=500)
        with mock.patch.multiple(
                server, SPEACHES_URL='https://audio.test/v1/realtime',
                SPEACHES_WS='wss://audio.test'):
            async with PortalServer() as portal:
                doc = await self.get_voices(portal)
        self.assertEqual(doc, {"voices": []})

    async def test_a_failed_listing_is_cached_too_not_reprobed_per_request(self):
        self.fake.push_raw(b'boom', status=500)
        with mock.patch.multiple(
                server, SPEACHES_URL='https://audio.test/v1/realtime',
                SPEACHES_WS='wss://audio.test'):
            async with PortalServer() as portal:
                first = await self.get_voices(portal)
                second = await self.get_voices(portal)
        self.assertEqual(first, {"voices": []})
        self.assertEqual(second, {"voices": []})
        self.assertEqual(len(self.fake.requests), 1,
                         'a dead upstream must not cost one probe per request')

    def test_parse_voices_is_defensive_about_the_answer_shape(self):
        self.assertEqual(server.parse_voices({"voices": ["a", "b", "a"]}),
                         ["a", "b"])
        self.assertEqual(server.parse_voices(["a", {"voices": ["b"]}, 3]),
                         ["a", "b"])
        self.assertEqual(server.parse_voices({"data": "nope"}), [])
        self.assertEqual(server.parse_voices("nope"), [])


class ModelsQueryTest(ChatCase):
    async def test_models_are_answered_on_the_asking_socket(self):
        self.fake.push_json({"object": "list",
                             "data": [{"id": "m1"}, {"id": "m2"}, {"bad": 1}]})
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'mq1')
            await ws.send(json.dumps({"t": "models"}))
            reply = await recv_json(ws)
            await ws.close()
        self.assertEqual(reply, {"t": "models", "models": ["m1", "m2"],
                                 "host": "llm.test"})
        req = self.fake.requests[0]
        self.assertEqual((req['method'], req['host'], req['path']),
                         ('GET', 'llm.test', '/v1/models'))
        self.assertEqual(req['headers'].get('Authorization'), 'Bearer k')

    async def test_anthropic_brings_its_version_header(self):
        self.fake.push_json({"data": [{"id": "claude-x"}]})
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'mq2')
                await ws.send(json.dumps({"t": "models"}))
                reply = await recv_json(ws)
                await ws.close()
        self.assertEqual(reply['models'], ['claude-x'])
        req = self.fake.requests[0]
        self.assertEqual(req['headers'].get('x-api-key'), 'k')
        self.assertEqual(req['headers'].get('anthropic-version'), '2023-06-01')

    async def test_the_per_connection_config_override_is_what_is_asked(self):
        self.fake.push_json({"data": [{"id": "custom-m"}]})
        with mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                               frozenset({'llm.test', 'custom.example.com'})):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'mq3')
                await ws.send(json.dumps({
                    't': 'config', 'api': 'openai',
                    'host': 'custom.example.com', 'model': 'x',
                    'key': 'sk-custom'}))
                self.assertEqual((await recv_json(ws))['t'], 'config_ok')
                await ws.send(json.dumps({"t": "models"}))
                reply = await recv_json(ws)
                await ws.close()
        self.assertEqual(reply, {"t": "models", "models": ["custom-m"],
                                 "host": "custom.example.com"})
        req = self.fake.requests[0]
        self.assertEqual(req['host'], 'custom.example.com')
        self.assertEqual(req['headers'].get('Authorization'), 'Bearer sk-custom')

    async def test_a_draft_config_in_the_request_is_what_is_asked(self):
        self.fake.push_json({"data": [{"id": "draft-m"}]})
        with mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                               frozenset({'llm.test', 'draft.example.com'})):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'mq5')
                await ws.send(json.dumps({
                    "t": "models", "api": "openai",
                    "host": "draft.example.com", "key": "sk-draft"}))
                reply = await recv_json(ws)
                await ws.close()
        self.assertEqual(reply, {"t": "models", "models": ["draft-m"],
                                 "host": "draft.example.com"})
        req = self.fake.requests[0]
        self.assertEqual(req['host'], 'draft.example.com')
        self.assertEqual(req['headers'].get('Authorization'), 'Bearer sk-draft')

    async def test_a_disallowed_draft_host_is_refused_without_a_probe(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'mq6')
            await ws.send(json.dumps({"t": "models",
                                      "host": "evil.example.com"}))
            reply = await recv_json(ws)
            await ws.close()
        self.assertEqual(reply['models'], [])
        self.assertIn('not allowed', reply['e'])
        self.assertEqual(self.fake.requests, [])

    async def test_a_failed_listing_answers_the_error_shape(self):
        self.fake.push_raw(b'boom', status=500)
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'mq4')
            await ws.send(json.dumps({"t": "models"}))
            reply = await recv_json(ws)
            await ws.close()
        self.assertEqual(reply['t'], 'models')
        self.assertEqual(reply['models'], [])
        self.assertIn('500', reply['e'])


class ToolDeltaTest(ChatCase):
    async def test_streamed_tool_args_broadcast_as_growing_tool_deltas(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'td1')
            bridge = await attach_bridge(portal, 'td1', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        for name, full in (('read_file', '{"path": "a.txt"}'),
                           ('grep', '{"pattern": "foo", "path": "src"}')):
            args = tool_deltas(frames, name)
            self.assertGreaterEqual(len(args), 2,
                                    '%s: the call must be visible before its '
                                    'arguments are complete' % name)
            self.assertEqual(args, sorted(args, key=len),
                             '%s: each frame replaces the last, so the text '
                             'may only grow' % name)
            for shorter, longer in zip(args, args[1:]):
                self.assertTrue(longer.startswith(shorter))
            self.assertEqual(args[-1], full)
        # Every in-flight frame lands before the completed-call marker.
        self.assertLess(max(i for i, f in enumerate(frames)
                            if f.get('t') == 'tool_delta'),
                        min(i for i, f in enumerate(frames)
                            if f.get('t') == 'tool'))

    SAMENAME_CHUNKS = [
        openai_chunk({"role": "assistant", "content": ""}),
        openai_chunk({"tool_calls": [
            {"index": 0, "id": "call_a", "type": "function",
             "function": {"name": "read_file",
                          "arguments": '{"path": "a/long/name.txt"}'}}]}),
        openai_chunk({"tool_calls": [
            {"index": 1, "id": "call_b", "type": "function",
             "function": {"name": "read_file",
                          "arguments": '{"path": "b"}'}}]}),
        openai_chunk({}, finish_reason="tool_calls"),
    ]

    async def test_same_name_calls_stream_independently_keyed_by_call_id(self):
        self.fake.push_sse(self.SAMENAME_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'td3')
            bridge = await attach_bridge(portal, 'td3', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read both"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        by_id = {}
        for f in frames:
            if f.get('t') == 'tool_delta':
                by_id.setdefault(f['id'], []).append(f['args'])
        self.assertEqual(by_id.get('call_a', [None])[-1],
                         '{"path": "a/long/name.txt"}')
        self.assertEqual(by_id.get('call_b', [None])[-1], '{"path": "b"}',
                         'a second call to the same tool must stream even '
                         'when its arguments are shorter than the first')
        self.assertEqual([f['id'] for f in frames if f.get('t') == 'tool'],
                         ['call_a', 'call_b'])

    async def test_bridge_results_are_broadcast_with_size_and_preview(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'td2')
            bridge = await attach_bridge(portal, 'td2', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            await serve_tool_calls(bridge, 2)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(tool_results(frames),
                         [('read_file', True, 'file contents', 13),
                          ('grep', True, 'file contents', 13)])

    async def test_a_long_result_truncates_the_preview_but_counts_all_bytes(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'td4')
            bridge = await attach_bridge(portal, 'td4', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            await serve_tool_calls(bridge, 2, reply='x' * 400)
            frames = await collect_until_any(chat, TURN_DONE)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        results = tool_results(frames)
        self.assertEqual(len(results), 2)
        for name, ok, preview, nbytes in results:
            self.assertTrue(ok)
            self.assertEqual(nbytes, 400)
            self.assertEqual(preview, 'x' * 160)
        # The full text rides the same frame for the click-open detail,
        # whole when it fits the bound.
        for f in frames:
            if f.get('t') == 'tool_result':
                self.assertEqual(f['text'], 'x' * 400)

    async def test_the_full_text_is_bounded_so_a_huge_result_cannot_flood(self):
        self.fake.push_sse(INTERLEAVED_OPENAI_CHUNKS)
        self.fake.push_sse(text_stream(["Done."]))
        async with PortalServer() as portal:
            with mock.patch.object(server, 'TOOL_TEXT_CHARS', 300):
                chat = await open_chat(portal, 'td5')
                bridge = await attach_bridge(portal, 'td5', chat)
                await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
                await serve_tool_calls(bridge, 2, reply='y' * 400)
                frames = await collect_until_any(chat, TURN_DONE)
                await bridge.close()
                await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        texts = [f['text'] for f in frames if f.get('t') == 'tool_result']
        self.assertEqual(len(texts), 2)
        for text in texts:
            self.assertEqual(text, 'y' * 300)
        # bytes still counts the whole result, so the client can say
        # "… of 400 bytes" under the truncated text.
        for name, ok, preview, nbytes in tool_results(frames):
            self.assertEqual(nbytes, 400)

    def test_anthropic_stream_reports_tool_args_as_they_accumulate(self):
        backend = server.AnthropicBackend()
        self.fake.push_sse([
            {"type": "content_block_start", "index": 0,
             "content_block": {"type": "tool_use", "id": "toolu_9",
                               "name": "grep", "input": {}}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta", "partial_json": '{"pat'}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta", "partial_json": 'tern": "foo"}'}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "tool_use"}},
        ])
        seen = []
        backend.stream('llm.test', {"stream": True}, {}, lambda p: None,
                       lambda *a: seen.append(a))
        self.assertEqual(seen, [
            ('toolu_9', 'grep', '{"pat', False),
            ('toolu_9', 'grep', '{"pattern": "foo"}', False),
            ('toolu_9', 'grep', '{"pattern": "foo"}', True),
        ])


class BadArgsTest(ChatCase):
    BROKEN = '{"path": broken'

    def broken_openai_stream(self):
        return [
            openai_chunk({"role": "assistant", "content": ""}),
            openai_chunk({"tool_calls": [
                {"index": 0, "id": "call_bad", "type": "function",
                 "function": {"name": "read_file", "arguments": self.BROKEN}}]}),
            openai_chunk({}, finish_reason="tool_calls"),
        ]

    async def test_malformed_args_never_reach_the_bridge_and_the_turn_recovers(self):
        self.fake.push_sse(self.broken_openai_stream())
        self.fake.push_sse(text_stream(["Recovered."]))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'bad1')
            bridge = await attach_bridge(portal, 'bad1', chat)
            await chat.send(json.dumps({"t": "chat", "text": "read a.txt"}))
            frames = await collect_until_any(chat, TURN_DONE)
            leaked = await drain_for(bridge, 0.3)
            await bridge.close()
            await chat.close()

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(final(frames), 'Recovered.')
        self.assertEqual(leaked, [], 'garbage must not be dispatched')
        self.assertNotIn('tool', kinds(frames),
                         'no completed-call marker for a call that never ran')
        results = tool_results(frames)
        self.assertEqual(len(results), 1)
        name, ok, preview, nbytes = results[0]
        self.assertEqual((name, ok), ('read_file', False))
        self.assertIn('not valid JSON', preview)
        # The model is told the same thing, as an error result, and the loop
        # continues so it can correct itself.
        second = self.fake.requests[1]['payload']['messages']
        self.assertEqual(second[-1]['role'], 'tool')
        self.assertEqual(second[-1]['tool_call_id'], 'call_bad')
        self.assertIn('your tool call arguments were not valid JSON',
                      second[-1]['content'])
        self.assertIn(self.BROKEN, second[-1]['content'])

    def test_anthropic_streamed_bad_json_is_flagged_not_silently_emptied(self):
        backend = server.AnthropicBackend()
        self.fake.push_sse([
            {"type": "content_block_start", "index": 0,
             "content_block": {"type": "tool_use", "id": "toolu_bad",
                               "name": "read_file", "input": {}}},
            {"type": "content_block_delta", "index": 0,
             "delta": {"type": "input_json_delta",
                       "partial_json": self.BROKEN}},
            {"type": "content_block_stop", "index": 0},
            {"type": "message_delta", "delta": {"stop_reason": "tool_use"}},
        ])
        out = backend.call('sys', [], None, 'k', 'llm.test', 'm',
                           lambda p: None)
        (tu,) = out['tool_uses']
        self.assertEqual(tu['input'], {})
        self.assertIn('your tool call arguments were not valid JSON',
                      tu['error'])
        self.assertIn(self.BROKEN, tu['error'])


class MetaResultsTest(MetaCase):
    async def test_say_and_end_turn_resolve_visibly(self):
        self.fake.push_sse(tool_stream([("c1", "say", {"text": "Hello there."})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames, events = await self.run_turn('mr1')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(tool_results(frames),
                         [('say', True, 'Hello there.', 12),
                          ('end_turn', True, 'ended', 5)])


if __name__ == '__main__':
    unittest.main()
