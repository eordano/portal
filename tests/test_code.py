"""The portal changing itself: patches carry whole copies of its own files
and client code, the code lane behind PORTAL_CODE_TOKEN reads and moves
them, and a relaunch into a patched module is guarded so a broken server.py
costs one restart rather than a crash loop."""

import asyncio
import http.client
import json
import os
import re
import shutil
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

import websockets

import fakes
from fakes import anthropic_stream, tool_stream
from fakes import PortalServer, open_chat, recv_json

from test_meta import MetaCase

import server


def source_rows(result):
    return [(int(m[1]), m[2]) for line in result.splitlines()
            if (m := re.match(r'^([0-9]+):[0-9a-f]{3}\|(.*)$', line))]


async def http_get(port, path, headers=None):
    def go():
        conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
        conn.request('GET', path, headers=headers or {})
        r = conn.getresponse()
        return r.status, r.read(), r.getheaders()
    status, body, hdrs = await asyncio.to_thread(go)
    http_get.headers = hdrs
    return status, body


class CodeCase(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        fakes.reset_rooms()
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)
        self.static = self.tmp / 'static'
        self.static.mkdir()
        (self.static / 'index.html').write_text('<h1>store</h1>\n')
        (self.static / 'app.js').write_text('console.log(1);\n')
        (self.static / 'model.wasm').write_bytes(b'\0asm')
        self.pristine = self.tmp / 'pristine'
        self.pristine.mkdir()
        for rel in server.CODE_MODULES:
            (self.pristine / rel).write_text(f'# store {rel}\nVALUE = 1\n')
        self.data = self.tmp / 'data'
        self.env = mock.patch.multiple(
            server, DATA_DIR=str(self.data), CODE_TOKEN='sesame',
            STATIC_DIR=self.static, PRISTINE_DIR=self.pristine, OVERLAY=None)
        self.env.start()
        self.addCleanup(self.env.stop)

    async def open_code(self, portal, token='sesame'):
        ws = await websockets.asyncio.client.connect(
            f'{portal.url}/?intent=code&token={token}', ping_interval=None)
        first = await recv_json(ws)
        self.assertEqual(first.get('t'), 'patches', first)
        return ws, first

    async def until(self, ws, kind):
        while True:
            m = await recv_json(ws)
            if m.get('t') == kind:
                return m

    def put(self, **msg):
        return server.patch_put(msg, 'user')


class LaneGateTest(CodeCase):
    async def test_the_lane_is_off_without_a_token(self):
        with mock.patch.object(server, 'CODE_TOKEN', ''):
            async with PortalServer() as portal:
                ws = await websockets.asyncio.client.connect(
                    f'{portal.url}/?intent=code&token=', ping_interval=None)
                with self.assertRaises(websockets.exceptions.ConnectionClosed):
                    await ws.recv()
                self.assertEqual(ws.close_code, 1008)

    async def test_a_wrong_token_is_refused(self):
        async with PortalServer() as portal:
            ws = await websockets.asyncio.client.connect(
                f'{portal.url}/?intent=code&token=nope', ping_interval=None)
            with self.assertRaises(websockets.exceptions.ConnectionClosed):
                await ws.recv()
            self.assertEqual(ws.close_code, 1008)

    async def test_the_right_token_is_greeted_with_the_patches(self):
        async with PortalServer() as portal:
            ws, first = await self.open_code(portal)
            self.assertEqual(first['patches'], [])
            self.assertFalse(first['restart'])
            await ws.close()

    def test_the_model_tools_follow_the_wrench(self):
        pressed = types.SimpleNamespace(code=True)
        self.assertEqual([t['name'] for t in server.code_tools(pressed)],
                         ['code_search', 'code_read', 'patch_propose', 'patch_list'])
        self.assertEqual(server.code_tools(types.SimpleNamespace(code=False)), [])
        self.assertEqual(server.code_tools(types.SimpleNamespace()), [])


class TreeAndReadTest(CodeCase):
    async def test_the_tree_lists_modules_then_static_text_files(self):
        async with PortalServer() as portal:
            ws, _ = await self.open_code(portal)
            await ws.send(json.dumps({'t': 'tree'}))
            tree = await self.until(ws, 'tree')
            await ws.close()
        paths = [f['path'] for f in tree['files']]
        self.assertEqual(paths[:4], list(server.CODE_MODULES))
        self.assertEqual(paths[4:], ['static/app.js', 'static/index.html'])

    async def test_read_returns_the_store_copy_and_names_no_patch(self):
        async with PortalServer() as portal:
            ws, _ = await self.open_code(portal)
            await ws.send(json.dumps({'t': 'read', 'path': 'static/index.html'}))
            got = await self.until(ws, 'file')
            await ws.close()
        self.assertEqual(got['text'], '<h1>store</h1>\n')
        self.assertIsNone(got['patch'])

    async def test_a_path_outside_the_tree_is_an_error_not_a_file(self):
        async with PortalServer() as portal:
            ws, _ = await self.open_code(portal)
            await ws.send(json.dumps({'t': 'read', 'path': 'static/../pristine/server.py'}))
            got = await self.until(ws, 'code_err')
            await ws.close()
        self.assertIn('not an editable file', got['e'])

    def test_code_read_windows_a_long_file_and_says_so(self):
        (self.pristine / 'server.py').write_text(
            ''.join(f'line {i}\n' for i in range(1, 101)))
        out = server.code_read('server.py', start=10, lines=3)
        self.assertTrue(out.startswith('[server.py lines 10-12 of 100, revision='))
        self.assertEqual(source_rows(out), [(10, 'line 10'), (11, 'line 11'), (12, 'line 12')])
        self.assertIn('static/index.html', server.code_read(''))

    def test_inclusive_end_reads_only_the_requested_window(self):
        (self.pristine / 'server.py').write_text(
            ''.join(f'line {i}\n' for i in range(1, 101)))
        self.assertEqual(source_rows(server.code_read('server.py', start=10, end=12)),
                         [(10, 'line 10'), (11, 'line 11'), (12, 'line 12')])
        for args in ({'start': 10, 'end': 9}, {'start': 10, 'lines': 3, 'end': 12}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                server.code_read('server.py', **args)


class CodeSearchTest(CodeCase):
    def test_multiple_queries_locate_the_end_of_a_large_file(self):
        text = ('unrelated\n' * 3998 + 'function renderComposer() {\n'
                '  return "Send message";\n}\n')
        (self.static / 'index.html').write_text(text)
        out = server.code_search(['rendercomposer', 'SEND MESSAGE'])
        self.assertIn('static/index.html, 4001 lines', out)
        rows = source_rows(out)
        self.assertIn((3999, 'function renderComposer() {'), rows)
        self.assertIn((4000, '  return "Send message";'), rows)
        self.assertEqual(rows.count((3998, 'unrelated')), 1)
        self.assertNotIn((3996, 'unrelated'), rows)
        self.assertLess(len(out), 400)
        self.assertIn('[Found 2 matching lines.]', out)

    def test_search_uses_served_patches_and_stale_patches_fall_back(self):
        self.put(name='page', files={'static/index.html': 'const PATCHED = true;\n'},
                 enabled=True)
        out = server.code_search(['patched'], 'static/index.html', context=0)
        self.assertIn('patched by page', out)
        self.assertIn((1, 'const PATCHED = true;'), source_rows(out))
        self.assertTrue(server.code_search(['<h1>store']).startswith('[No matches.'))
        (self.static / 'index.html').write_text('new store\n')
        server.OVERLAY = None
        self.assertTrue(server.code_search(['patched']).startswith('[No matches.'))
        self.assertIn((1, 'new store'), source_rows(server.code_search(['new store'])))

    def test_queries_are_literal_and_path_scope_is_exact(self):
        (self.static / 'index.html').write_text('call(a.b)\ncall(axb)\n')
        out = server.code_search(['a.b'], 'static/index.html', context=0)
        self.assertIn((1, 'call(a.b)'), source_rows(out))
        self.assertNotIn('axb', out)
        self.assertTrue(server.code_search(['a.b'], 'static/app.js').startswith('[No matches.'))

    def test_search_obeys_the_editable_path_boundary(self):
        outside = self.tmp / 'secret.js'
        outside.write_text('private needle\n')
        (self.static / 'link.js').symlink_to(outside)
        for path in ('static/../secret.js', str(outside), 'static/link.js',
                     'static/model.wasm', 'static/missing.js'):
            with self.subTest(path=path), self.assertRaisesRegex(ValueError, 'not an editable file'):
                server.code_search(['needle'], path)
        self.assertTrue(server.code_search(['private needle']).startswith('[No matches.'))

    def test_match_limit_is_global_and_only_reports_actual_truncation(self):
        out = server.code_search(['value'], context=0, max_matches=2)
        self.assertEqual(source_rows(out).count((2, 'VALUE = 1')), 2)
        self.assertIn('Search truncated', out)
        exact = server.code_search(['value'], context=0, max_matches=4)
        self.assertIn('[Found 4 matching lines.]', exact)
        self.assertNotIn('truncated', exact)

    def test_character_limit_and_long_lines_do_not_flood_the_result(self):
        (self.static / 'index.html').write_text(
            'ß' * 5000 + 'needle' + 'y' * 5000 + '\nneedle\nneedle\n')
        out = server.code_search(['needle'], 'static/index.html', context=0)
        self.assertIn('needle', out.splitlines()[1])
        self.assertIn('[line clipped]', out)
        self.assertIn('1:---|', out)
        self.assertLess(len(out), 700)
        with mock.patch.object(server, 'CODE_SEARCH_CHARS', 630):
            out = server.code_search(['needle'], 'static/index.html', context=0)
        self.assertIn('Search truncated', out)
        self.assertLess(len(out), 700)

    def test_single_query_strings_work_without_splitting_or_regex_interpretation(self):
        (self.static / 'index.html').write_text('hello world\nhello\nworld\na.b\naxb\n')
        out = server.code_search('hello world', 'static/index.html', context=0)
        self.assertEqual(source_rows(out), [(1, 'hello world')])
        self.assertEqual(source_rows(server.code_search('a.b', 'static/index.html', context=0)),
                         [(4, 'a.b')])

    def test_queries_must_be_nonempty_strings_or_a_nonempty_list_of_strings(self):
        for queries in (None, '', ' ', [], [''], [' '], [1], ['value'] * 21):
            with self.subTest(queries=queries), self.assertRaises(ValueError):
                server.code_search(queries)

    def test_default_read_is_not_limited_to_200_lines(self):
        text = ''.join(f'line {i}\n' for i in range(1, 1001))
        (self.pristine / 'server.py').write_text(text)
        out = server.code_read('server.py')
        self.assertTrue(out.startswith('[server.py lines 1-1000 of 1000, revision='))
        self.assertEqual(source_rows(out), [(i, f'line {i}') for i in range(1, 1001)])
        self.assertIn(f'server.py  1000 lines, {len(text)} chars', server.code_read(''))

    def test_read_limit_keeps_complete_lines_and_names_the_continuation(self):
        (self.pristine / 'server.py').write_text('first\nsecond\nlast')
        with mock.patch.object(server, 'CODE_READ_CHARS', 18):
            out = server.code_read('server.py')
            rest = server.code_read('server.py', start=2)
            tail = server.code_read('server.py', start=3)
        self.assertTrue(out.startswith('[server.py lines 1-1 of 3, revision='))
        self.assertEqual(source_rows(out), [(1, 'first')])
        self.assertIn('start=2', out)
        self.assertIn('start=3', rest)
        self.assertEqual(source_rows(tail), [(3, 'last')])
        self.assertTrue(tail.endswith('|last'))

    def test_empty_file_eof_and_oversize_line_are_explicit(self):
        path = self.pristine / 'server.py'
        path.write_text('')
        out = server.code_read('server.py')
        self.assertTrue(out.startswith('[server.py lines 0-0 of 0, revision='))
        self.assertEqual(source_rows(out), [(0, '')])
        path.write_text('x' * (server.CODE_READ_CHARS + 1))
        with self.assertRaisesRegex(ValueError, 'line 1 exceeds.*code_search'):
            server.code_read('server.py')
        self.assertIn('end of file (1 lines)', server.code_read('server.py', start=2))

    def test_read_rejects_negative_windows(self):
        for args in ({'start': 0}, {'start': -1}, {'lines': -1}):
            with self.subTest(args=args), self.assertRaises(ValueError):
                server.code_read('server.py', **args)


class CodeToolsTest(CodeCase, MetaCase):
    CODE = True

    async def test_the_wrench_gates_the_code_tools_per_room(self):
        self.CODE = False
        self.fake.push_sse(tool_stream([('c1', 'say', {'text': 'Hi.'}),
                                        ('c2', 'end_turn', {})]))
        frames, _ = await self.run_turn('wrench-off')
        self.assertNotIn('chat_err', [f['t'] for f in frames])
        offered = [t['function']['name'] for t in self.fake.requests[0]['payload']['tools']]
        self.assertNotIn('code_search', offered)
        self.assertNotIn('patch_propose', self.fake.requests[0]['payload']['messages'][0]['content'])

        self.CODE = True
        self.fake.push_sse(tool_stream([('c1', 'say', {'text': 'Hi.'}),
                                        ('c2', 'end_turn', {})]))
        frames, _ = await self.run_turn('wrench-on')
        self.assertNotIn('chat_err', [f['t'] for f in frames])
        offered = [t['function']['name'] for t in self.fake.requests[1]['payload']['tools']]
        self.assertIn('code_search', offered)
        self.assertIn('patch_propose', self.fake.requests[1]['payload']['messages'][0]['content'])

    async def test_the_wrench_is_refused_without_the_code_lane(self):
        with mock.patch.object(server, 'CODE_TOKEN', ''):
            async with PortalServer() as portal:
                chat = await open_chat(portal, 'wrench-nolane')
                await chat.send(json.dumps({"t": "prompt", "text": "", "code": True}))
                ok = await recv_json(chat)
                await chat.close()
        self.assertEqual(ok.get('t'), 'prompt_ok')
        self.assertFalse(ok.get('code'))
    async def test_search_read_and_propose_flow_on_both_backends(self):
        for api, stream in (('openai', tool_stream), ('anthropic', anthropic_stream)):
            with self.subTest(api=api), mock.patch.object(server, 'AGENT_API', api):
                self.fake.requests.clear()
                read = server.code_read('static/app.js')
                revision = re.search(r'revision=([0-9a-f]{64})', read).group(1)
                anchor = read.splitlines()[1].split('|')[0]
                calls = [
                    ('find', 'code_search', {'queries': ['console.log'],
                                            'path': 'static/app.js', 'context': 0}),
                    ('read', 'code_read', {'path': 'static/app.js', 'start': 1, 'lines': 1}),
                    ('edit', 'patch_propose', {'name': api, 'title': 'Update log',
                                               'path': 'static/app.js', 'revision': revision,
                                               'start': anchor, 'text': 'console.log(2);'}),
                    ('said', 'say', {'text': 'Done.'}),
                    ('done', 'end_turn', {}),
                ]
                for call in calls:
                    self.fake.push_sse(stream([call]))
                frames, _ = await self.run_turn('code-' + api, 'Update the log to 2')
                self.assertNotIn('chat_err', [f['t'] for f in frames])
                results = [f for f in frames if f['t'] == 'tool_result']
                self.assertTrue(all(f['ok'] for f in results), results)
                self.assertEqual([f['name'] for f in results], [c[1] for c in calls])
                payload = self.fake.requests[1]['payload']
                self.assertIn(f'{anchor}|console.log(1);', json.dumps(payload['messages']))
                definitions = [t['function'] if api == 'openai' else t
                               for t in payload['tools']]
                search = next(t for t in definitions if t['name'] == 'code_search')
                schema = search['parameters'] if api == 'openai' else search['input_schema']
                self.assertEqual(schema['required'], ['queries'])
                patch = server.load_patch(api)
                self.assertFalse(patch['enabled'])
                self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(2);\n')

    async def test_flat_proposal_recovers_protocol_errors_and_releases_tool_mode(self):
        revision = server.text_sha('console.log(1);\n')
        anchor = server.line_anchor(1, 'console.log(1);')
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        self.fake.push_sse(tool_stream([], pieces=['<tool_call>{"name":"patch_propose"}</tool_call>']))
        self.fake.push_sse(tool_stream([]))
        self.fake.push_sse(tool_stream([('edit', 'patch_propose', {
            'name': 'flat', 'title': 'Flat edit', 'path': 'static/app.js',
            'revision': revision, 'start': anchor, 'text': 'console.log(2);'})]))
        self.fake.push_sse(tool_stream([('dones', 'say', {"text": "Done."}), ('done', 'end_turn', {})]))
        frames, events = await self.run_turn('flat-recovery', 'Update the log to 2')
        self.assertNotIn('chat_err', [f['t'] for f in frames])
        retries = [f for f in frames if f['t'] == 'chat_retry']
        self.assertEqual(len(retries), 2)
        self.assertEqual(retries[0]['diagnostic'], {
            'submission': '<tool_call>{"name":"patch_propose"}</tool_call>',
            'validation_error': 'expected an object with exactly name and arguments'})
        self.assertEqual(retries[1]['diagnostic']['submission'], '')
        self.assertEqual([r['payload']['tool_choice'] for r in self.fake.requests],
                         ['auto', 'auto', 'required', 'required', 'auto'])
        patch = server.load_patch('flat')
        self.assertFalse(patch['enabled'])
        self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(2);\n')
        self.assertNotIn('<tool_call>', json.dumps(events))

    async def test_protocol_recovery_is_bounded_and_does_not_execute_text(self):
        for reply, error in (
                ('', 'no text or tool call'),
                ('<tool_call>{"name":"patch_propose"}</tool_call>', 'exactly name and arguments'),
                ('  <tool_call>{"name":\n</tool_call>  ', 'line 1 column 9'),
                ('<tool_call>{"name":"sh_run","arguments":{}}</tool_call>', 'not eligible')):
            with self.subTest(reply=reply):
                self.fake.requests.clear()
                for _ in range(3):
                    self.fake.push_sse(tool_stream([], pieces=[reply]))
                frames, _ = await self.run_turn('bounded-' + str(bool(reply)))
                self.assertEqual(len(self.fake.requests), 3)
                self.assertEqual(frames[-1]['t'], 'chat_err')
                attempts = [f for f in frames if f['t'] in ('chat_retry', 'chat_err')]
                self.assertEqual(len(attempts), 3)
                for frame in attempts:
                    self.assertEqual(frame['diagnostic']['submission'], reply)
                    self.assertIn(error, frame['diagnostic']['validation_error'])
                    self.assertEqual(set(frame['diagnostic']), {'submission', 'validation_error'})
                self.assertEqual(server.all_patches(), [])

    async def test_json_code_actions_use_the_same_snapshot_and_finish_path(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        for action in ({'analysis': 'Update the line already read.', 'action': 'patch_propose',
                        'path': 'static/app.js', 'start': 1, 'text': 'console.log(5);'},
                       {'action': 'finish', 'text': 'The patch is ready in Settings > Code.'}):
            self.fake.push_sse(tool_stream([], pieces=[json.dumps(action)]))
        with mock.patch.object(server, 'CODE_PROTOCOL', 'json'):
            frames, events = await self.run_turn('json-code', 'Change the log to 5')
        patch, = server.all_patches()
        self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(5);\n')
        self.assertFalse(patch['enabled'])
        self.assertEqual(frames[-1]['text'], 'The patch is ready in Settings > Code.')
        payload = self.fake.requests[1]['payload']
        self.assertEqual(payload['response_format']['type'], 'json_schema')
        schema = payload['response_format']['json_schema']['schema']
        self.assertEqual(set(schema['required']), set(schema['properties']))
        self.assertIn('text', schema['required'])
        self.assertNotIn('tools', payload)
        self.assertNotIn('tool_choice', payload)
        self.assertTrue(all(m['role'] != 'tool' for m in payload['messages']))
        self.assertIn('Change the log to 5', json.dumps(payload['messages']))
        self.assertIn('console.log(1);', json.dumps(payload['messages']))
        self.assertNotIn('"action": "patch_propose"', json.dumps(events))
        self.assertEqual([f['name'] for f in frames if f['t'] == 'tool_result'],
                         ['code_read', 'patch_propose', 'say', 'end_turn'])

    async def test_json_search_alternatives_and_insertions_use_native_validators(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        actions = [
            {'action': 'code_search', 'path': 'static/app.js', 'queries': 'console|missing', 'definitions': False},
            {'action': 'patch_propose', 'path': 'static/app.js', 'start': 1, 'end': 0,
             'text': 'console.log(2);', 'op': 'insert_after'},
            {'action': 'finish', 'text': 'Ready.'}]
        for action in actions:
            self.fake.push_sse(tool_stream([], pieces=[json.dumps(action)]))
        with mock.patch.object(server, 'CODE_PROTOCOL', 'json'):
            frames, _ = await self.run_turn('json-insert')
        self.assertEqual(frames[-1]['t'], 'chat_final')
        self.assertTrue(all(f['ok'] for f in frames if f['t'] == 'tool_result'))
        patch, = server.all_patches()
        self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(1);\nconsole.log(2);\n')
        self.assertTrue(server.code_search('console|missing', 'static/app.js').startswith('[No matches.'))

    async def test_json_code_rejects_non_code_actions_with_bounded_recovery(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        for _ in range(3):
            self.fake.push_sse(tool_stream([], pieces=[json.dumps({'action': 'sh_run', 'cmd': 'true'})]))
        with mock.patch.object(server, 'CODE_PROTOCOL', 'json'):
            frames, _ = await self.run_turn('json-invalid')
        self.assertEqual(frames[-1]['t'], 'chat_err')
        self.assertEqual(len(self.fake.requests), 4)
        self.assertEqual(server.all_patches(), [])
        self.assertEqual([f['name'] for f in frames if f['t'] == 'tool_result'], ['code_read'])
        self.assertEqual(frames[-1]['diagnostic'], {
            'submission': json.dumps({'action': 'sh_run', 'cmd': 'true'}),
            'validation_error': "unknown or unavailable action: 'sh_run'"})

    async def test_json_protocol_diagnostics_keep_each_rejected_submission(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        submissions = ['{"action":', '{}', '[]']
        for raw in submissions:
            self.fake.push_sse(tool_stream([], pieces=[raw]))
        with mock.patch.object(server, 'CODE_PROTOCOL', 'json'):
            frames, events = await self.run_turn('json-diagnostics')
        attempts = [f for f in frames if f['t'] in ('chat_retry', 'chat_err')]
        self.assertEqual([f['diagnostic']['submission'] for f in attempts], submissions)
        self.assertIn('line 1 column 11', attempts[0]['diagnostic']['validation_error'])
        self.assertEqual(attempts[1]['diagnostic']['validation_error'], 'missing required field: action')
        self.assertEqual(attempts[2]['diagnostic']['validation_error'], 'expected an object')
        self.assertIn('invalid code action', attempts[-1]['e'])
        self.assertNotIn('"action":', json.dumps(events))
        self.assertEqual(server.all_patches(), [])

    async def test_leaked_code_call_is_executed_once_and_history_is_normalized(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        envelope = '<tool_call>' + json.dumps({'name': 'patch_propose', 'arguments': {
            'path': 'static/app.js', 'start': 1, 'text': 'console.log(4);'}})
        self.fake.push_sse(tool_stream([], pieces=[envelope]))
        self.fake.push_sse(tool_stream([('done', 'end_turn', {})]))
        frames, events = await self.run_turn('leaked-call')
        patches = server.all_patches()
        self.assertEqual(len(patches), 1)
        self.assertEqual(patches[0]['files']['static/app.js']['text'], 'console.log(4);\n')
        history = self.fake.requests[-1]['payload']['messages']
        self.assertNotIn('<tool_call>', json.dumps(history))
        self.assertNotIn('<tool_call>', json.dumps(events))
        results = [f for f in frames if f['t'] == 'tool_result' and f['name'] == 'patch_propose']
        self.assertEqual(len(results), 1)
        self.assertTrue(results[0]['ok'])

    async def test_unchanged_repeat_read_pauses_read_for_one_step(self):
        for cid in ('first', 'repeat'):
            self.fake.push_sse(tool_stream([(cid, 'code_read', {'path': 'static/app.js'})]))
        self.fake.push_sse(tool_stream([('search', 'code_search', {'queries': 'console', 'path': 'static/app.js'})]))
        self.fake.push_sse(tool_stream([('dones', 'say', {"text": "Done."}), ('done', 'end_turn', {})]))
        frames, _ = await self.run_turn('read-loop')
        payloads = [r['payload'] for r in self.fake.requests]
        names = lambda p: [t['function']['name'] for t in p['tools']]
        self.assertNotIn('code_read', names(payloads[2]))
        self.assertIn('code_read', names(payloads[3]))
        self.assertEqual(payloads[2]['tool_choice'], 'required')
        self.assertIn('unchanged', json.dumps(payloads[2]['messages']))
        self.assertEqual(frames[-1]['t'], 'chat_final')

    async def test_code_work_can_end_with_a_clarifying_question(self):
        self.fake.push_sse(tool_stream([('read', 'code_read', {'path': 'static/app.js'})]))
        self.fake.push_sse(tool_stream([('ask', 'say', {'text': 'Which value should I use?'}),
                                        ('done', 'end_turn', {})]))
        frames, _ = await self.run_turn('clarify')
        self.assertEqual(frames[-1]['t'], 'chat_final')
        self.assertIn('Which value', frames[-1]['text'])
        self.assertEqual(self.fake.requests[-1]['payload']['tool_choice'], 'auto')
        self.assertEqual(server.all_patches(), [])

    async def test_stale_proposal_can_be_read_and_retried_on_both_backends(self):
        for api, stream in (('openai', tool_stream), ('anthropic', anthropic_stream)):
            with self.subTest(api=api), mock.patch.object(server, 'AGENT_API', api):
                read = server.code_read('static/app.js')
                revision = re.search(r'revision=([0-9a-f]{64})', read).group(1)
                anchor = read.splitlines()[1].split('|')[0]
                proposal = {'name': 'retry-' + api, 'title': 'Retry',
                            'path': 'static/app.js', 'revision': revision,
                            'start': anchor, 'text': 'console.log(3);'}
                self.fake.push_sse(stream([('bad', 'patch_propose',
                                            proposal | {'revision': 'stale'})]))
                self.fake.push_sse(stream([('read', 'code_read', {'path': 'static/app.js'})]))
                self.fake.push_sse(stream([('good', 'patch_propose', proposal)]))
                self.fake.push_sse(stream([('said', 'say', {'text': 'Done.'}),
                                           ('done', 'end_turn', {})]))
                frames, _ = await self.run_turn('retry-' + api)
                self.assertNotIn('chat_err', [f['t'] for f in frames])
                results = [f for f in frames if f['t'] == 'tool_result']
                self.assertEqual([f['ok'] for f in results], [False, True, True, True, True])
                patch = server.load_patch('retry-' + api)
                self.assertFalse(patch['enabled'])
                self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(3);\n')



class CodeSnapshotTest(CodeCase):
    def test_snapshot_converts_only_read_addresses_and_rejects_concurrent_changes(self):
        text = 'one\ntwo\nthree\n'
        (self.static / 'app.js').write_text(text)
        snapshots = {}
        server.code_read('static/app.js', start=2, lines=1, snapshots=snapshots)
        inp = {'path': 'static/app.js', 'start': 2, 'text': 'changed'}
        msg = server.prepare_code_proposal(inp, snapshots, 'snapshot')
        self.assertEqual(msg['start'], server.line_anchor(2, 'two'))
        self.assertEqual(msg['revision'], server.text_sha(text))
        for extra in ({'start': 1}, {'end': 3}):
            with self.assertRaisesRegex(ValueError, 'was not read'):
                server.prepare_code_proposal(inp | extra, snapshots, 'bad')
        with self.assertRaisesRegex(ValueError, 'read or search'):
            server.prepare_code_proposal(inp, {}, 'different-turn')
        (self.static / 'app.js').write_text(text + '// concurrent\n')
        with self.assertRaisesRegex(ValueError, 'stale revision'):
            server.patch_put(msg, 'agent')
        server.code_read('static/app.js', start=2, lines=1, snapshots=snapshots)
        p = server.patch_put(server.prepare_code_proposal(inp, snapshots, 'snapshot'), 'agent')
        self.assertEqual(p['files']['static/app.js']['text'], 'one\nchanged\nthree\n// concurrent\n')

    def test_new_revision_discards_old_anchors_and_clipped_lines_never_authorize_edits(self):
        path = self.static / 'app.js'
        path.write_text('first\nsecond\n')
        snapshots = {}
        server.code_read('static/app.js', snapshots=snapshots)
        path.write_text('changed\n' + 'needle ' * 100 + '\n')
        server.code_search('needle', 'static/app.js', context=0, snapshots=snapshots)
        self.assertEqual(snapshots['static/app.js']['anchors'], {})
        with self.assertRaisesRegex(ValueError, 'was not read'):
            server.prepare_code_proposal({'path': 'static/app.js', 'start': 2, 'text': ''}, snapshots, 'bad')

    def test_javascript_syntax_errors_do_not_replace_a_saved_proposal(self):
        good = {'name': 'checked', 'path': 'static/app.js',
                'revision': server.text_sha('console.log(1);\n'),
                'start': server.line_anchor(1, 'console.log(1);'), 'text': 'console.log(2);'}
        saved = server.patch_put(good, 'agent')
        with self.assertRaisesRegex(ValueError, 'JavaScript does not parse'):
            server.patch_put(good | {'text': 'function broken( {'}, 'agent')
        self.assertEqual(server.load_patch('checked'), saved)

    def test_html_checks_module_scripts_and_ignores_json_and_external_sources(self):
        server.check_proposed_code('static/index.html',
            '<script type="application/json">{"not":"javascript"}</script>'
            '<script src="external.js">not executable inline text</script>'
            '<script type="module">await Promise.resolve();</script>')
        with self.assertRaisesRegex(ValueError, 'JavaScript does not parse'):
            server.check_proposed_code('static/index.html',
                '<script type="module">function broken() { // close swallowed }</script>')

    def test_model_python_syntax_errors_are_atomic(self):
        text = (self.pristine / 'server.py').read_text()
        with self.assertRaisesRegex(ValueError, 'does not compile'):
            server.patch_put({'name': 'syntax', 'path': 'server.py',
                'revision': server.text_sha(text), 'start': server.line_anchor(2, 'VALUE = 1'),
                'text': 'if broken('}, 'agent')
        self.assertEqual(server.all_patches(), [])


class DefinitionSearchTest(CodeCase):
    def test_python_names_exclude_mentions_and_report_exact_multiline_ranges(self):
        (self.pristine / 'server.py').write_text(
            '# wanted is mentioned here\nasync def wanted(\n    value,\n):\n    return value\n\n'
            'def caller():\n    return wanted(1)\n')
        out = server.code_search('wanted', 'server.py', context=0, definitions=True)
        self.assertIn('[definition wanted; read start=2, end=5]', out)
        self.assertEqual([n for n, _ in source_rows(out)], [2])
        self.assertNotIn('caller', out)

    def test_javascript_definition_listing_includes_named_and_arrow_functions(self):
        (self.static / 'app.js').write_text(
            'const mention = "send";\nfunction send() {\n  return 1;\n}\n'
            'const render = async (input) => {\n  return input;\n};\n')
        out = server.code_search('send', 'static/app.js', context=0, definitions=True)
        self.assertIn('[definition send; read start=2, end=4]', out)
        self.assertEqual([n for n, _ in source_rows(out)], [2])
        listing = server.code_search('', 'static/app.js', context=0, definitions=True)
        self.assertIn('[definition render; read start=5, end=7]', listing)
        self.assertNotIn('mention', listing)

    def test_definition_results_obey_limits_and_only_exposed_lines_are_editable(self):
        (self.static / 'app.js').write_text('function one() {}\nfunction two() {}\n')
        snapshots = {}
        out = server.code_search('', 'static/app.js', context=0, max_matches=1,
                                 definitions=True, snapshots=snapshots)
        self.assertIn('Search truncated', out)
        self.assertEqual(set(snapshots['static/app.js']['anchors']), {1})


class CodeProtocolTest(unittest.TestCase):
    def setUp(self):
        self.tools = server.OpenAIBackend().tools(server.CODE_TOOLS)

    def test_bridge_markup_feedback_explains_transport_without_executing(self):
        tools = [{'function': {'name': 'tmux_read'}}]
        raw = '<tool_call>{"arguments":{"lines":50,"pane":"0:3.1"},"name":"tmux_read"}'
        resp = {'assistant': {'content': raw}}
        feedback = server.protocol_feedback(resp, tools)
        self.assertIn("not eligible for text recovery: 'tmux_read'", feedback)
        self.assertIn('Adding a closing tag will not fix this', feedback)
        self.assertIn('function.arguments (a JSON-encoded object)', feedback)
        self.assertIn('Resubmit the intended tool tmux_read', feedback)
        self.assertIn('"pane": "0:3.1"', feedback)
        self.assertIsNone(server.recover_code_call(resp['assistant'], tools))
        anthropic = server.protocol_feedback(resp, tools, anthropic=True)
        self.assertIn('tool_use content block with name and input', anthropic)
        self.assertNotIn('assistant tool_calls', anthropic)
        unavailable = server.protocol_feedback(resp, [])
        self.assertNotIn('Resubmit the intended tool', unavailable)

    def test_protocol_feedback_preserves_parse_error_and_code_json_format(self):
        resp = {'assistant': {'content': '<tool_call>{"name":'}}
        feedback = server.protocol_feedback(resp, self.tools)
        self.assertIn('Validation error:', feedback)
        self.assertNotIn('Resubmit the intended tool', feedback)
        code = server.protocol_feedback(resp, self.tools, code_json=True)
        self.assertIn('parameters at the TOP LEVEL', code)
        self.assertNotIn('native tool interface', code)
        self.assertNotIn('tool_calls entry', code)

    def test_json_protocol_profile_and_override(self):
        gw = mock.patch.object(server, 'SPEACHES_HOSTS', frozenset({'gateway.test'}))
        with gw, mock.patch.object(server, 'CODE_PROTOCOL', 'auto'):
            self.assertTrue(server.json_code_protocol('gateway.test'))
            self.assertFalse(server.json_code_protocol('another.example'))
        with mock.patch.object(server, 'CODE_PROTOCOL', 'json'):
            self.assertTrue(server.json_code_protocol('another.example'))
        with gw, mock.patch.object(server, 'CODE_PROTOCOL', 'tools'):
            self.assertFalse(server.json_code_protocol('gateway.test'))

    def test_code_history_preserves_requests_results_and_invalid_argument_evidence(self):
        history = [{'role': 'user', 'content': 'Keep this instruction.'},
                   {'role': 'assistant', 'tool_calls': [{'function': {
                       'name': 'code_read', 'arguments': '{bad'}}]},
                   {'role': 'tool', 'content': 'Original error or source text'}]
        converted = server.code_history(history)
        self.assertEqual(converted[0], history[0])
        self.assertEqual(json.loads(converted[1]['content'])['invalid_arguments'], '{bad')
        self.assertIn('Original error or source text', converted[2]['content'])

    def test_json_context_keeps_source_newlines_images_and_system_instructions(self):
        fake = fakes.FakeHTTPS()
        action = {'analysis': 'Read the source.', 'action': 'code_read', 'path': 'server.py',
                  'start': 1, 'end': 2}
        fake.push_json({'choices': [{'message': {'content': json.dumps(action)}}]})
        picture = {'type': 'image_url', 'image_url': {'url': 'data:image/png;base64,AA=='}}
        source = '1:abc|first\n2:def|second'
        history = [{'role': 'user', 'content': [{'type': 'text', 'text': 'Keep this request.'}, picture]},
                   {'role': 'tool', 'content': source}]
        with fake.patch(), mock.patch.object(server, 'SPEACHES_HOSTS', frozenset({'gateway.test'})):
            result = server.OpenAIBackend().call_code('Keep this system instruction.', history,
                self.tools, '', 'gateway.test', 'llm-default')
        payload = fake.requests[0]['payload']
        self.assertIn('Keep this system instruction.', payload['messages'][0]['content'])
        body = payload['messages'][1]['content']
        self.assertEqual(body[1:], [picture])
        self.assertIn(source, body[0]['text'])
        self.assertIn('Keep this request.', body[0]['text'])
        self.assertNotIn(picture['image_url']['url'], body[0]['text'])
        self.assertTrue(payload['enable_thinking'])
        self.assertTrue(payload['chat_template_kwargs']['enable_thinking'])
        self.assertEqual(result['tool_uses'][0]['input'], {'path': 'server.py', 'start': 1, 'end': 2})

    def test_recovers_a_whole_offered_code_call_only(self):
        raw = '<tool_call>' + json.dumps({'name': 'code_read', 'arguments': {'path': 'server.py'}})
        for text in (raw, raw + '</tool_call>'):
            calls = server.recover_code_call({'content': text}, self.tools)
            self.assertEqual(len(calls), 1)
            call = calls[0]
            self.assertEqual(call['function']['name'], 'code_read')
            self.assertEqual(json.loads(call['function']['arguments']), {'path': 'server.py'})
        for text in ('Example: ' + raw, '```' + raw + '```', raw + ' extra',
                     raw[:-1], '<tool_call>{"name":"code_read"}',
                     '<tool_call>{"name":"sh_run","arguments":{"cmd":"true"}}'):
            with self.subTest(text=text):
                self.assertIsNone(server.recover_code_call({'content': text}, self.tools))
        self.assertIsNone(server.recover_code_call({'content': raw}, []))
        self.assertIsNone(server.recover_code_call({'content': raw, 'tool_calls': [1]}, self.tools))


class FlatPatchTest(CodeCase):
    def proposal(self):
        return {'name': 'flat', 'title': 'Flat edit', 'path': 'static/app.js',
                'revision': server.text_sha('console.log(1);\n'),
                'start': server.line_anchor(1, 'console.log(1);'),
                'text': 'console.log(2);'}

    def test_flat_edit_uses_revision_validator_and_is_never_enabled(self):
        msg = self.proposal()
        patch = server.patch_put(msg | {'enabled': True}, 'agent')
        self.assertFalse(patch['enabled'])
        self.assertEqual(patch['files']['static/app.js']['text'], 'console.log(2);\n')
        before = server.load_patch('flat')
        (self.static / 'app.js').write_text('console.log(1);\n// concurrent edit\n')
        with self.assertRaisesRegex(ValueError, 'stale revision'):
            server.patch_put(msg | {'title': 'Must not save'}, 'agent')
        self.assertEqual(server.load_patch('flat'), before)

    def test_flat_edit_rejects_bare_lines_missing_revision_and_mixed_modes(self):
        for extra in ({'start': '1'}, {'revision': None}, {'edits': []},
                      {'line_edits': []}, {'files': {}}, {'client': 'alert(1)'}):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                server.patch_put(self.proposal() | extra, 'agent')
        self.assertEqual(server.all_patches(), [])

    def test_flat_range_and_insertion_preserve_surrounding_source(self):
        text = 'one\ntwo\nthree\n'
        (self.static / 'app.js').write_text(text)
        msg = self.proposal() | {'revision': server.text_sha(text),
            'start': server.line_anchor(2, 'two'), 'end': server.line_anchor(3, 'three'),
            'text': 'replacement'}
        p = server.patch_put(msg, 'agent')
        self.assertEqual(p['files']['static/app.js']['text'], 'one\nreplacement\n')
        msg.pop('end')
        p = server.patch_put(msg | {'op': 'insert_after'}, 'agent')
        self.assertEqual(p['files']['static/app.js']['text'], 'one\ntwo\nreplacement\nthree\n')


class HashlineTest(CodeCase):
    def snapshot(self, rel='static/app.js'):
        out = server.code_read(rel)
        revision = re.search(r'revision=([0-9a-f]{64})', out).group(1)
        anchors = dict((int(n), f'{n}:{h}') for n, h in
                       re.findall(r'^([0-9]+):([0-9a-f]{3})\|', out, re.M))
        return revision, anchors

    def propose(self, operations, rel='static/app.js', name='lines'):
        revision, anchors = self.snapshot(rel)
        edits = []
        for operation in operations:
            e = dict(operation)
            e['start'] = anchors[e['start']]
            if 'end' in e:
                e['end'] = anchors[e['end']]
            edits.append(e)
        return server.patch_put({'name': name, 'line_edits': [
            {'path': rel, 'revision': revision, 'edits': edits}]}, 'agent')

    def test_read_and_search_share_content_anchors_and_revision(self):
        text = 'function hello() {\n  return "world";\n}\n'
        (self.static / 'app.js').write_text(text)
        read = server.code_read('static/app.js', start=2, lines=1)
        search = server.code_search(['return'], 'static/app.js', context=0)
        self.assertEqual(source_rows(read), [(2, '  return "world";')])
        self.assertEqual(read.splitlines()[1], search.splitlines()[1])
        self.assertEqual(re.search('revision=([0-9a-f]+)', read).group(1),
                         re.search('revision=([0-9a-f]+)', search).group(1))
        # Content hashes ignore newline spelling but include indentation.
        self.assertEqual(server.line_anchor(2, '  return "world";\n'),
                         server.line_anchor(2, '  return "world";\r\n'))
        self.assertNotEqual(server.line_anchor(2, '  return "world";'),
                            server.line_anchor(2, 'return "world";'))

    def test_duplicate_lines_and_out_of_order_edits_use_original_positions(self):
        (self.static / 'app.js').write_text('same\nmiddle\nsame\nend\n')
        p = self.propose([
            {'op': 'replace', 'start': 3, 'text': 'changed'},
            {'op': 'replace', 'start': 1, 'text': 'first\nextra'},
        ])
        self.assertEqual(p['files']['static/app.js']['text'],
                         'first\nextra\nmiddle\nchanged\nend\n')
        self.assertFalse(p['enabled'])
        self.assertEqual(server.effective_text('static/app.js'), 'same\nmiddle\nsame\nend\n')

    def test_replace_range_delete_and_insert_at_file_boundaries(self):
        cases = [
            ([{'op': 'replace', 'start': 2, 'end': 3, 'text': 'new'}], 'a\nnew\nd\n'),
            ([{'op': 'replace', 'start': 2, 'end': 3, 'text': ''}], 'a\nd\n'),
            ([{'op': 'insert_before', 'start': 1, 'text': 'head'},
              {'op': 'insert_after', 'start': 4, 'text': 'tail'}], 'head\na\nb\nc\nd\ntail\n'),
            ([{'op': 'insert_after', 'start': 2, 'text': 'middle'}], 'a\nb\nmiddle\nc\nd\n'),
        ]
        for operations, expected in cases:
            with self.subTest(operations=operations):
                (self.static / 'app.js').write_text('a\nb\nc\nd\n')
                p = self.propose(operations)
                self.assertEqual(p['files']['static/app.js']['text'], expected)

    def test_empty_file_and_missing_final_newline(self):
        for source, operation, expected in (
            ('', {'op': 'insert_after', 'start': 0, 'text': 'hello'}, 'hello'),
            ('first', {'op': 'insert_after', 'start': 1, 'text': 'last'}, 'first\nlast'),
            ('first', {'op': 'replace', 'start': 1, 'text': 'fresh'}, 'fresh'),
            ('first', {'op': 'replace', 'start': 1, 'text': ''}, ''),
        ):
            with self.subTest(source=source, operation=operation):
                (self.static / 'app.js').write_text(source)
                self.assertEqual(self.propose([operation])['files']['static/app.js']['text'], expected)

    def test_enabled_overlay_and_crlf_are_preserved(self):
        self.put(name='base', enabled=True, files={'static/app.js': 'first\r\n  second\r\n'})
        p = self.propose([{'op': 'replace', 'start': 2, 'text': '  changed\n  more'}])
        self.assertEqual(p['files']['static/app.js']['text'], 'first\r\n  changed\r\n  more\r\n')
        p = self.propose([{'op': 'replace', 'start': 1, 'text': 'retry'}])
        self.assertEqual(p['files']['static/app.js']['text'], 'retry\r\n  second\r\n')

    def test_changed_range_interior_rejects_even_when_end_anchors_match(self):
        (self.static / 'app.js').write_text('start\nold\nend\n')
        revision, anchors = self.snapshot()
        (self.static / 'app.js').write_text('start\nchanged\nend\n')
        with self.assertRaisesRegex(ValueError, 'stale revision.*code_read'):
            self.put(name='stale', line_edits=[{'path': 'static/app.js',
                'revision': revision, 'edits': [{'op': 'replace', 'start': anchors[1],
                                                'end': anchors[3], 'text': 'replacement'}]}])
        self.assertIsNone(server.load_patch('stale'))

    def test_short_hash_collision_still_requires_the_original_revision(self):
        (self.static / 'app.js').write_text('value = 26\n')
        revision, anchors = self.snapshot()
        self.assertEqual(anchors[1], '1:1b8')
        (self.static / 'app.js').write_text('value = 36\n')
        self.assertEqual(self.snapshot()[1][1], anchors[1])
        with self.assertRaisesRegex(ValueError, 'stale revision'):
            self.put(name='collision', line_edits=[{'path': 'static/app.js',
                'revision': revision, 'edits': [
                    {'op': 'replace', 'start': anchors[1], 'text': 'wrong replacement'}]}])
        self.assertIsNone(server.load_patch('collision'))

    def test_invalid_and_overlapping_edits_reject_the_entire_proposal(self):
        (self.static / 'app.js').write_text('a\nb\nc\n')
        revision, anchors = self.snapshot()
        invalid = [
            [{'op': 'replace', 'start': '1:---', 'text': 'x'}],
            [{'op': 'replace', 'start': '999:abc', 'text': 'x'}],
            [{'op': 'replace', 'start': anchors[3], 'end': anchors[1], 'text': 'x'}],
            [{'op': 'insert_after', 'start': anchors[1], 'end': anchors[2], 'text': 'x'}],
            [{'op': 'replace', 'start': anchors[1], 'text': None}],
            [{'op': 'replace', 'start': anchors[1], 'end': anchors[2], 'text': 'x'},
             {'op': 'replace', 'start': anchors[2], 'text': 'y'}],
            [{'op': 'insert_after', 'start': anchors[1], 'text': 'x'},
             {'op': 'insert_before', 'start': anchors[2], 'text': 'y'}],
            [{'op': 'replace', 'start': anchors[2], 'text': 'x'},
             {'op': 'insert_after', 'start': anchors[1], 'text': 'y'}],
        ]
        for edits in invalid:
            with self.subTest(edits=edits), self.assertRaises(ValueError):
                self.put(name='bad', line_edits=[{'path': 'static/app.js',
                                               'revision': revision, 'edits': edits}])
        self.assertIsNone(server.load_patch('bad'))

    def test_multifile_failure_leaves_existing_live_patch_untouched(self):
        original = self.put(name='existing', enabled=True, client='return 1')
        revision, anchors = self.snapshot()
        with self.assertRaisesRegex(ValueError, 'stale revision'):
            server.patch_put({'name': 'existing', 'title': 'changed', 'line_edits': [
                {'path': 'static/app.js', 'revision': revision, 'edits': [
                    {'op': 'replace', 'start': anchors[1], 'text': 'changed'}]},
                {'path': 'static/index.html', 'revision': 'stale', 'edits': []},
            ]}, 'agent')
        self.assertEqual(server.load_patch('existing'), original)

    def test_same_path_cannot_mix_edit_formats_or_file_entries(self):
        revision, anchors = self.snapshot()
        group = {'path': 'static/app.js', 'revision': revision, 'edits': [
            {'op': 'replace', 'start': anchors[1], 'text': 'changed'}]}
        for extra in ({'files': {'static/app.js': 'whole'}},
                      {'edits': [{'path': 'static/app.js', 'old': '1', 'new': '2'}]},
                      {'line_edits': [group, group]}):
            with self.subTest(extra=extra), self.assertRaisesRegex(ValueError, 'one line_edits entry'):
                self.put(name='mixed', **({'line_edits': [group]} | extra))

    def test_line_edits_obey_the_editable_path_boundary(self):
        with self.assertRaisesRegex(ValueError, 'not an editable file'):
            self.put(name='outside', line_edits=[{'path': '/etc/passwd', 'revision': 'x',
                                                'edits': []}])


class OverlayTest(CodeCase):
    async def test_an_enabled_static_patch_is_served_and_a_disabled_one_is_not(self):
        async with PortalServer() as portal:
            ws, _ = await self.open_code(portal)
            await ws.send(json.dumps({
                't': 'patch_put', 'name': 'hello', 'title': 'Hello',
                'files': {'static/index.html': '<h1>patched</h1>\n'}, 'enabled': True}))
            await self.until(ws, 'code_ok')
            listing = await self.until(ws, 'patches')
            self.assertEqual(listing['live'], {'static/index.html': 'hello'})
            self.assertEqual((await http_get(portal.port, '/'))[1], b'<h1>patched</h1>\n')
            await ws.send(json.dumps({'t': 'patch_set', 'name': 'hello', 'enabled': False}))
            await self.until(ws, 'code_ok')
            self.assertEqual((await http_get(portal.port, '/'))[1], b'<h1>store</h1>\n')
            await ws.close()

    def test_a_stale_copy_is_reported_and_never_applied(self):
        self.put(name='old', files={'static/index.html': '<h1>old</h1>\n'}, enabled=True)
        self.assertEqual(server.effective_text('static/index.html'), '<h1>old</h1>\n')
        (self.static / 'index.html').write_text('<h1>new store</h1>\n')
        server.OVERLAY = None
        self.assertEqual(server.effective_text('static/index.html'), '<h1>new store</h1>\n')
        summary = server.patch_summary(server.load_patch('old'))
        self.assertEqual(summary['files'], {'static/index.html': 'stale'})

    def test_edits_apply_to_the_text_as_served_and_must_match_once(self):
        self.put(name='base', files={'server.py': '# store server.py\nVALUE = 2\n'}, enabled=True)
        p = self.put(name='edit', edits=[{'path': 'server.py', 'old': 'VALUE = 2', 'new': 'VALUE = 3'}])
        self.assertEqual(p['files']['server.py']['text'], '# store server.py\nVALUE = 3\n')
        self.assertTrue(p['restart'] if 'restart' in p else server.patch_summary(p)['restart'])
        with self.assertRaises(ValueError):
            self.put(name='bad', edits=[{'path': 'server.py', 'old': 'nope', 'new': 'x'}])
        with self.assertRaises(ValueError):
            self.put(name='bad', edits=[{'path': 'server.py', 'old': '\n', 'new': 'x'}])

    def test_reproposing_edits_starts_from_the_served_text_not_the_earlier_copy(self):
        # A model rebasing a patch files partial attempts under one name:
        # attempt one edits a region, attempt two's old strings still name
        # the file as code_read shows it. Seeding attempt two from attempt
        # one's copy makes those strings unfindable -- "found 0 times" on a
        # string sitting in plain sight -- so each proposal starts from the
        # served text and re-proposing replaces rather than compounds.
        self.put(name='rebase', edits=[
            {'path': 'server.py', 'old': 'VALUE = 1', 'new': 'VALUE = 2'}])
        p = self.put(name='rebase', edits=[
            {'path': 'server.py', 'old': '# store server.py', 'new': '# mine'},
            {'path': 'server.py', 'old': 'VALUE = 1', 'new': 'VALUE = 3'}])
        self.assertEqual(p['files']['server.py']['text'], '# mine\nVALUE = 3\n')

    def test_edits_in_one_message_apply_to_the_files_text_it_also_sets(self):
        p = self.put(name='combo',
                     files={'server.py': '# fresh\nVALUE = 9\n'},
                     edits=[{'path': 'server.py', 'old': 'VALUE = 9', 'new': 'VALUE = 10'}])
        self.assertEqual(p['files']['server.py']['text'], '# fresh\nVALUE = 10\n')

    def test_a_patch_needs_a_valid_name_and_some_content(self):
        with self.assertRaises(ValueError):
            self.put(name='Bad Name', client='1')
        with self.assertRaises(ValueError):
            self.put(name='empty')
        with self.assertRaises(ValueError):
            self.put(name='binary', files={'static/model.wasm': 'x'})

    def test_the_model_never_files_a_live_patch(self):
        self.put(name='mine', client='return () => {}', enabled=True)
        p = server.patch_put({'name': 'mine', 'client': 'changed', 'enabled': True}, 'agent')
        self.assertFalse(p['enabled'])
        self.assertEqual(p['by'], 'agent')


class ClientPatchTest(CodeCase):
    async def test_enabled_client_code_ships_with_the_page_and_moves_live(self):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'cp1')
            ws, _ = await self.open_code(portal)
            await ws.send(json.dumps({'t': 'patch_put', 'name': 'js', 'client': 'return 1',
                                      'enabled': True}))
            await self.until(ws, 'code_ok')
            status, body = await http_get(portal.port, '/patches.js')
            self.assertEqual(status, 200)
            self.assertIn(b'"name": "js"', body)
            self.assertIn(b'"js": "return 1"', body)
            moved = await self.until(chat, 'patch')
            self.assertEqual((moved['name'], moved['enabled'], moved['js']), ('js', True, 'return 1'))
            await ws.send(json.dumps({'t': 'patch_del', 'name': 'js'}))
            await self.until(ws, 'code_ok')
            gone = await self.until(chat, 'patch')
            self.assertEqual((gone['enabled'], gone['js']), (False, None))
            self.assertIn(b'= [];', (await http_get(portal.port, '/patches.js'))[1])
            await ws.close()
            await chat.close()


class SafeModeTest(CodeCase):
    """/safe-mode is the way back into a page a patch broke: a cookie under
    which this browser sees store copies and no client patches, while the
    server and every other browser keep the patches."""

    SAFE = {'Cookie': 'portal-safe=1'}

    async def test_safe_mode_sets_the_cookie_and_sends_the_browser_home(self):
        async with PortalServer() as portal:
            status, _ = await http_get(portal.port, '/safe-mode?room=x')
            hdrs = dict(http_get.headers)
            self.assertEqual(status, 302)
            self.assertEqual(hdrs['Location'], '/?room=x')
            self.assertTrue(hdrs['Set-Cookie'].startswith('portal-safe=1;'))
            status, _ = await http_get(portal.port, '/safe-mode/off')
            hdrs = dict(http_get.headers)
            self.assertEqual(status, 302)
            self.assertIn('Max-Age=0', hdrs['Set-Cookie'])

    async def test_the_cookie_hides_static_and_client_patches_for_that_browser(self):
        self.put(name='page', files={'static/index.html': '<h1>broken</h1>\n'},
                 client='return 1', enabled=True)
        async with PortalServer() as portal:
            self.assertEqual((await http_get(portal.port, '/'))[1], b'<h1>broken</h1>\n')
            self.assertEqual((await http_get(portal.port, '/', self.SAFE))[1], b'<h1>store</h1>\n')
            body = (await http_get(portal.port, '/patches.js', self.SAFE))[1]
            self.assertIn(b'= [];', body)
            self.assertIn(b'__PORTAL_SAFE = true', body)
            self.assertIn(b'"name": "page"', (await http_get(portal.port, '/patches.js'))[1])
        self.assertTrue(server.load_patch('page')['enabled'])


class RelaunchTest(CodeCase):
    def test_a_module_patch_relaunches_from_the_live_dir_under_a_boot_mark(self):
        self.put(name='srv', files={'server.py': '# patched\nVALUE = 9\n'}, enabled=True)
        with mock.patch.object(os, 'execve') as execve, \
                mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('PORTAL_PATCHED', None)
            server.relaunch_if_patched()
        self.assertTrue(execve.called)
        argv, env = execve.call_args[0][1], execve.call_args[0][2]
        self.assertEqual(argv[1], str(self.data / 'live' / 'server.py'))
        self.assertEqual(env['PORTAL_PATCHED'], '1')
        self.assertEqual(env['PORTAL_PATCHED_WITH'], 'srv')
        self.assertEqual(env['PORTAL_PRISTINE_DIR'], str(self.pristine))
        self.assertEqual((self.data / 'live' / 'server.py').read_text(), '# patched\nVALUE = 9\n')
        self.assertEqual((self.data / 'live' / 'tui.py').read_text(), '# store tui.py\nVALUE = 1\n')
        mark = json.loads((self.data / 'live' / server.BOOT_MARK).read_text())
        self.assertEqual(mark['patches'], ['srv'])

    def test_a_launch_that_never_came_up_switches_its_patches_off(self):
        self.put(name='srv', files={'server.py': 'raise SystemExit(1)\n'}, enabled=True)
        with mock.patch.object(os, 'execve'), mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('PORTAL_PATCHED', None)
            server.relaunch_if_patched()
        with mock.patch.object(os, 'execve') as execve, \
                mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('PORTAL_PATCHED', None)
            server.relaunch_if_patched()
        self.assertFalse(execve.called)
        p = server.load_patch('srv')
        self.assertFalse(p['enabled'])
        self.assertIn('did not come up', p['disabled_reason'])
        self.assertFalse((self.data / 'live' / server.BOOT_MARK).exists())

    def test_boot_ok_clears_the_mark_only_in_the_patched_process(self):
        (self.data / 'live').mkdir(parents=True)
        mark = self.data / 'live' / server.BOOT_MARK
        mark.write_text('{}')
        with mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('PORTAL_PATCHED', None)
            server.boot_ok()
            self.assertTrue(mark.exists())
        with mock.patch.dict(os.environ, {'PORTAL_PATCHED': '1'}):
            server.boot_ok()
        self.assertFalse(mark.exists())

    def test_nothing_relaunches_without_a_module_patch(self):
        self.put(name='page', files={'static/index.html': 'x'}, enabled=True)
        with mock.patch.object(os, 'execve') as execve, \
                mock.patch.dict(os.environ, {}, clear=False):
            os.environ.pop('PORTAL_PATCHED', None)
            server.relaunch_if_patched()
        self.assertFalse(execve.called)

    def test_restart_execs_the_store_copy_without_the_patched_marks(self):
        with mock.patch.object(os, 'execve') as execve, \
                mock.patch.dict(os.environ, {'PORTAL_PATCHED': '1', 'PORTAL_PATCHED_WITH': 'x'}):
            server.restart_server()
        argv, env = execve.call_args[0][1], execve.call_args[0][2]
        self.assertEqual(argv[1], str(self.pristine / 'server.py'))
        self.assertNotIn('PORTAL_PATCHED', env)
        self.assertEqual(env['PORTAL_PRISTINE_DIR'], str(self.pristine))


if __name__ == '__main__':
    unittest.main()
