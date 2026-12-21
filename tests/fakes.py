"""In-process doubles for everything portal talks to.

FakeHTTPS replaces http.client.HTTPSConnection, so the agent backends can be
driven with recorded SSE or JSON bodies without a socket. FakeSpeaches is a
real websocket server that speaks the OpenAI-Realtime events portal expects
from speaches. PortalServer runs portal's own ws_handler on a loopback port,
so the intent routing is exercised rather than bypassed.
"""

import asyncio
import base64
import contextlib
import http.client
import io
import json
import os
import sys
import unittest
from pathlib import Path
from unittest import mock

import websockets
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import server

FRAMES = json.loads(
    (Path(__file__).resolve().parent.parent / 'wire' / 'frames.json')
    .read_text())
OUTBOUND_FRAMES = frozenset(FRAMES['outbound'])
TURN_DONE = frozenset({'chat_final', 'chat_err', 'chat_cut'})
assert TURN_DONE <= OUTBOUND_FRAMES, (
    'TURN_DONE names a frame wire/frames.json does not declare')

class FakeResponse:
    def __init__(self, status, body):
        self.status = status
        self.reason = ''
        self._buf = io.BytesIO(body)

    def read(self):
        return self._buf.read()

    def readline(self):
        return self._buf.readline()

    def getheaders(self):
        return []

class FakeConnection:
    def __init__(self, fake, host):
        self.fake = fake
        self.host = host
        self.closes = 0

    def request(self, method, path, body=None, headers=None):
        raw = body.encode() if isinstance(body, str) else body
        try:
            payload = json.loads(raw.decode()) if raw else None
        except (UnicodeDecodeError, ValueError):
            payload = None
        self.fake.requests.append({
            'method': method, 'host': self.host, 'path': path,
            'payload': payload, 'body': raw,
            'headers': dict(headers or {}),
        })

    def getresponse(self):
        if not self.fake.queue:
            raise AssertionError('fake https: no scripted response left')
        status, body = self.fake.queue.pop(0)
        return FakeResponse(status, body)

    def close(self):
        self.closes += 1
        self.fake.closes += 1

def sse_body(frames, done=True):
    """Frames are dicts (wrapped as `data: <json>`) or raw lines passed through."""
    out = []
    for f in frames:
        if isinstance(f, str):
            out.append(f)
        else:
            out.append('data: ' + json.dumps(f))
            out.append('')
    if done:
        out.append('data: [DONE]')
        out.append('')
    return ('\n'.join(out) + '\n').encode()

class FakeHTTPS:
    _real = http.client.HTTPSConnection

    def __getattr__(self, name):
        return getattr(type(self)._real, name)

    def __init__(self):
        self.queue = []
        self.requests = []
        self.conns = []
        self.closes = 0

    def push_json(self, obj, status=200):
        self.queue.append((status, json.dumps(obj).encode()))
        return self

    def push_raw(self, body, status=200):
        self.queue.append((status, body if isinstance(body, bytes) else body.encode()))
        return self

    def push_sse(self, frames, status=200, done=True):
        return self.push_raw(sse_body(frames, done=done), status)

    def __call__(self, host, context=None, timeout=None, **kw):
        conn = FakeConnection(self, host)
        self.conns.append(conn)
        return conn

    def patch(self):
        return mock.patch('http.client.HTTPSConnection', self)

AGENT_ENV = dict(AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
                 AGENT_KEY='k', AGENT_STREAM=True)

class HttpCase(unittest.TestCase):
    """A faked HTTPS upstream and, when BACKEND is set, one backend."""
    BACKEND = None

    def setUp(self):
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        if self.BACKEND:
            self.backend = self.BACKEND()

class AgentCase(unittest.IsolatedAsyncioTestCase):
    """Fresh rooms, a faked LLM and the standard agent config; ENV adds to
    or overrides that config per suite."""
    ENV = {}

    async def asyncSetUp(self):
        reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = self.patch_env(**{**AGENT_ENV, **self.ENV})

    def patch_env(self, **kw):
        p = mock.patch.multiple(server, **kw)
        p.start()
        self.addCleanup(p.stop)
        return p

def reset_voices(case):
    server._VOICES_CACHE[:] = [0.0, []]
    case.addCleanup(lambda: server._VOICES_CACHE.__setitem__(
        slice(None), [0.0, []]))

@contextlib.asynccontextmanager
async def voice(**kw):
    """A FakeSpeaches and a PortalServer whose audio lane dials it."""
    async with FakeSpeaches(**kw) as speaches, PortalServer() as portal:
        with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
            yield speaches, portal

def text_stream(pieces, finish_reason='stop'):
    return ([openai_chunk({"role": "assistant", "content": ""})]
            + [openai_chunk({"content": p}) for p in pieces]
            + [openai_chunk({}, finish_reason=finish_reason)])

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

def tool_call_stream(name, args):
    return tool_stream([("call_w", name, args)])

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

def anthropic_text_stream(text):
    return anthropic_stream(text=text, stop='end_turn')

def kinds(frames):
    return [f.get('t') for f in frames]

def deltas(frames):
    return ''.join(f['text'] for f in frames if f.get('t') == 'chat_delta')

def final(frames):
    finals = [f for f in frames if f.get('t') == 'chat_final']
    assert len(finals) == 1, 'expected exactly one chat_final, got %d' % len(finals)
    return finals[0]['text']

def says(frames):
    return [f['text'] for f in frames if f.get('t') == 'say']

def spoken_texts(events):
    """What actually reached the synthesiser, in order (items and live/committed text streams)."""
    out = []
    stream = None
    def _matches(e):
        if stream is None:
            return False
        rid = e.get('response_id') or None
        return rid == stream['id'] if stream['id'] else rid is None
    for e in events:
        typ = e.get('type')
        if typ == 'conversation.item.create':
            out.append(e['item']['content'][0]['text'])
        elif typ == 'response.create':
            resp = e.get('response') or {}
            if resp.get('stream_text') is True:
                stream = {
                    'id': resp.get('response_id') or None,
                    'text': '',
                    'committed': resp.get('speculative') is not True,
                    'done': False,
                }
        elif typ == 'response.text.delta' and _matches(e):
            stream['text'] += e.get('delta') or ''
        elif typ == 'response.commit' and _matches(e):
            stream['committed'] = True
            if stream['done']:
                out.append(stream['text'])
                stream = None
        elif typ == 'response.text.done' and _matches(e):
            stream['done'] = True
            if stream['committed']:
                out.append(stream['text'])
                stream = None
        elif typ == 'response.cancel' and _matches(e):
            stream = None
    return out

def sans_tag(frame):
    """chat_final carries a per-attempt trajectory tag (a fresh uuid), so
    equality asserts strip it and pin everything that is deterministic."""
    f = dict(frame)
    f.pop("tag", None)
    f.pop("context", None)
    return f

REPLY = ["The build finished ", "in forty seconds. ", "Nothing else to report."]
WHOLE = ''.join(REPLY)

BRIDGE_TOOLS = [
    {"name": "read_file", "description": "read a file",
     "input_schema": {"type": "object", "properties": {
         "path": {"type": "string"}}}},
    {"name": "grep", "description": "search",
     "input_schema": {"type": "object", "properties": {
         "pattern": {"type": "string"},
         "path": {"type": "string"}}}},
]

WRITE_BRIDGE_TOOLS = [
    {"name": "write_file", "description": "write a file",
     "input_schema": {"type": "object", "properties": {
         "path": {"type": "string"},
         "content": {"type": "string"}}}},
    {"name": "edit_file", "description": "edit a file",
     "input_schema": {"type": "object", "properties": {
         "path": {"type": "string"},
         "old": {"type": "string"},
         "new": {"type": "string"}}}},
]

EXEC_BRIDGE_TOOLS = [
    {"name": "sh_run", "description": "run a shell command",
     "input_schema": {"type": "object", "properties": {
         "cmd": {"type": "string"},
         "timeout_s": {"type": "number"}}}},
    {"name": "tmux_list", "description": "list tmux panes",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "tmux_read", "description": "read a pane tail",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"},
         "lines": {"type": "number"}}}},
    {"name": "tmux_run", "description": "run in a pane and wait",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"},
         "cmd": {"type": "string"},
         "timeout_s": {"type": "number"}}}},
    {"name": "tmux_wait", "description": "wait for a pattern on a pane",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"},
         "marker": {"type": "string"},
         "timeout_s": {"type": "number"},
         "lines": {"type": "number"}}}},
    {"name": "tmux_send", "description": "send raw keys to a pane",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"},
         "keys": {"type": "string"}}}},
    {"name": "claude_list", "description": "list Claude Code panes",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "claude_ask", "description": "ask another Claude Code session",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"},
         "prompt": {"type": "string"},
         "timeout_s": {"type": "number"}}}},
    {"name": "agent_run", "description": "run a configured agent",
     "input_schema": {"type": "object", "properties": {
         "agent": {"type": "string"},
         "prompt": {"type": "string"},
         "timeout_s": {"type": "number"}}}},
]

def openai_chunk(delta=None, finish_reason=None, **extra):
    chunk = {'id': 'chatcmpl-fake', 'object': 'chat.completion.chunk',
             'choices': [{'index': 0, 'delta': delta or {},
                          'finish_reason': finish_reason}]}
    chunk.update(extra)
    return chunk

class FakeSpeaches:
    """Records every inbound event; optionally answers response.create with the
    verified nine-event bracket collapsed to its guaranteed created/done pair."""

    def __init__(self, auto_done=True, audio=b'', status='completed'):
        self.inbox = asyncio.Queue()
        self.events = []
        self.paths = []
        self.ws = None
        self.connected = asyncio.Event()
        self.disconnected = asyncio.Event()
        self.opens = 0
        self.closes = 0
        self.auto_done = auto_done
        self.audio = audio
        self.status = status
        self.seq = 0
        self._active_stream = None

    async def __aenter__(self):
        self._ctx = serve(self._handler, '127.0.0.1', 0)
        self._server = await self._ctx.__aenter__()
        self.port = self._server.sockets[0].getsockname()[1]
        self.url = 'ws://127.0.0.1:%d' % self.port
        return self

    async def __aexit__(self, *exc):
        await self._ctx.__aexit__(*exc)

    def _stream_matches(self, ev):
        if self._active_stream is None:
            return False
        rid = ev.get('response_id') or None
        if self._active_stream['has_client_id']:
            return rid == self._active_stream['id']
        return rid is None or rid == self._active_stream['id']

    async def _handler(self, ws):
        self.ws = ws
        self.opens += 1
        self.paths.append(ws.request.path)
        self.connected.set()
        try:
            async for message in ws:
                if isinstance(message, bytes):
                    continue
                ev = json.loads(message)
                self.events.append(ev)
                await self.inbox.put(ev)
                typ = ev.get('type')
                if typ == 'response.create':
                    resp = ev.get('response') or {}
                    client_id = resp.get('response_id') or None
                    if resp.get('stream_text') is True:
                        self.seq += 1
                        rid = client_id or ('resp_%d' % self.seq)
                        self._active_stream = {
                            'id': rid,
                            'has_client_id': client_id is not None,
                            'speculative': resp.get('speculative') is True,
                            'text': '',
                            'done': False,
                            'committed': resp.get('speculative') is not True,
                        }
                    elif self.auto_done:
                        await self.bracket(response_id=client_id)
                elif typ == 'response.text.delta' and self._stream_matches(ev):
                    self._active_stream['text'] += ev.get('delta') or ''
                elif typ == 'response.text.done' and self._stream_matches(ev):
                    self._active_stream['done'] = True
                    if self._active_stream['committed']:
                        rid = self._active_stream['id']
                        text = self._active_stream['text']
                        self._active_stream = None
                        if self.auto_done:
                            await self.bracket(transcript=text, response_id=rid)
                elif typ == 'response.commit' and self._stream_matches(ev):
                    self._active_stream['committed'] = True
                    if self._active_stream['done']:
                        rid = self._active_stream['id']
                        text = self._active_stream['text']
                        self._active_stream = None
                        if self.auto_done:
                            await self.bracket(transcript=text, response_id=rid)
                elif typ == 'response.cancel' and self._stream_matches(ev):
                    self._active_stream = None
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            self.closes += 1
            self.disconnected.set()

    async def send(self, obj):
        if (obj.get('type') == 'input_audio_buffer.speech_started'
                and self._active_stream is not None
                and self._active_stream['speculative']
                and not self._active_stream['committed']):
            self._active_stream = None
        await self.ws.send(json.dumps(obj))

    async def bracket(self, status=None, audio=None, transcript='spoken', response_id=None):
        """The full ten-event bracket speaches actually emits, in order.

        Portal reads four of these today. The other six are sent anyway so a
        change that starts keying on output item ids or content-part indices
        is tested against what the server sends, not against what portal
        happened to need when these fakes were written."""
        self.seq += 1
        rid = response_id or ('resp_%d' % self.seq)
        iid = 'item_out_%d' % self.seq
        pcm = self.audio if audio is None else audio
        await self.send({'type': 'response.created',
                         'response': {'id': rid, 'object': 'realtime.response',
                                      'status': 'in_progress'}})
        await self.send({'type': 'response.output_item.added',
                         'response_id': rid, 'output_index': 0,
                         'item': {'id': iid, 'type': 'message', 'role': 'assistant',
                                  'status': 'in_progress', 'content': []}})
        await self.send({'type': 'response.content_part.added',
                         'response_id': rid, 'item_id': iid,
                         'output_index': 0, 'content_index': 0,
                         'part': {'type': 'audio', 'transcript': ''}})
        await self.send({'type': 'response.output_audio_transcript.delta',
                         'response_id': rid, 'item_id': iid, 'delta': transcript})
        if pcm:
            await self.send({'type': 'response.output_audio.delta',
                             'response_id': rid, 'item_id': iid,
                             'delta': base64.b64encode(pcm).decode('ascii')})
        await self.send({'type': 'response.output_audio_transcript.done',
                         'response_id': rid, 'item_id': iid,
                         'transcript': transcript})
        await self.send({'type': 'response.output_audio.done',
                         'response_id': rid, 'item_id': iid})
        await self.send({'type': 'response.content_part.done',
                         'response_id': rid, 'item_id': iid,
                         'output_index': 0, 'content_index': 0,
                         'part': {'type': 'audio', 'transcript': transcript}})
        await self.send({'type': 'response.output_item.done',
                         'response_id': rid, 'output_index': 0,
                         'item': {'id': iid, 'type': 'message', 'role': 'assistant',
                                  'status': 'completed',
                                  'content': [{'type': 'audio', 'transcript': transcript}]}})
        await self.send({'type': 'response.done',
                         'response': {'id': rid,
                                      'status': status or self.status,
                                      'output': [{'id': iid}]}})

    async def take(self, timeout=3.0):
        return await asyncio.wait_for(self.inbox.get(), timeout)

    async def take_type(self, typ, timeout=3.0):
        while True:
            ev = await self.take(timeout)
            if ev.get('type') == typ:
                return ev

    async def quiet(self, delay=0.35):
        """Assert nothing else arrives for `delay`; returns the event that broke it."""
        try:
            return await asyncio.wait_for(self.inbox.get(), delay)
        except asyncio.TimeoutError:
            return None

class PortalServer:
    async def __aenter__(self):
        self._ctx = serve(server.ws_handler, '127.0.0.1', 0,
                          process_request=server.http_handler, ping_interval=None,
                          max_size=8 * 1024 * 1024)
        self._server = await self._ctx.__aenter__()
        self.port = self._server.sockets[0].getsockname()[1]
        self.url = 'ws://127.0.0.1:%d' % self.port
        return self

    async def __aexit__(self, *exc):
        await self._ctx.__aexit__(*exc)

    def connect(self, intent, room, **kw):
        return connect('%s/?intent=%s&room=%s' % (self.url, intent, room),
                       ping_interval=None, **kw)

async def recv_json(ws, timeout=3.0):
    while True:
        msg = await asyncio.wait_for(ws.recv(), timeout)
        if isinstance(msg, bytes):
            continue
        return json.loads(msg)

async def recv_binary(ws, timeout=3.0):
    while True:
        msg = await asyncio.wait_for(ws.recv(), timeout)
        if isinstance(msg, bytes):
            return msg

async def collect_until(ws, kind, timeout=5.0):
    """Every JSON frame up to and including the first with t == kind."""
    out = []
    while True:
        msg = await recv_json(ws, timeout)
        out.append(msg)
        if msg.get('t') == kind:
            return out

async def drain_for(ws, seconds=1.0):
    """Every JSON frame that arrives inside the window, arrival order intact."""
    out = []
    loop = asyncio.get_running_loop()
    deadline = loop.time() + seconds
    while True:
        left = deadline - loop.time()
        if left <= 0:
            return out
        try:
            msg = await asyncio.wait_for(ws.recv(), left)
        except asyncio.TimeoutError:
            return out
        if not isinstance(msg, bytes):
            out.append(json.loads(msg))

async def collect_until_any(ws, kinds, timeout=5.0):
    out = []
    while True:
        msg = await recv_json(ws, timeout)
        out.append(msg)
        if msg.get('t') in kinds:
            return out

async def chat_turn(case, chat, text):
    await chat.send(json.dumps({"t": "chat", "text": text}))
    frames = await collect_until_any(chat, TURN_DONE)
    case.assertNotIn('chat_err', kinds(frames))
    return frames

async def finish_turn(chat, *socks):
    frames = await collect_until_any(chat, TURN_DONE)
    for ws in (*socks, chat):
        await ws.close()
    return frames

def tool_results(frames, name):
    """The tool_result frames one named tool produced, in arrival order."""
    return [f for f in frames if f.get('t') == 'tool_result'
            and f.get('name') == name]

def disk_bytes(dirpath):
    """Every byte under a store's directory, db sidecars included, so a
    plaintext leak in the WAL is caught too."""
    blobs = b''
    for name in sorted(os.listdir(dirpath)):
        with open(os.path.join(dirpath, name), 'rb') as f:
            blobs += f.read()
    return blobs

async def eventually(check, timeout=3.0):
    """Bounded poll for a fire-and-forget side effect: the first truthy
    value check() returns, else whatever it returns once the timeout is
    spent -- the caller's assertion then names the failure."""
    deadline = asyncio.get_running_loop().time() + timeout
    while True:
        got = check()
        if got or asyncio.get_running_loop().time() > deadline:
            return got
        await asyncio.sleep(0.02)

async def attach_bridge(portal, room, chat_ws, tools=None, write=False,
                        caps=None):
    """Bridge socket past its hello, confirmed on the chat socket."""
    bridge = await portal.connect('bridge', room)
    hello = {"t": "hello", "root": "/srv/project", "write": write,
             "tools": tools if tools is not None else BRIDGE_TOOLS}
    if caps is not None:
        hello["caps"] = caps
    await bridge.send(json.dumps(hello))
    while True:
        msg = await recv_json(chat_ws)
        if msg.get('t') == 'bridge' and msg.get('connected'):
            assert msg['root'] == '/srv/project', msg
            assert msg['write'] is write, msg
            return bridge

async def serve_tool_calls(bridge, count, reply='file contents'):
    seen = []
    for _ in range(count):
        call = await recv_json(bridge, timeout=5.0)
        seen.append(call)
        await bridge.send(json.dumps({"t": "tool_result", "id": call["id"],
                                      "content": reply}))
    return seen

async def open_chat(portal, room):
    """Chat socket past its two greeting frames, so the Room exists."""
    ws = await portal.connect('realtime', room)
    await recv_json(ws)
    await recv_json(ws)
    return ws

def reset_rooms():
    server.ROOMS.clear()
