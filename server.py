#!/usr/bin/env python3
"""
Single-port server: HTTP static files + reverse proxy + WebSocket audio.

Browser streams raw PCM int16 over WebSocket.
Server calls Whisper + LLM (same network = fast), sends results back.
"""

import http
import http.client
import json
import os
import ssl
import struct
import threading
import asyncio
import time
import io
import mimetypes
from pathlib import Path

import websockets
from websockets.asyncio.server import serve
from urllib.parse import urlparse, parse_qs

HOST = os.environ.get('PORTAL_HOST', '0.0.0.0')
PORT = int(os.environ.get('PORTAL_PORT', '8080'))
UPSTREAM_HOSTS = [h.strip() for h in os.environ.get(
    'PORTAL_UPSTREAM', '').split(',') if h.strip()]
STATIC_DIR = Path(os.environ.get('PORTAL_STATIC_DIR',
                                 str(Path(__file__).parent / 'static')))

TLS_INSECURE = os.environ.get('PORTAL_TLS_INSECURE') == '1'

SSL_CTX = ssl.create_default_context()
if TLS_INSECURE:
    SSL_CTX.check_hostname = False
    SSL_CTX.verify_mode = ssl.CERT_NONE

AGENT_API = os.environ.get('PORTAL_AGENT_API', 'anthropic').lower()
AGENT_HOST = (os.environ.get('PORTAL_AGENT_HOST')
              or os.environ.get('PORTAL_ANTHROPIC_HOST')
              or ('api.anthropic.com' if AGENT_API == 'anthropic' else 'api.openai.com'))
AGENT_KEY = os.environ.get('PORTAL_AGENT_KEY') or os.environ.get('ANTHROPIC_API_KEY', '')
AGENT_MODEL = os.environ.get('PORTAL_AGENT_MODEL',
                             'claude-opus-5' if AGENT_API == 'anthropic' else 'gpt-4o')
AGENT_MAX_TOKENS = int(os.environ.get('PORTAL_AGENT_MAX_TOKENS', '16000'))
AGENT_SYSTEM = os.environ.get('PORTAL_AGENT_SYSTEM', (
    "You are a helpful assistant in a voice-and-text chat. Replies may be "
    "read on a phone, so lead with the answer and keep responses short. "
    "When a console bridge is connected you have file tools; use them when "
    "the question depends on the user's files rather than guessing."))
SPEACHES_URL = os.environ.get('PORTAL_SPEACHES_URL', '')
STT_MODEL = os.environ.get('PORTAL_STT_MODEL', 'Systran/faster-whisper-small')
AGENT_SSL_CTX = SSL_CTX

def build_multipart(fields, files):
    boundary = f'----Boundary{int(time.time()*1000)}'
    body = io.BytesIO()
    for key, value in fields.items():
        body.write(f'--{boundary}\r\n'.encode())
        body.write(f'Content-Disposition: form-data; name="{key}"\r\n\r\n'.encode())
        body.write(f'{value}\r\n'.encode())
    for key, (filename, data, ctype) in files.items():
        body.write(f'--{boundary}\r\n'.encode())
        body.write(f'Content-Disposition: form-data; name="{key}"; filename="{filename}"\r\n'.encode())
        body.write(f'Content-Type: {ctype}\r\n\r\n'.encode())
        body.write(data)
        body.write(b'\r\n')
    body.write(f'--{boundary}--\r\n'.encode())
    return body.getvalue(), f'multipart/form-data; boundary={boundary}'

def pcm_to_wav(pcm_bytes, rate=16000):
    n = len(pcm_bytes)
    hdr = struct.pack('<4sI4s4sIHHIIHH4sI',
        b'RIFF', 36 + n, b'WAVE', b'fmt ', 16, 1, 1, rate, rate * 2, 2, 16, b'data', n)
    return hdr + pcm_bytes

def upstream(method, path, body=None, headers=None, retries=1):
    """HTTPS request with fallback hosts. Tries each host in UPSTREAM_HOSTS
    up to (retries+1) times on transient gateway errors (502/503/504) or
    connection-level failures, then moves to the next host."""
    if not UPSTREAM_HOSTS:
        return (503, b'no STT/LLM upstream configured: set PORTAL_UPSTREAM', {})
    last = (0, b'', {})
    for host in UPSTREAM_HOSTS:
        for attempt in range(retries + 1):
            try:
                conn = http.client.HTTPSConnection(host, context=SSL_CTX, timeout=60)
                try:
                    conn.request(method, path, body=body, headers=headers or {})
                    resp = conn.getresponse()
                    data = resp.read()
                    status = resp.status
                    resp_headers = {k: v for k, v in resp.getheaders()}
                finally:
                    conn.close()
            except Exception as e:
                status, data, resp_headers = 502, f"conn: {e}".encode(), {}
            last = (status, data, resp_headers)
            if status not in (502, 503, 504):
                return last
            if attempt < retries:
                time.sleep(0.4 * (attempt + 1))
        print(f"\033[33m[UPSTREAM]\033[0m {host} failing ({last[0]}), falling back...")
    return last

def whisper(wav_bytes, model, prompt=None):
    fields = {'model': model, 'response_format': 'verbose_json'}
    if prompt:
        fields['prompt'] = prompt
    body, ct = build_multipart(fields, {'file': ('audio.wav', wav_bytes, 'audio/wav')})
    status, data, _ = upstream('POST', '/v1/audio/transcriptions', body,
        {'Content-Type': ct, 'Content-Length': str(len(body))})
    if status != 200:
        raise Exception(f"Whisper {status}: {data[:200]}")
    return json.loads(data).get('text', '')

DEFAULT_LLM_PROMPT = "You are a transcription cleanup assistant. Fix grammar, punctuation, formatting. Keep meaning the same. Remove filler words. Output only cleaned text."

def llm_cleanup(text, context, model, system_prompt=None):
    msgs = [
        {"role": "system", "content": system_prompt or DEFAULT_LLM_PROMPT},
        {"role": "user", "content": f"Clean up this transcript segment:\n\n{text}"
         + (f"\n\nPrior context (do NOT include):\n{context[-500:]}" if context else "")}
    ]
    body = json.dumps({"model": model, "messages": msgs, "max_tokens": 2048}).encode()
    status, data, _ = upstream('POST', '/v1/chat/completions', body,
        {'Content-Type': 'application/json', 'Content-Length': str(len(body))})
    if status != 200:
        raise Exception(f"LLM {status}: {data[:200]}")
    return json.loads(data)['choices'][0]['message']['content']

class Session:
    def __init__(self, ws, loop):
        self.ws = ws
        self.loop = loop
        self.rate = 16000
        self.pcm = bytearray()
        self.locked = ""
        self.locked_n = 0
        self.raw_locked = ""
        self.pending = ""
        self.pending_n = 0
        self.fast = ""
        self.alive = False
        self.fast_model = "whisper"
        self.quality_model = "Systran/faster-whisper-large-v3"
        self.llm_model = "llm-default"
        self.llm_prompt = DEFAULT_LLM_PROMPT
        self._lock = threading.Lock()
        self._processing = threading.Lock()
        self.gen = 0

    def add(self, data):
        with self._lock:
            self.pcm.extend(data)

    def _send(self, obj):
        asyncio.run_coroutine_threadsafe(self.ws.send(json.dumps(obj)), self.loop)

    def state(self):
        self._send({"t": "state", "locked": self.locked,
                     "raw": self.raw_locked,
                     "pending": self.pending, "fast": self.fast,
                     "sec": len(self.pcm) / 2 / self.rate})

    def log(self, src, evt, detail, ms=None):
        self._send({"t": "log", "src": src, "evt": evt, "d": detail, "ms": ms})

    def _fast_inner(self, min_samples=None):
        """Run one fast preview pass. Caller must already hold _processing."""
        if min_samples is None:
            min_samples = self.rate
        with self._lock:
            skip = (self.locked_n + self.pending_n) * 2
            chunk = bytes(self.pcm[skip:])
        if len(chunk) < min_samples * 2:
            if self.fast:
                self.fast = ""
                self.state()
            return
        prompt = (self.locked + " " + self.pending).strip() or None
        gen0 = self.gen
        t0 = time.time()
        try:
            result = whisper(pcm_to_wav(chunk, self.rate), self.fast_model, prompt)
            if gen0 != self.gen:
                return
            self.fast = result
            self.log('fast', 'ok', result, int((time.time()-t0)*1000))
            self.state()
        except Exception as e:
            self.log('fast', 'err', str(e), int((time.time()-t0)*1000))

    def do_fast(self):
        if not self._processing.acquire(blocking=False):
            return
        try:
            self._fast_inner()
        finally:
            self._processing.release()

    def do_quality(self, flush=False):
        with self._lock:
            skip = (self.locked_n + self.pending_n) * 2
            chunk = bytes(self.pcm[skip:])
        if not flush:
            margin = self.rate * 2 * 5
            if len(chunk) > margin:
                chunk = chunk[:-margin]
            else:
                return
        if len(chunk) < self.rate * 2:
            return
        whisper_chunk = chunk
        if flush:
            pad_samples = self.rate // 2
            whisper_chunk = chunk + b'\x00' * (pad_samples * 2)
        prompt = (self.locked + " " + self.pending).strip() or None
        gen0 = self.gen
        t0 = time.time()
        self.log('quality', 'send', f'{len(chunk)/2/self.rate:.1f}s new')
        try:
            result = whisper(pcm_to_wav(whisper_chunk, self.rate), self.quality_model, prompt)
            if gen0 != self.gen:
                self.log('quality', 'drop', 'cleared mid-flight')
                return
            self.pending += (" " if self.pending else "") + result
            self.pending_n += len(chunk) // 2
            self.fast = ""
            self.log('quality', 'ok', result, int((time.time()-t0)*1000))
            self.state()
        except Exception as e:
            self.log('quality', 'err', str(e), int((time.time()-t0)*1000))

    def do_llm(self):
        if not self.pending.strip():
            return
        raw_chunk = self.pending.strip()
        self.raw_locked += (" " if self.raw_locked else "") + raw_chunk
        gen0 = self.gen
        t0 = time.time()
        self.log('llm', 'send', f'{len(self.pending)} chars')
        try:
            cleaned = llm_cleanup(self.pending, self.locked, self.llm_model, self.llm_prompt)
            if gen0 != self.gen:
                self.log('llm', 'drop', 'cleared mid-flight')
                return
            self.locked += (" " if self.locked else "") + cleaned
            self.locked_n += self.pending_n
            self.pending = ""
            self.pending_n = 0
            self.fast = ""
            self.log('llm', 'ok', cleaned, int((time.time()-t0)*1000))
            self.state()
        except Exception as e:
            if gen0 != self.gen:
                return
            self.log('llm', 'err', str(e), int((time.time()-t0)*1000))
            self.locked += (" " if self.locked else "") + raw_chunk
            self.locked_n += self.pending_n
            self.pending = ""
            self.pending_n = 0
            self.fast = ""
            self.state()

    def start(self, cfg, locked=''):
        self.fast_model = "whisper"
        self.quality_model = cfg.get('quality_model', self.quality_model)
        self.llm_model = cfg.get('llm_model', self.llm_model)
        prompt = (cfg.get('llm_prompt') or '').strip()
        self.llm_prompt = prompt or DEFAULT_LLM_PROMPT
        if locked:
            self.locked = locked
            self.raw_locked = locked
            self.locked_n = 0
        self.alive = True
        self.log('system', 'start', 'Server processing started')

        def fast_loop():
            while self.alive:
                time.sleep(2)
                if self.alive: self.do_fast()

        def quality_loop():
            time.sleep(10)
            if not self.alive: return
            with self._processing:
                self.do_quality()
                self.do_llm()
                self._fast_inner()
            while self.alive:
                time.sleep(20)
                if not self.alive: return
                with self._processing:
                    self.do_quality()
                    self.do_llm()
                    self._fast_inner()

        threading.Thread(target=fast_loop, daemon=True).start()
        threading.Thread(target=quality_loop, daemon=True).start()

    def summarize(self, text, model=None):
        model = model or self.llm_model or "llm-default"
        text = (text or "").strip()
        if not text:
            self._send({"t": "summary", "err": "empty"})
            return
        msgs = [
            {"role": "system", "content": "You are a summarization assistant. Produce a very brief one-sentence summary (max 120 characters) of the following transcript. Output only the summary text, no preface."},
            {"role": "user", "content": text[:8000]},
        ]
        body = json.dumps({"model": model, "messages": msgs, "max_tokens": 120}).encode()
        t0 = time.time()
        try:
            status, data, _ = upstream('POST', '/v1/chat/completions', body,
                {'Content-Type': 'application/json', 'Content-Length': str(len(body))})
            if status != 200:
                self._send({"t": "summary", "err": f"llm {status}"})
                self.log('llm', 'err', f'summary {status}', int((time.time()-t0)*1000))
                return
            summary = json.loads(data)['choices'][0]['message']['content'].strip()
            self._send({"t": "summary", "s": summary})
            self.log('llm', 'ok', f'summary: {summary}', int((time.time()-t0)*1000))
        except Exception as e:
            self._send({"t": "summary", "err": str(e)})
            self.log('llm', 'err', f'summary: {e}', int((time.time()-t0)*1000))

    def clear(self):
        """Reset transcript state without stopping the session. Worker loops
        keep running; in-flight whisper/llm results are discarded via gen check."""
        with self._lock:
            self.pcm = bytearray()
            self.gen += 1
        self.locked = ""
        self.locked_n = 0
        self.raw_locked = ""
        self.pending = ""
        self.pending_n = 0
        self.fast = ""
        self.state()
        self.log('system', 'clear', 'Reset')

    def stop(self):
        self.alive = False
        time.sleep(0.3)
        with self._processing:
            before_p, before_l = self.pending_n, self.locked_n
            self.do_quality(flush=True)
            self.do_llm()
            if self.pending_n > before_p or self.locked_n > before_l:
                self.fast = ""
            else:
                self._fast_inner(min_samples=int(self.rate * 0.3))
        self.state()
        self.log('system', 'stop', 'Done')
        self._send({"t": "stopped"})

class Room:
    def __init__(self, name):
        self.name = name
        self.clients = set()
        self.bridge = None
        self.tools = []
        self.pending = {}
        self.history = []
        self.turn_lock = asyncio.Lock()
        self.agent_api = AGENT_API
        self.agent_host = AGENT_HOST
        self.agent_model = AGENT_MODEL
        self.agent_key = AGENT_KEY

    def config_status(self):
        return {"t": "config_ok", "api": self.agent_api, "host": self.agent_host,
                "model": self.agent_model, "hasKey": bool(self.agent_key)}

ROOMS = {}

def get_room(name):
    return ROOMS.setdefault(name, Room(name))

def _post_json(host, path, payload, headers):
    """Blocking HTTPS POST returning parsed JSON (run in an executor)."""
    body = json.dumps(payload).encode()
    conn = http.client.HTTPSConnection(host, context=AGENT_SSL_CTX, timeout=120)
    try:
        h = {'Content-Type': 'application/json', 'Content-Length': str(len(body))}
        h.update(headers)
        conn.request('POST', path, body=body, headers=h)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
    finally:
        conn.close()
    if status != 200:
        raise Exception(f"{host}{path} {status}: {data[:300].decode('utf-8', 'replace')}")
    return json.loads(data)

class AnthropicBackend:
    def tools(self, bridge_tools):
        return bridge_tools

    def call(self, system, history, tools, key, host, model):
        payload = {"model": model, "max_tokens": AGENT_MAX_TOKENS,
                   "system": system, "messages": history}
        if tools:
            payload["tools"] = tools
        resp = _post_json(host, '/v1/messages', payload,
                          {'x-api-key': key, 'anthropic-version': '2023-06-01'})
        content = resp.get("content", [])
        stop_reason = resp.get("stop_reason")
        tool_uses = [{"id": b["id"], "name": b["name"], "input": b.get("input", {})}
                     for b in content
                     if isinstance(b, dict) and b.get("type") == "tool_use"]
        text = " ".join(b.get("text", "") for b in content
                        if isinstance(b, dict) and b.get("type") == "text").strip()
        stop = ("tool_use" if stop_reason == "tool_use"
                else "refusal" if stop_reason == "refusal" else "end")
        return {"stop": stop, "text": text, "tool_uses": tool_uses,
                "assistant": {"role": "assistant", "content": content}}

    def results_to_messages(self, results):
        blocks = []
        for tid, content, is_error in results:
            b = {"type": "tool_result", "tool_use_id": tid, "content": content}
            if is_error:
                b["is_error"] = True
            blocks.append(b)
        return [{"role": "user", "content": blocks}]

class OpenAIBackend:
    def tools(self, bridge_tools):
        return [{"type": "function", "function": {
            "name": t["name"], "description": t.get("description", ""),
            "parameters": t.get("input_schema", {"type": "object", "properties": {}}),
        }} for t in bridge_tools]

    def call(self, system, history, tools, key, host, model):
        messages = [{"role": "system", "content": system}] + history
        payload = {"model": model, "max_tokens": AGENT_MAX_TOKENS,
                   "messages": messages}
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "auto"
        headers = {'Authorization': 'Bearer ' + key} if key else {}
        resp = _post_json(host, '/v1/chat/completions', payload, headers)
        choice = resp["choices"][0]
        msg = choice["message"]
        tool_uses = []
        for tc in msg.get("tool_calls") or []:
            fn = tc.get("function", {})
            try:
                args = json.loads(fn.get("arguments") or "{}")
            except ValueError:
                args = {}
            tool_uses.append({"id": tc["id"], "name": fn.get("name"), "input": args})
        stop = "tool_use" if tool_uses else "end"
        assistant = {"role": "assistant", "content": msg.get("content") or ""}
        if msg.get("tool_calls"):
            assistant["tool_calls"] = msg["tool_calls"]
        return {"stop": stop, "text": (msg.get("content") or "").strip(),
                "tool_uses": tool_uses, "assistant": assistant}

    def results_to_messages(self, results):
        return [{"role": "tool", "tool_call_id": tid, "content": content}
                for tid, content, is_error in results]

BACKENDS = {'openai': OpenAIBackend(), 'anthropic': AnthropicBackend()}
AGENT_BACKEND = BACKENDS.get(AGENT_API, BACKENDS['anthropic'])

async def room_broadcast(room, obj):
    data = json.dumps(obj)
    for ws in list(room.clients):
        try:
            await ws.send(data)
        except Exception:
            room.clients.discard(ws)

def bridge_status_msg(room):
    return {"t": "bridge", "connected": room.bridge is not None,
            "tools": [t.get("name") for t in room.tools]}

async def call_bridge_tool(room, block, timeout=60):
    """Forward one tool_use block to the bridge; returns {content, is_error?}."""
    if not room.bridge:
        return {"content": "No console bridge connected -- file access unavailable.",
                "is_error": True}
    fut = asyncio.get_running_loop().create_future()
    room.pending[block["id"]] = fut
    try:
        await room.bridge.send(json.dumps({
            "t": "tool_call", "id": block["id"],
            "name": block["name"], "input": block.get("input", {}),
        }))
        return await asyncio.wait_for(fut, timeout)
    except asyncio.TimeoutError:
        return {"content": f"Tool {block['name']} timed out.", "is_error": True}
    except Exception as e:
        return {"content": f"Tool {block['name']} failed: {e}", "is_error": True}
    finally:
        room.pending.pop(block["id"], None)

async def agent_turn(room, text):
    """One user turn: LLM call, tool loop via the bridge, final text."""
    loop = asyncio.get_running_loop()
    backend = BACKENDS.get(room.agent_api, AGENT_BACKEND)
    async with room.turn_lock:
        room.history.append({"role": "user", "content": text})
        del room.history[:-40]
        await room_broadcast(room, {"t": "chat_start"})
        try:
            tools = backend.tools(room.tools) if (room.bridge and room.tools) else None
            for _ in range(8):
                resp = await loop.run_in_executor(
                    None, backend.call, AGENT_SYSTEM, room.history, tools,
                    room.agent_key, room.agent_host, room.agent_model)
                room.history.append(resp["assistant"])
                if resp["stop"] == "refusal":
                    await room_broadcast(room, {"t": "chat_final",
                        "text": "(request declined by safety filters)"})
                    return
                if resp["stop"] != "tool_use":
                    await room_broadcast(room, {"t": "chat_final", "text": resp["text"]})
                    return
                results = []
                for tu in resp["tool_uses"]:
                    await room_broadcast(room, {"t": "tool", "name": tu["name"],
                                                "input": tu["input"]})
                    r = await call_bridge_tool(room, tu)
                    results.append((tu["id"], str(r.get("content", ""))[:100000],
                                    bool(r.get("is_error"))))
                room.history.extend(backend.results_to_messages(results))
            await room_broadcast(room, {"t": "chat_final",
                "text": "(stopped: tool-call limit reached)"})
        except Exception as e:
            print(f"\033[33m[AGENT]\033[0m {room.name}: {e}")
            await room_broadcast(room, {"t": "chat_err", "e": str(e)})

async def chat_client_handler(ws, room):
    room.clients.add(ws)
    await ws.send(json.dumps(bridge_status_msg(room)))
    await ws.send(json.dumps(room.config_status()))
    try:
        async for message in ws:
            if isinstance(message, bytes):
                continue
            try:
                msg = json.loads(message)
            except ValueError:
                continue
            if msg.get("t") == "chat":
                text = (msg.get("text") or "").strip()
                if text:
                    asyncio.create_task(agent_turn(room, text))
            elif msg.get("t") == "reset":
                room.history.clear()
                await ws.send(json.dumps({"t": "reset_ok"}))
            elif msg.get("t") == "config":
                api = (msg.get("api") or "").strip().lower()
                room.agent_api = api if api in BACKENDS else AGENT_API
                room.agent_host = (msg.get("host") or "").strip() or AGENT_HOST
                room.agent_model = (msg.get("model") or "").strip() or AGENT_MODEL
                if "key" in msg:
                    room.agent_key = (msg.get("key") or "").strip() or AGENT_KEY
                await room_broadcast(room, room.config_status())
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        room.clients.discard(ws)

async def bridge_handler(ws, room):
    print(f"\033[33m[BRIDGE]\033[0m connected to room '{room.name}'")
    if room.bridge is not None:
        try:
            await room.bridge.close()
        except Exception:
            pass
    room.bridge = ws
    try:
        async for message in ws:
            if isinstance(message, bytes):
                continue
            try:
                msg = json.loads(message)
            except ValueError:
                continue
            if msg.get("t") == "hello":
                tools = msg.get("tools", [])
                room.tools = [t for t in tools if isinstance(t, dict)
                              and t.get("name") and t.get("input_schema")]
                await room_broadcast(room, bridge_status_msg(room))
            elif msg.get("t") == "tool_result":
                fut = room.pending.get(msg.get("id"))
                if fut and not fut.done():
                    fut.set_result({"content": msg.get("content", ""),
                                    "is_error": bool(msg.get("is_error"))})
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if room.bridge is ws:
            room.bridge = None
            room.tools = []
            for fut in room.pending.values():
                if not fut.done():
                    fut.set_result({"content": "Console bridge disconnected.",
                                    "is_error": True})
            await room_broadcast(room, bridge_status_msg(room))
        print(f"\033[33m[BRIDGE]\033[0m room '{room.name}' disconnected")

async def http_handler(connection, request):
    """Called by websockets for every request. Return Response to handle as HTTP, or None to proceed as WebSocket."""
    if request.headers.get("Upgrade", "").lower() == "websocket":
        return None

    path = request.path.split('?', 1)[0]
    if path == '/':
        path = '/index.html'

    if path == '/_health':
        headers = websockets.datastructures.Headers([
            ('Content-Type', 'text/plain'),
            ('Content-Length', '2'),
            ('Cache-Control', 'no-store'),
            ('Access-Control-Allow-Origin', '*'),
        ])
        return websockets.http11.Response(200, "OK", headers, b"ok")

    if path == '/portal-defaults.js':
        defaults = {"url": SPEACHES_URL, "model": STT_MODEL,
                    "agentApi": AGENT_API, "agentHost": AGENT_HOST,
                    "agentModel": AGENT_MODEL, "hasKey": bool(AGENT_KEY)}
        js = ("window.__PORTAL_DEFAULTS = " + json.dumps(defaults) + ";").encode()
        headers = websockets.datastructures.Headers([
            ('Content-Type', 'application/javascript'),
            ('Content-Length', str(len(js))),
            ('Cache-Control', 'no-store'),
            ('Access-Control-Allow-Origin', '*'),
        ])
        return websockets.http11.Response(200, "OK", headers, js)

    root = STATIC_DIR.resolve()
    file_path = (root / path.lstrip('/')).resolve()

    if not file_path.is_relative_to(root):
        return websockets.http11.Response(403, "Forbidden", websockets.datastructures.Headers(), b"Forbidden")

    if not file_path.is_file():
        return websockets.http11.Response(404, "Not Found", websockets.datastructures.Headers(), b"Not Found")

    content_type, _ = mimetypes.guess_type(str(file_path))
    content_type = content_type or 'application/octet-stream'
    body = file_path.read_bytes()

    headers = websockets.datastructures.Headers([
        ('Content-Type', content_type),
        ('Content-Length', str(len(body))),
        ('Access-Control-Allow-Origin', '*'),
    ])
    print(f"[STATIC] {path} ({content_type}, {len(body)} bytes)")
    return websockets.http11.Response(200, "OK", headers, body)

async def ws_handler(websocket):
    path = websocket.request.path if websocket.request else '/'
    q = parse_qs(urlparse(path).query)
    intent = (q.get('intent') or [''])[0]
    room_name = (q.get('room') or ['default'])[0]
    if intent == 'realtime':
        await chat_client_handler(websocket, get_room(room_name))
        return
    if intent == 'bridge':
        await bridge_handler(websocket, get_room(room_name))
        return

    print(f"\033[33m[WS]\033[0m Session connected from {websocket.remote_address}")
    session = Session(websocket, asyncio.get_running_loop())
    try:
        async for message in websocket:
            if isinstance(message, bytes):
                session.add(message)
            else:
                msg = json.loads(message)
                print(f"\033[33m[WS]\033[0m Command: {msg.get('t')}")
                if msg.get('t') == 'start':
                    session.start(msg.get('cfg', {}), msg.get('locked', ''))
                elif msg.get('t') == 'stop':
                    await asyncio.get_running_loop().run_in_executor(None, session.stop)
                elif msg.get('t') == 'clear':
                    session.clear()
                elif msg.get('t') == 'summarize':
                    text = msg.get('text', '')
                    model = msg.get('cfg', {}).get('llm_model')
                    await asyncio.get_running_loop().run_in_executor(
                        None, session.summarize, text, model)
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"\033[33m[WS]\033[0m Error: {e}")
        import traceback; traceback.print_exc()
    finally:
        session.alive = False
        print(f"\033[33m[WS]\033[0m Session ended")

async def main():
    async with serve(
        ws_handler,
        HOST,
        PORT,
        process_request=http_handler,
    ):
        print(f"Serving on http://{HOST}:{PORT}")
        print(f"WebSocket on ws://localhost:{PORT}")
        print(f"Static files from {STATIC_DIR}")
        print(f"STT/LLM via {' -> '.join(UPSTREAM_HOSTS)}" if UPSTREAM_HOSTS
              else "\033[33mSTT/LLM upstream unset\033[0m -- set PORTAL_UPSTREAM to enable dictation")
        print(f"Agent chat via {AGENT_HOST} [{AGENT_API}] ({AGENT_MODEL})"
              + ("" if AGENT_KEY else " -- no API key set"))
        print()
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
