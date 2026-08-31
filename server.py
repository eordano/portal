#!/usr/bin/env python3
"""
Single-port server: HTTP static files + reverse proxy + WebSocket audio.

Browser streams raw PCM int16 over WebSocket.
Server calls Whisper + LLM (same network = fast), sends results back.
"""

import base64
import hashlib
import hmac
import html
import http
import http.client
import ipaddress
import json
import os
import re
import socket
import ssl
import struct
import threading
import asyncio
import time
import io
import math
import mimetypes
import urllib.error
import urllib.request
import uuid
from datetime import datetime, timedelta
from pathlib import Path

import websockets
from websockets.asyncio.client import connect as ws_connect
from websockets.asyncio.server import serve
from urllib.parse import urlparse, parse_qs, quote, urljoin

import trajectory

HOST = os.environ.get('PORTAL_HOST', '0.0.0.0')
PORT = int(os.environ.get('PORTAL_PORT', '8080'))
UPSTREAM_HOSTS = [h.strip() for h in os.environ.get(
    'PORTAL_UPSTREAM', '').split(',') if h.strip()]
STATIC_DIR = Path(os.environ.get('PORTAL_STATIC_DIR',
                                 str(Path(__file__).parent / 'static')))

# A browser attaches Origin to every WebSocket handshake it opens, and the
# same-origin policy does NOT apply to WebSockets: without this check any page
# the reader visits can open a socket to a portal their browser can reach and
# drive whatever a room offers -- the tools lane on the bridge's own default
# room name, or the admin lane, which a page on the reader's machine reaches
# as a genuine loopback peer. An Origin naming this server's own Host is the
# app itself; anything else must be named here. A handshake with no Origin at
# all is not a browser (connect.mjs, portal_mcp.py, tui.py) and is left alone:
# nothing it could do is stopped by a header only browsers are obliged to send.
ALLOWED_ORIGINS = frozenset(
    o.strip().lower().rstrip('/') for o in os.environ.get(
        'PORTAL_ALLOWED_ORIGINS', '').split(',') if o.strip())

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

PRESET_APIS = ('openai', 'anthropic')

def parse_presets(raw):
    """Server-defined agent presets out of PORTAL_PRESETS: a JSON array of
    {name, api, host, model} objects. They carry no key, ever -- selecting
    one goes through the ordinary t:config message, where the host allowlist
    and key scoping rule -- and anything else an entry carries is stripped
    here, so a credential mistakenly pasted into the env can never ride out
    to a browser. A malformed document or entry is logged and dropped rather
    than fatal: a typo in one preset should not take the server down."""
    if not (raw or '').strip():
        return []
    try:
        doc = json.loads(raw)
    except ValueError as e:
        print(f"\033[33m[PRESETS]\033[0m PORTAL_PRESETS is not JSON: {e}")
        return []
    if not isinstance(doc, list):
        print(f"\033[33m[PRESETS]\033[0m PORTAL_PRESETS must be a JSON "
              f"array, got {type(doc).__name__}")
        return []
    out = []
    for entry in doc:
        fields = ({k: str(entry.get(k) or '').strip()
                   for k in ('name', 'api', 'host', 'model')}
                  if isinstance(entry, dict) else {})
        if fields:
            fields['api'] = fields['api'].lower()
        if not fields or not all(fields.values()) \
                or fields['api'] not in PRESET_APIS:
            print(f"\033[33m[PRESETS]\033[0m dropping preset {entry!r}")
            continue
        out.append(fields)
    return out

PRESETS = parse_presets(os.environ.get('PORTAL_PRESETS', ''))

def allowed_hosts(presets):
    """A preset the server itself advertises must be selectable, so preset
    hosts join the allowlist by construction -- they come from the same
    operator-owned env as PORTAL_AGENT_ALLOWED_HOSTS."""
    return frozenset(
        [AGENT_HOST]
        + [p["host"] for p in presets]
        + [h.strip() for h in os.environ.get(
            'PORTAL_AGENT_ALLOWED_HOSTS', '').split(',') if h.strip()])

AGENT_ALLOWED_HOSTS = allowed_hosts(PRESETS)
AGENT_MAX_TOKENS = int(os.environ.get('PORTAL_AGENT_MAX_TOKENS', '16000'))
AGENT_SYSTEM = os.environ.get('PORTAL_AGENT_SYSTEM', (
    "You are a helpful assistant in a voice-and-text chat. Replies may be "
    "read on a phone, so lead with the answer and keep responses short."))
AGENT_TOOL_STEPS = int(os.environ.get('PORTAL_AGENT_TOOL_STEPS', '8'))
META_ON = os.environ.get('PORTAL_META', '1') != '0'
META_STEPS = int(os.environ.get('PORTAL_META_STEPS', '50'))
TOOL_HISTORY_BYTES = int(os.environ.get('PORTAL_TOOL_HISTORY_BYTES', '200000'))
AGENT_RETRIES = int(os.environ.get('PORTAL_AGENT_RETRIES', '2'))
AGENT_RETRY_DELAY = float(os.environ.get('PORTAL_AGENT_RETRY_DELAY', '0.8'))
# How long a turn will sit through an upstream that is still loading, and how
# often it re-asks while it does. Sized for a large checkpoint coming off
# disk, not for a failure: nothing is retried here, the server simply has not
# opened yet.
AGENT_WARMUP_WAIT = float(os.environ.get('PORTAL_AGENT_WARMUP_WAIT', '180'))
AGENT_WARMUP_POLL = float(os.environ.get('PORTAL_AGENT_WARMUP_POLL', '5'))
AGENT_STREAM = os.environ.get('PORTAL_AGENT_STREAM', '1') != '0'
# Whether a turn asks the model to think before it answers. The client
# toggles the intent; the spelling on the wire is the server's, because it
# differs by backend and by model generation. A budget here selects the
# pre-4.6 Anthropic form, which current models reject; left at 0 the request
# asks for adaptive thinking instead.
AGENT_THINK = os.environ.get('PORTAL_AGENT_THINKING', 'off').lower() == 'on'
AGENT_THINK_BUDGET = int(os.environ.get('PORTAL_AGENT_THINK_BUDGET', '0'))
SPEACHES_URL = os.environ.get('PORTAL_SPEACHES_URL', '')
STT_MODEL = os.environ.get('PORTAL_STT_MODEL', 'deepdml/faster-whisper-large-v3-turbo-ct2')
AGENT_SSL_CTX = SSL_CTX

def to_ws_origin(url):
    """Reduce any speaches URL to a bare ws origin, so a caller may append its
    own path. PORTAL_SPEACHES_URL usually carries /v1/realtime?intent=... for
    the browser; appending to that produced a doubled path that never dialled."""
    u = (url or '').strip()
    if not u:
        return ''
    if u.startswith('https://'):
        u = 'wss://' + u[len('https://'):]
    elif u.startswith('http://'):
        u = 'ws://' + u[len('http://'):]
    scheme, sep, rest = u.partition('://')
    if not sep:
        return u.rstrip('/').split('/', 1)[0].split('?', 1)[0]
    host = rest.split('/', 1)[0].split('?', 1)[0]
    return f'{scheme}://{host}' if host else ''

def to_http_target(url):
    """(tls, host) for the audio upstream's HTTP side, derived from the same
    URL the realtime lane dials, else None when no upstream is configured."""
    u = (url or '').strip()
    if u.startswith('wss://'):
        u = 'https://' + u[len('wss://'):]
    elif u.startswith('ws://'):
        u = 'http://' + u[len('ws://'):]
    scheme, sep, rest = u.partition('://')
    if not sep:
        scheme, rest = 'https', u
    host = rest.split('/', 1)[0].split('?', 1)[0]
    return (scheme != 'http', host) if host else None

SPEACHES_WS = to_ws_origin(os.environ.get('PORTAL_SPEACHES_WS') or SPEACHES_URL)
SPEAK_TIMEOUT = float(os.environ.get('PORTAL_SPEAK_TIMEOUT', '120'))
SPEAK_MIN_CHARS = int(os.environ.get('PORTAL_SPEAK_MIN_CHARS', '40'))
# The opening chunk is what decides how long the reader waits for the reply to
# start speaking, so it is cut as short as a sentence allows.
SPEAK_FIRST_CHARS = int(os.environ.get('PORTAL_SPEAK_FIRST_CHARS', '12'))

IMAGE_MEDIA_TYPES = {'image/jpeg', 'image/png', 'image/webp', 'image/gif'}
MAX_IMAGE_BYTES = int(os.environ.get('PORTAL_MAX_IMAGE_BYTES', str(4 * 1024 * 1024)))
MAX_IMAGES_PER_TURN = int(os.environ.get('PORTAL_MAX_IMAGES', '12'))
# 'image' sends the capture as a native image part; 'ocr' sends only the text
# read out of it. Which one is right is a property of the upstream, not of the
# picture: llm.example.org answers image parts through its own OCR bridge (its
# chat engine gates native vision on ModelFamily::Gemma4E4b), so there 'ocr'
# costs a fraction of the tokens for the same answer, while api.anthropic.com
# genuinely sees the image and 'ocr' would throw the picture away.
CAPTURE_MODES = ('image', 'ocr')
CAPTURE_MODE_DEFAULT = os.environ.get('PORTAL_CAPTURE_MODE', 'image')
OCR_BACKEND = os.environ.get('PORTAL_OCR_BACKEND', '')
# The /ocr-read lane uploads whole document pages, not chat thumbnails, so it
# gets its own ceiling; pages arrive as chunked binary ws frames well under
# the 8 MB frame cap.
OCR_STREAM_MAX_BYTES = int(os.environ.get('PORTAL_OCR_STREAM_MAX_BYTES', str(64 * 1024 * 1024)))
OCR_STREAM_BACKENDS = ('tesseract', 'deepseek', 'dots', 'got')
OCR_STREAM_MODES = ('plain', 'markdown', 'layout', 'layout-only')
# How many natively-sent captures stay re-readable by the ocr meta tool.
# RAM only, never the trajectory store: a picture is transient context, not
# part of the recorded conversation.
RECENT_IMAGES_MAX = 4

# Unset PORTAL_DATA_DIR means no store: the trajectory tools are not offered
# and nothing is ever written to disk.
DATA_DIR = os.environ.get('PORTAL_DATA_DIR', '')
TRAJECTORY = trajectory.Store(DATA_DIR) if DATA_DIR else None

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
    """HTTP(S) request with fallback hosts. Tries each host in UPSTREAM_HOSTS
    up to (retries+1) times on transient gateway errors (502/503/504) or
    connection-level failures, then moves to the next host."""
    if not UPSTREAM_HOSTS:
        return (503, b'no STT/LLM upstream configured: set PORTAL_UPSTREAM', {})
    last = (0, b'', {})
    for host in UPSTREAM_HOSTS:
        # An http:// prefix selects plaintext -- the shape of a same-machine
        # speaches -- while a bare host keeps HTTPS, where hosted APIs live.
        tls, netloc = _split_host(host)
        for attempt in range(retries + 1):
            try:
                conn = (http.client.HTTPSConnection(netloc, context=SSL_CTX, timeout=60)
                        if tls else http.client.HTTPConnection(netloc, timeout=60))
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

def parse_data_url(src):
    """(media_type, raw_bytes) for a browser capture this server will forward,
    else None. Only inline base64 data: URLs are accepted -- an http(s) or
    file: URL here would make the server fetch on the browser's behalf."""
    if not isinstance(src, str) or not src.startswith('data:'):
        return None
    head, sep, payload = src[len('data:'):].partition(',')
    if not sep or not head.endswith(';base64'):
        return None
    media_type = head[:-len(';base64')].split(';')[0].strip().lower()
    if media_type not in IMAGE_MEDIA_TYPES:
        return None
    try:
        raw = base64.b64decode(payload, validate=True)
    except ValueError:
        return None
    if not raw or len(raw) > MAX_IMAGE_BYTES:
        return None
    return media_type, raw

def collect_images(raw):
    """The captures a browser attached to one turn. A capture that cannot be
    forwarded is dropped rather than raised: a malformed thumbnail should cost
    the turn nothing, and the model still has the text the user typed."""
    if not isinstance(raw, list):
        return []
    out = []
    for src in raw[:MAX_IMAGES_PER_TURN]:
        parsed = parse_data_url(src)
        if parsed:
            out.append(parsed)
    return out

def ocr_image(media_type, raw):
    """Text read out of one capture by the upstream's /v1/ocr. Blocking, so
    call it off the event loop. format=text answers with a bare text body,
    not JSON."""
    ext = (mimetypes.guess_extension(media_type) or '.png').lstrip('.')
    fields = {'mode': 'plain', 'format': 'text'}
    if OCR_BACKEND:
        fields['backend'] = OCR_BACKEND
    body, ct = build_multipart(fields, {'file': (f'capture.{ext}', raw, media_type)})
    status, data, _ = upstream('POST', '/v1/ocr', body,
        {'Content-Type': ct, 'Content-Length': str(len(body))})
    if status != 200:
        raise Exception(f"OCR {status}: {data[:200]}")
    return data.decode('utf-8', 'replace').strip()

def ocr_stream_events(body, content_type):
    """Blocking POST of one page image to the upstream /v1/ocr/stream,
    yielding its parsed SSE data frames (run in an executor). Gateway-grade
    failures (502/503/504) fall through to the next UPSTREAM_HOSTS entry the
    same way upstream() does; any other non-200 raises with the body, which
    is not SSE."""
    if not UPSTREAM_HOSTS:
        raise Exception('no OCR upstream configured: set PORTAL_UPSTREAM')
    last_err = 'no OCR upstream reachable'
    for host in UPSTREAM_HOSTS:
        tls, netloc = _split_host(host)
        conn = (http.client.HTTPSConnection(netloc, context=SSL_CTX, timeout=600)
                if tls else http.client.HTTPConnection(netloc, timeout=600))
        try:
            try:
                conn.request('POST', '/v1/ocr/stream', body=body, headers={
                    'Content-Type': content_type,
                    'Content-Length': str(len(body)),
                    'Accept': 'text/event-stream'})
                resp = conn.getresponse()
            except Exception as e:
                last_err = f'{host}: conn: {e}'
                continue
            if resp.status in (502, 503, 504):
                last_err = (f'{host} {resp.status}: '
                            f"{resp.read()[:200].decode('utf-8', 'replace')}")
                continue
            if resp.status != 200:
                raise Exception(
                    f'OCR {resp.status}: '
                    f"{resp.read()[:300].decode('utf-8', 'replace')}")
            # Internal frame, swallowed by the ws relay: names the host that
            # actually served the run so a correction can record its basis.
            yield {'type': '_serving_host', 'host': host}
            while True:
                raw = resp.readline()
                if not raw:
                    return
                line = raw.decode('utf-8', 'replace').rstrip('\r\n')
                if not line or line.startswith(':'):
                    continue
                field, sep, value = line.partition(':')
                if field != 'data' or not sep:
                    continue
                if value.startswith(' '):
                    value = value[1:]
                if value == '[DONE]':
                    return
                try:
                    yield json.loads(value)
                except ValueError:
                    continue
        finally:
            conn.close()
    raise Exception(last_err)

def ocr_captures(images):
    """Every capture as one text block, in the order they were taken. A
    capture that reads as nothing is still announced: 'no text' is a fact the
    model should have, and silence would read as no capture at all."""
    parts = []
    for i, (media_type, raw) in enumerate(images, 1):
        try:
            text = ocr_image(media_type, raw)
        except Exception as e:
            print(f"\033[33m[OCR]\033[0m capture {i}: {e}")
            parts.append(f"[capture {i}: could not be read]")
            continue
        parts.append(f"[capture {i}, text read by OCR]\n{text}" if text
                     else f"[capture {i}: no text found in the image]")
    return "\n\n".join(parts)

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
        # Once only: the two worker loops exit on `alive`, which a second
        # start never clears, so a client that sends start twice leaves the
        # first pair running forever -- N starts on one socket, 2N threads
        # racing over the same transcript state.
        if self.alive:
            self.log('system', 'start', 'already running')
            return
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
        self.root = ""
        self.write = False
        self.caps = []
        self.pending = {}
        self.history = []
        self.turn_lock = asyncio.Lock()
        self.delta_lock = asyncio.Lock()
        self.audio = None
        self.audio_listen = False
        self.voice = None
        self.auto = True
        self.speak_on = True
        self.speak_first = True
        self.turn = {}
        self.meta_turn = False
        self.tts_voice = ''
        self.tts_rate = 1.0
        self.notes = ""
        self.recent_images = []
        self.speak_q = asyncio.Queue()
        self.speak_done = asyncio.Event()
        self.last_activity = time.time()
ROOMS = {}

# The event loop keeps only weak references to tasks; hold one here or a
# fire-and-forget turn can be garbage collected mid-flight.
TASKS = set()

def spawn(coro):
    task = asyncio.create_task(coro)
    TASKS.add(task)
    task.add_done_callback(TASKS.discard)
    return task

def default_agent_config():
    return {"api": AGENT_API, "host": AGENT_HOST,
            "model": AGENT_MODEL, "key": AGENT_KEY, "think": AGENT_THINK}

def config_status(agent):
    return {"t": "config_ok", "api": agent["api"], "host": agent["host"],
            "model": agent["model"], "hasKey": bool(agent["key"]),
            "think": bool(agent.get("think"))}

def get_room(name):
    room = ROOMS.get(name)
    if room is None:
        room = ROOMS[name] = Room(name)
        rearm_reminders(room)
        try:
            spawn(refresh_notes(room))
        except RuntimeError:
            pass
    return room

# Rooms are created on demand by name and nothing authenticates that name, so
# without a sweep anyone who can reach the port can mint permanent Room
# objects -- each holding a history, notes, recent captures and re-armed
# reminder timers. A room nobody is attached to and nothing is running in is
# not state worth keeping: the trajectory store already holds the durable
# half, and naming the room again rebuilds the rest.
ROOM_TTL = float(os.environ.get('PORTAL_ROOM_TTL', '3600'))
ROOM_SWEEP_EVERY = float(os.environ.get('PORTAL_ROOM_SWEEP_EVERY', '300'))

def idle_rooms(now=None):
    """The rooms a sweep may drop: nobody connected, no bridge, no audio
    lane, no turn running, and quiet for longer than the TTL."""
    now = time.time() if now is None else now
    return [name for name, room in ROOMS.items()
            if not room.clients and room.bridge is None and room.audio is None
            and not room.turn_lock.locked()
            and now - room.last_activity > ROOM_TTL]

async def sweep_rooms():
    while True:
        await asyncio.sleep(ROOM_SWEEP_EVERY)
        for name in idle_rooms():
            ROOMS.pop(name, None)

def _split_host(host, tls=True):
    """(tls, netloc) for a host that may carry an explicit scheme. A bare
    host keeps the caller's default -- HTTPS on the agent lane, where hosted
    APIs live -- while an http:// prefix selects plaintext, the shape of a
    same-machine upstream like the local speaches chat route."""
    if host.startswith('http://'):
        return False, host[len('http://'):].rstrip('/')
    if host.startswith('https://'):
        return True, host[len('https://'):].rstrip('/')
    return tls, host

def _agent_conn(host, timeout=120):
    tls, netloc = _split_host(host)
    if not tls:
        return http.client.HTTPConnection(netloc, timeout=timeout)
    return http.client.HTTPSConnection(netloc, context=AGENT_SSL_CTX,
                                       timeout=timeout)

def _post_json(host, path, payload, headers):
    """Blocking HTTPS POST returning parsed JSON (run in an executor)."""
    body = json.dumps(payload).encode()
    conn = _agent_conn(host)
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

def _get_json(host, path, headers, timeout=10, tls=True):
    """Blocking HTTPS GET returning parsed JSON (run in an executor)."""
    tls, host = _split_host(host, tls)
    cls = http.client.HTTPSConnection if tls else http.client.HTTPConnection
    kw = {'timeout': timeout}
    if tls:
        kw['context'] = AGENT_SSL_CTX
    conn = cls(host, **kw)
    try:
        conn.request('GET', path, headers=headers)
        resp = conn.getresponse()
        data = resp.read()
        status = resp.status
    finally:
        conn.close()
    if status != 200:
        raise Exception(f"{host}{path} {status}: {data[:300].decode('utf-8', 'replace')}")
    return json.loads(data)

VOICES_TTL = float(os.environ.get('PORTAL_VOICES_TTL', '300'))
_VOICES_CACHE = [0.0, []]
_VOICES_LOCK = asyncio.Lock()

def parse_voices(doc):
    """Voice ids out of whatever the audio upstream answered: a /v1/models
    listing whose TTS entries carry a voices array (what speaches sends),
    a bare {"voices": [...]}, or a bare list of ids."""
    if isinstance(doc, dict):
        doc = doc.get('data') or doc.get('voices') or doc.get('models') or []
    if not isinstance(doc, list):
        return []
    out = []
    for entry in doc:
        if isinstance(entry, str):
            out.append(entry)
        elif isinstance(entry, dict):
            out.extend(v for v in entry.get('voices') or []
                       if isinstance(v, str))
    seen = set()
    return [v for v in out if not (v in seen or seen.add(v))]

def list_voices():
    """Reply voices the audio upstream offers; blocking, run off the loop.
    A failed listing is a logged degradation, never an error to the client:
    the dropdown simply has nothing to offer. Failures and empty listings are
    cached too (briefly, for failures), so a dead upstream costs one timed-out
    probe per window instead of one per settings-sheet open."""
    now = time.time()
    if now < _VOICES_CACHE[0]:
        return _VOICES_CACHE[1]
    target = to_http_target(SPEACHES_URL or SPEACHES_WS)
    if not target:
        return []
    tls, host = target
    ttl = VOICES_TTL
    try:
        voices = parse_voices(_get_json(host, '/v1/models', {}, timeout=5, tls=tls))
    except Exception as e:
        print(f"\033[33m[VOICES]\033[0m {host}: {e}")
        voices, ttl = [], min(VOICES_TTL, 30.0)
    _VOICES_CACHE[0] = now + ttl
    _VOICES_CACHE[1] = voices
    return voices

async def voices_cached():
    """Concurrent cold-cache /voices requests share one upstream probe: the
    leader fills the cache under the lock, followers re-check it there and
    read what the leader wrote instead of dialling the upstream again."""
    if time.time() < _VOICES_CACHE[0]:
        return _VOICES_CACHE[1]
    async with _VOICES_LOCK:
        if time.time() < _VOICES_CACHE[0]:
            return _VOICES_CACHE[1]
        return await asyncio.get_running_loop().run_in_executor(
            None, list_voices)

def list_models(agent):
    """Model ids the agent config's host offers; blocking, run off the loop.
    Both api formats expose GET /v1/models as a data[].id listing, differing
    only in how the credential travels."""
    if agent["api"] == "anthropic":
        headers = {'x-api-key': agent["key"], 'anthropic-version': '2023-06-01'}
    else:
        headers = ({'Authorization': 'Bearer ' + agent["key"]}
                   if agent["key"] else {})
    doc = _get_json(agent["host"], '/v1/models', headers)
    data = doc.get('data') if isinstance(doc, dict) else doc
    if not isinstance(data, list):
        return []
    return [m['id'] for m in data
            if isinstance(m, dict) and isinstance(m.get('id'), str)]

def audio_model_rows(doc):
    """id and task per entry of an audio-upstream /v1/models listing -- the
    speaches shape, whose entries carry a task field (automatic-speech-
    recognition, text-to-speech, chat, ...) next to the OpenAI id/object/
    owned_by trio. Anything unshaped reads as absent."""
    data = doc.get('data') if isinstance(doc, dict) else doc
    if not isinstance(data, list):
        return []
    return [{"id": m['id'], "task": str(m.get('task') or '')}
            for m in data
            if isinstance(m, dict) and isinstance(m.get('id'), str)]

def list_audio_models():
    """What the audio upstream actually has loaded; blocking, run off the
    loop. No upstream or a dead one reads as an empty listing, never an
    error: server_status is a report, not a health check that can fail."""
    target = to_http_target(SPEACHES_URL or SPEACHES_WS)
    if not target:
        return []
    tls, host = target
    try:
        return audio_model_rows(_get_json(host, '/v1/models', {},
                                          timeout=5, tls=tls))
    except Exception as e:
        print(f"\033[33m[STATUS]\033[0m {host}: {e}")
        return []

def _post_sse(host, path, payload, headers):
    """Blocking HTTPS POST yielding parsed SSE data frames (run in an executor).
    Raises the same string _post_json does on a non-200, whose body is not SSE."""
    body = json.dumps(payload).encode()
    conn = _agent_conn(host)
    try:
        h = {'Content-Type': 'application/json', 'Content-Length': str(len(body)),
             'Accept': 'text/event-stream'}
        h.update(headers)
        conn.request('POST', path, body=body, headers=h)
        resp = conn.getresponse()
        if resp.status != 200:
            data = resp.read()
            raise Exception(
                f"{host}{path} {resp.status}: {data[:300].decode('utf-8', 'replace')}")
        while True:
            raw = resp.readline()
            if not raw:
                break
            line = raw.decode('utf-8', 'replace').rstrip('\r\n')
            if not line or line.startswith(':'):
                continue
            field, sep, value = line.partition(':')
            if field != 'data' or not sep:
                continue
            if value.startswith(' '):
                value = value[1:]
            if value == '[DONE]':
                break
            try:
                frame = json.loads(value)
            except ValueError:
                continue
            yield frame
    finally:
        conn.close()

def think_config():
    """How this deployment spells "think first" to an Anthropic host. The
    budget form is the pre-4.6 spelling and the current models reject it;
    the adaptive form needs display summarized, or a 4.7-and-later model
    streams thinking blocks whose text is empty. A budget has to leave the
    answer room inside max_tokens."""
    if AGENT_THINK_BUDGET:
        return {"type": "enabled",
                "budget_tokens": max(1024, min(AGENT_THINK_BUDGET,
                                               AGENT_MAX_TOKENS - 1024))}
    return {"type": "adaptive", "display": "summarized"}

class AnthropicBackend:
    def tools(self, bridge_tools):
        return bridge_tools

    def stream(self, host, payload, headers, on_delta, on_tool=None,
               on_think=None):
        """Reassemble an Anthropic SSE stream into a non-streaming response body.
        content_block_start is the only carrier of a tool_use id/name; the
        partial_json fragments of one block concatenate into a single JSON
        document parsed at content_block_stop. on_tool(key, name, args, done)
        sees the accumulating argument text of each tool_use block as it
        arrives, keyed per call so same-name calls stay distinct.
        on_think(index, piece) sees the reasoning as it is written, keyed on
        the block index so two thinking blocks of one message stay apart."""
        blocks = {}
        order = []
        stop_reason = None
        bad_json = {}
        for ev in _post_sse(host, '/v1/messages', payload, headers):
            typ = ev.get("type")
            if typ == "ping":
                continue
            if typ == "error":
                raise Exception(f"{host}/v1/messages stream: "
                                + json.dumps(ev.get("error") or ev)[:300])
            idx = ev.get("index", 0)
            if typ == "content_block_start":
                block = dict(ev.get("content_block") or {})
                btype = block.get("type")
                # Each block type is seeded with the field its own deltas
                # append to, and with nothing else: these blocks go back into
                # history verbatim, and a thinking block carrying a stray
                # empty text field is not a block the API will take back.
                if btype == "tool_use":
                    block["input"] = {}
                elif btype == "thinking":
                    block.setdefault("thinking", "")
                elif btype != "redacted_thinking":
                    block.setdefault("text", "")
                blocks[idx] = {"block": block, "json": ""}
                order.append(idx)
            elif typ == "content_block_delta":
                slot = blocks.get(idx)
                if not slot:
                    continue
                d = ev.get("delta") or {}
                dtype = d.get("type")
                if dtype == "text_delta":
                    piece = d.get("text") or ""
                    if piece:
                        slot["block"]["text"] = slot["block"].get("text", "") + piece
                        on_delta(piece)
                elif dtype == "input_json_delta":
                    slot["json"] += d.get("partial_json") or ""
                    if on_tool and slot["block"].get("type") == "tool_use":
                        on_tool(slot["block"].get("id") or idx,
                                slot["block"].get("name") or "?",
                                slot["json"], False)
                elif dtype == "thinking_delta":
                    piece = d.get("thinking") or ""
                    slot["block"]["thinking"] = (slot["block"].get("thinking", "")
                                                 + piece)
                    if on_think and piece:
                        on_think(idx, piece)
                elif dtype == "signature_delta":
                    slot["block"]["signature"] = (slot["block"].get("signature", "")
                                                  + (d.get("signature") or ""))
            elif typ == "content_block_stop":
                slot = blocks.get(idx)
                if slot and slot["block"].get("type") == "tool_use":
                    try:
                        slot["block"]["input"] = (json.loads(slot["json"])
                                                  if slot["json"].strip() else {})
                    except ValueError as e:
                        slot["block"]["input"] = {}
                        bad_json[slot["block"].get("id")] = \
                            f"{e}: {slot['json'][:200]}"
                    if on_tool:
                        on_tool(slot["block"].get("id") or idx,
                                slot["block"].get("name") or "?",
                                slot["json"], True)
            elif typ == "message_delta":
                stop_reason = (ev.get("delta") or {}).get("stop_reason") or stop_reason
        return {"content": [blocks[i]["block"] for i in order if i in blocks],
                "stop_reason": stop_reason, "_bad_json": bad_json}

    def user_content(self, text, images):
        """Images lead: Anthropic answers image-plus-question noticeably better
        when the question follows the picture it is about."""
        if not images:
            return text
        parts = [{"type": "image",
                  "source": {"type": "base64", "media_type": media_type,
                             "data": base64.b64encode(raw).decode('ascii')}}
                 for media_type, raw in images]
        if text:
            parts.append({"type": "text", "text": text})
        return parts

    def call(self, system, history, tools, key, host, model, on_delta=None,
             force_tool=False, on_tool=None, on_think=None, think=False,
             traj_tag=None):
        payload = {"model": model, "max_tokens": AGENT_MAX_TOKENS,
                   "system": system, "messages": history}
        if think:
            payload["thinking"] = think_config()
        if tools:
            payload["tools"] = tools
            # Thinking and a forced tool are mutually exclusive upstream: a
            # tool_choice of "any" is refused while thinking is on. The force
            # is an opening nudge, the thinking is what the reader asked for,
            # so the nudge is what gives way.
            if force_tool and not think:
                payload["tool_choice"] = {"type": "any"}
        headers = {'x-api-key': key, 'anthropic-version': '2023-06-01'}
        if traj_tag:
            headers['x-trajectory-tag'] = traj_tag
        if on_delta is None:
            resp = _post_json(host, '/v1/messages', payload, headers)
        else:
            payload["stream"] = True
            resp = self.stream(host, payload, headers, on_delta, on_tool,
                               on_think)
        content = resp.get("content", [])
        stop_reason = resp.get("stop_reason")
        bad_json = resp.get("_bad_json") or {}
        tool_uses = [{"id": b["id"], "name": b["name"], "input": b.get("input", {})}
                     for b in content
                     if isinstance(b, dict) and b.get("type") == "tool_use"]
        for tu in tool_uses:
            if tu["id"] in bad_json:
                tu["error"] = ("your tool call arguments were not valid "
                               "JSON: " + bad_json[tu["id"]])
        text = " ".join(b.get("text", "") for b in content
                        if isinstance(b, dict) and b.get("type") == "text").strip()
        thought = "\n\n".join(
            b["thinking"] for b in content
            if isinstance(b, dict) and b.get("type") == "thinking"
            and b.get("thinking")).strip()
        stop = ("tool_use" if stop_reason == "tool_use"
                else "refusal" if stop_reason == "refusal" else "end")
        return {"stop": stop, "text": text, "tool_uses": tool_uses,
                "thinking": thought,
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

    def stream(self, host, payload, headers, on_delta, on_tool=None,
               on_think=None):
        """Reassemble an OpenAI SSE stream into a choices[0].message body.
        Tool-call fragments are keyed on index, not id: id and function.name
        arrive only on the first fragment of each call, and function.arguments
        are string pieces that concatenate into one document. on_tool(key,
        name, args, done) sees each call's accumulating argument text, keyed
        per call so same-name calls stay distinct; done fires for every call
        once the stream ends, its only end-of-call marker."""
        content = ""
        reasoned = []
        calls = {}
        order = []
        for chunk in _post_sse(host, '/v1/chat/completions', payload, headers):
            if chunk.get("error"):
                raise Exception(f"{host}/v1/chat/completions stream: "
                                + json.dumps(chunk["error"])[:300])
            choices = chunk.get("choices") or []
            if not choices:
                continue
            delta = choices[0].get("delta") or {}
            # A reasoning model behind an OpenAI-shaped server puts its
            # thinking on a second field -- reasoning_content on vLLM, SGLang
            # and DeepSeek, reasoning elsewhere. Nothing is requested for it:
            # it arrives when the server has it to give.
            reason = delta.get("reasoning_content") or delta.get("reasoning")
            if reason and on_think:
                on_think(0, reason)
                reasoned.append(reason)
            piece = delta.get("content")
            if piece:
                content += piece
                on_delta(piece)
            for tc in delta.get("tool_calls") or []:
                idx = tc.get("index", 0)
                cur = calls.get(idx)
                if cur is None:
                    cur = {"id": "", "type": "function",
                           "function": {"name": "", "arguments": ""}}
                    calls[idx] = cur
                    order.append(idx)
                if tc.get("id"):
                    cur["id"] = tc["id"]
                if tc.get("type"):
                    cur["type"] = tc["type"]
                fn = tc.get("function") or {}
                if fn.get("name"):
                    cur["function"]["name"] = fn["name"]
                if fn.get("arguments"):
                    cur["function"]["arguments"] += fn["arguments"]
                if on_tool:
                    on_tool(cur["id"] or idx,
                            cur["function"]["name"] or "?",
                            cur["function"]["arguments"], False)
        if on_tool:
            for i in order:
                on_tool(calls[i]["id"] or i,
                        calls[i]["function"]["name"] or "?",
                        calls[i]["function"]["arguments"], True)
        msg = {"role": "assistant", "content": content or None}
        if reasoned:
            msg["reasoning_content"] = "".join(reasoned)
        if order:
            msg["tool_calls"] = [calls[i] for i in order]
        return msg

    def user_content(self, text, images):
        if not images:
            return text
        parts = [{"type": "text", "text": text}] if text else []
        parts.extend(
            {"type": "image_url",
             "image_url": {"url": f"data:{media_type};base64,"
                                  + base64.b64encode(raw).decode('ascii')}}
            for media_type, raw in images)
        return parts

    def call(self, system, history, tools, key, host, model, on_delta=None,
             force_tool=False, on_tool=None, on_think=None, think=False,
             traj_tag=None):
        messages = [{"role": "system", "content": system}] + history
        payload = {"model": model, "max_tokens": AGENT_MAX_TOKENS,
                   "messages": messages}
        if tools:
            payload["tools"] = tools
            payload["tool_choice"] = "required" if force_tool else "auto"
        headers = {'Authorization': 'Bearer ' + key} if key else {}
        if traj_tag:
            headers['x-trajectory-tag'] = traj_tag
        if on_delta is None:
            resp = _post_json(host, '/v1/chat/completions', payload, headers)
            msg = resp["choices"][0]["message"]
        else:
            payload["stream"] = True
            msg = self.stream(host, payload, headers, on_delta, on_tool,
                              on_think)
        tool_uses = []
        for tc in msg.get("tool_calls") or []:
            fn = tc.get("function", {})
            raw = fn.get("arguments") or ""
            tu = {"id": tc["id"], "name": fn.get("name"), "input": {}}
            try:
                tu["input"] = json.loads(raw) if raw.strip() else {}
            except ValueError as e:
                tu["error"] = ("your tool call arguments were not valid "
                               f"JSON: {e}: {raw[:200]}")
            tool_uses.append(tu)
        stop = "tool_use" if tool_uses else "end"
        assistant = {"role": "assistant", "content": msg.get("content") or ""}
        if msg.get("tool_calls"):
            assistant["tool_calls"] = msg["tool_calls"]
        # An OpenAI-shaped reasoning field is the model's own working, not
        # part of the turn it is answering: it goes to the reader and never
        # back into history, where the next request would be billed for it
        # and some servers reject it outright.
        return {"stop": stop, "text": (msg.get("content") or "").strip(),
                "tool_uses": tool_uses, "assistant": assistant,
                "thinking": str(msg.get("reasoning_content")
                                or msg.get("reasoning") or "").strip()}

    def results_to_messages(self, results):
        return [{"role": "tool", "tool_call_id": tid, "content": content}
                for tid, content, is_error in results]

# A reply can die halfway through a sentence: the model server OOMs on the
# draft model, the proxy in front of it falls over, the socket drops. All of
# those are worth one more attempt, and none of them are worth showing the
# reader as a raw litellm traceback.
TRANSIENT_SIGNS = (
    'out of memory', 'out_of_memory', 'overloaded', 'rate limit',
    'rate_limit', 'too many requests', 'timed out', 'timeout',
    'connection reset', 'connection refused', 'connection aborted',
    'broken pipe', 'temporarily unavailable', 'bad gateway',
    'service unavailable', 'gateway timeout', 'remotedisconnected',
    'incompleteread', 'apiconnectionerror', 'midstreamfallbackerror',
)
TRANSIENT_STATUS = re.compile(r'\b(408|409|425|429|500|502|503|504|529)\b')
EXPLAIN = (
    (('out of memory', 'out_of_memory'),
     'the model server ran out of GPU memory'),
    (('overloaded', 'rate limit', 'rate_limit', 'too many requests', '429'),
     'the model server is overloaded'),
    (('timed out', 'timeout', 'gateway timeout', '408', '504'),
     'the model server stopped responding'),
    (('connection reset', 'connection refused', 'connection aborted',
      'broken pipe', 'remotedisconnected', 'incompleteread'),
     'the connection to the model server dropped'),
)

def transient(err):
    """Whether one more attempt could plausibly answer where this one failed."""
    raw = str(err)
    low = raw.lower()
    return (any(sign in low for sign in TRANSIENT_SIGNS)
            or bool(TRANSIENT_STATUS.search(raw)))

# An upstream saying "I am up, but not ready yet" in its own words:
# speaches-plus binds its socket before it loads and answers 503
# model_load_in_progress until the weights are in, and the AI vhost turns a
# refused connection into 503 upstream_warming. Both mean wait, not fail --
# and a model server loading a 27B checkpoint takes long enough that the
# difference is the whole reader experience.
WARMING_SIGNS = ('model_load_in_progress', 'upstream_warming',
                 '"status": "starting"', '"status":"starting"')

def warming(err):
    low = str(err).lower()
    return any(sign in low for sign in WARMING_SIGNS)

def explain(err, attempts=0):
    """One sentence a reader can act on, with the upstream's own words kept at
    the end. What arrives otherwise is 'llm.example/v1/chat/completions stream:
    {"message": "litellm.MidStreamFallbackError: litellm.APIConnectionError:
    ... DriverError(CUDA_ERROR_OUT_OF_MEMORY' -- true, and unreadable."""
    raw = ' '.join(str(err).split())
    low = raw.lower()
    # Said before the EXPLAIN table, which would otherwise read a warming
    # server's 503 as "overloaded" -- the opposite advice, since the fix is to
    # wait rather than to back off or pick another model.
    if warming(raw):
        return ('the model server is starting up and loading its models; '
                f'this turn is waiting for it ({raw[:160]})')
    head = next((msg for signs, msg in EXPLAIN
                 if any(sign in low for sign in signs)), '')
    if not head:
        return raw[:300]
    tried = f' after {attempts} attempts' if attempts > 1 else ''
    return f'{head}{tried}. Try again, or pick another model in settings. ({raw[:200]})'

BACKENDS = {'openai': OpenAIBackend(), 'anthropic': AnthropicBackend()}
AGENT_BACKEND = BACKENDS.get(AGENT_API, BACKENDS['anthropic'])
READ_ONLY_BRIDGE_TOOLS = frozenset({'list_dir', 'read_file', 'read_bytes',
                                    'grep'})
WRITE_BRIDGE_TOOLS = frozenset({'write_file', 'edit_file'})
# Console-side power: the bridge only advertises these when its operator
# passed --shell/--tmux/--agents, and every call is ask-gated at the bridge
# (60s human approval window) before anything runs. The server's only job is
# to pass the names through and wait long enough for a human to answer.
EXEC_BRIDGE_TOOLS = frozenset({'sh_run', 'tmux_list', 'tmux_read',
                               'tmux_run', 'tmux_send', 'agent_run',
                               'claude_list', 'claude_ask'})
# 60s of human approval at the bridge + the bridge's largest default
# execution window (300s for tmux_run/agent_run/claude_ask) + slack. A call asking for
# a longer timeout_s (the bridge caps it at 600s) extends its own wait in
# call_bridge_tool instead of raising this floor for everyone.
EXEC_TOOL_TIMEOUT = 60 + 300 + 30
# The bridge TUI can promote ANY advertised tool to 'ask' at runtime, so
# even fs tools may block for the full 60s approval window before they run.
# Every bridge call therefore waits out that window plus slack; otherwise a
# late approval is discarded as a timeout and a bridge-side auto-deny (which
# fires at exactly 60s) misreports as 'timed out' instead of showing the
# human-did-not-approve text.
ASK_TOOL_TIMEOUT = 60 + 30

# The operator's tap. Room names are the only credential a portal has, so
# the admin surface must never be reachable remotely: only a loopback peer
# may open it, and it is read-only observation -- nothing received on it is
# acted upon (observation first, control later). It mirrors room_broadcast
# frames only, which are always JSON: PCM never travels through
# room_broadcast, so no audio can leak onto this lane by construction.
ADMIN_OBSERVERS = set()
ADMIN_SNAPSHOT_EVERY = float(os.environ.get('PORTAL_ADMIN_SNAPSHOT_EVERY',
                                            '3'))
# The peer check alone is not a boundary in the deployment this is written
# for: a reverse proxy terminating TLS on the same machine makes EVERY remote
# connection a loopback one, so the lane that mirrors every room's traffic
# would answer the whole internet while still passing admin_peer_ok. A token
# is what distinguishes the operator from whoever reached the vhost. Unset it
# stays loopback-only, which is the right default for a portal run by hand on
# a laptop and the wrong one for anything behind a proxy -- so the module sets
# it, and startup says so when it is missing.
ADMIN_TOKEN = os.environ.get('PORTAL_ADMIN_TOKEN', '')

def peer_host(ws):
    addr = getattr(ws, 'remote_address', None)
    return str(addr[0]) if isinstance(addr, tuple) and addr else ''

def admin_peer_ok(ws):
    try:
        return ipaddress.ip_address(
            peer_host(ws).partition('%')[0]).is_loopback
    except ValueError:
        return False

def admin_token_ok(token):
    """Constant-time, and only meaningful once a token is configured: with
    none set the lane rests on admin_peer_ok alone, as it always did."""
    if not ADMIN_TOKEN:
        return True
    return hmac.compare_digest(str(token or ''), ADMIN_TOKEN)

def rooms_snapshot():
    """What the operator sees per room, most recently active first."""
    rows = [{"name": room.name,
             "clients": len(room.clients),
             "bridge": room.caps if room.bridge is not None else None,
             "audio": room.audio is not None,
             "turn": "running" if room.turn_lock.locked() else "idle",
             "lastActivity": max(0, int(time.time() - room.last_activity)),
             "historyLen": len(room.history)}
            for room in ROOMS.values()]
    rows.sort(key=lambda r: r["lastActivity"])
    return {"t": "rooms", "rooms": rows}

async def admin_send(ws, data):
    """Fire-and-forget: a dead observer costs itself, never a room."""
    try:
        await ws.send(data)
    except Exception:
        ADMIN_OBSERVERS.discard(ws)

def admin_mirror(room, obj):
    if not ADMIN_OBSERVERS:
        return
    data = json.dumps({"t": "activity", "room": room.name, "frame": obj})
    for ws in list(ADMIN_OBSERVERS):
        spawn(admin_send(ws, data))

async def admin_handler(ws, token=''):
    """One observer: a rooms snapshot on connect and every few seconds --
    cheap enough that membership changes need no hooks of their own -- with
    every room_broadcast frame mirrored between them."""
    if not admin_peer_ok(ws):
        await ws.close(1008, "admin is loopback-only")
        return
    if not admin_token_ok(token):
        await ws.close(1008, "admin token required")
        return
    ADMIN_OBSERVERS.add(ws)
    ticker = None
    try:
        await ws.send(json.dumps(rooms_snapshot()))

        async def resend():
            while True:
                await asyncio.sleep(ADMIN_SNAPSHOT_EVERY)
                try:
                    await ws.send(json.dumps(rooms_snapshot()))
                except Exception:
                    return
        ticker = asyncio.create_task(resend())
        async for message in ws:
            # Read-only lane: whatever arrives -- chat, config, reset -- is
            # dropped on the floor, never routed anywhere.
            continue
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if ticker is not None:
            ticker.cancel()
        ADMIN_OBSERVERS.discard(ws)

async def room_broadcast(room, obj):
    room.last_activity = time.time()
    data = json.dumps(obj)
    for ws in list(room.clients):
        try:
            await ws.send(data)
        except Exception:
            room.clients.discard(ws)
    admin_mirror(room, obj)

def bridge_status_msg(room):
    return {"t": "bridge", "connected": room.bridge is not None,
            "root": room.root, "write": room.write,
            "caps": room.caps,
            "tools": [t.get("name") for t in room.tools]}

# What the model is told about the folder, and it is told every turn: a static
# prompt that only says "you may have file tools" produces the two failures
# this section exists to stop -- a listing invented out of nothing (complete
# with a plausible Windows path the user has never seen), and "I don't see
# anything called that" from a model that never ran a search.
BRIDGE_BRIEF = (
    "A console bridge is attached to {root} on the user's machine. \"this "
    "folder\", \"the project\", \"the repo\" and any unqualified path mean "
    "that directory: paths are relative to it, and it is the only thing you "
    "can read. Your tools are {tools}; {access}.\n"
    "- Never describe a file you have not read. A listing, a path or a file's "
    "contents that did not come back from a tool call is a fabrication -- "
    "call the tool, however confident you feel.\n"
    "- Do not report anything missing until a search came back empty. Grep "
    "for the name, list the directories it could live in, and if it is still "
    "not there say what you searched.\n"
    "- A question the README does not answer is not an unanswerable question. "
    "Search the tree for the terms in it and read what matches before saying "
    "the material is not here; the user should not have to tell you to look.\n"
    "- You get {steps} tool steps per turn, several calls each, so search "
    "wide first and read only what the results point at."
)
# Appended when the bridge advertises the claude_* tools. The framing is the
# point: a model told only that it can send text to a pane treats the other
# session as a subprocess and relays its answer as its own reading.
CLAUDE_BRIEF = (
    "claude_list and claude_ask reach OTHER Claude Code sessions running in "
    "terminal panes on that machine. They are peers working in their own "
    "directories, not subprocesses of yours: ask one the way you would ask a "
    "colleague, and say who answered rather than presenting their reply as "
    "your own reading.\n"
    "- Pick the session whose working directory covers the question, and say "
    "which one you asked.\n"
    "- A busy pane is mid-turn for whoever is sitting at it. Wait for "
    "claude_list to show it idle; never interrupt one to get in sooner.\n"
    "- The reply is read off that pane's screen, so a long answer scrolls out "
    "of reach. Ask for a short one, and say so if what came back looks cut."
)
NO_BRIDGE_BRIEF = (
    "No console bridge is attached, so you cannot read any files at all. If "
    "the question is about the user's files, say the folder is not attached "
    "rather than guessing at a path, a listing or a file's contents."
)

# With a live audio lane the model drives its own turn: plain text is a
# working log on screen, the user only hears what goes through say, and the
# turn runs until end_turn. PORTAL_META=0 switches the mechanism off.
META_BRIEF = (
    "You are in a live voice loop. Plain text you write is a working log "
    "shown on the user's screen but never spoken. The user only HEARS what "
    "you pass to the say tool, so put short conversational sentences there. "
    "You may keep working across many tool calls; call end_turn when you "
    "are done with the turn. When the user asks for a different voice or "
    "speaking speed, use tune_voice (rate 2 = twice as fast, 0.5 = half); "
    "do not announce the change with say unless asked. "
    "now tells you the user's local date and time. "
    "set_reminder delivers a spoken note later, at a clock time or after so "
    "many minutes. "
    "set_turn_detection changes how long a pause ends the user's utterance "
    "and how loud speech must be to count. "
    "hold stops finished utterances from being answered -- use it when the "
    "user wants to just listen while they think out loud -- and resume "
    "turns answering back on. "
    "chime plays a short attention tone on the user's device."
)
META_TOOLS = [
    {"name": "say",
     "description": "Speak one short conversational utterance to the user "
                    "now. This is the only thing the user hears.",
     "input_schema": {"type": "object",
                      "properties": {"text": {"type": "string"}},
                      "required": ["text"]}},
    {"name": "tune_voice",
     "description": "Change how replies sound: rate is a speed multiplier "
                    "(2 = twice as fast, clamped to 0.5-2.0), voice is a "
                    "voice id. With no input, reports the current settings.",
     "input_schema": {"type": "object",
                      "properties": {"rate": {"type": "number"},
                                     "voice": {"type": "string"}}}},
    {"name": "end_turn",
     "description": "The turn is finished.",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "now",
     "description": "The server's local date, time and timezone, as a "
                    "sentence and as ISO 8601.",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "set_reminder",
     "description": "Schedule a reminder that is shown and spoken when due. "
                    "Give minutes from now or at as HH:MM local, plus the "
                    "text to deliver.",
     "input_schema": {"type": "object",
                      "properties": {"minutes": {"type": "number"},
                                     "at": {"type": "string"},
                                     "text": {"type": "string"}},
                      "required": ["text"]}},
    {"name": "set_turn_detection",
     "description": "Adjust when an utterance counts as finished: silence_ms "
                    "(50-5000) is how long a pause ends the turn, threshold "
                    "(0-1) is how loud speech must be. Out-of-range values "
                    "are clamped.",
     "input_schema": {"type": "object",
                      "properties": {"silence_ms": {"type": "number"},
                                     "threshold": {"type": "number"}}}},
    {"name": "hold",
     "description": "Stop answering finished utterances; keep listening and "
                    "transcribing until resume.",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "resume",
     "description": "Answer finished utterances again after hold.",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "chime",
     "description": "Play a short two-tone chime on the user's device.",
     "input_schema": {"type": "object", "properties": {}}},
]

# Offered only when PORTAL_DATA_DIR gave the room a store to land in, on
# the folder-bridge precedent: no backing config, no tool.
TRAJECTORY_TOOLS = [
    {"name": "remember",
     "description": "Store one durable fact about this room or user. It "
                    "appears under Room notes in every future turn.",
     "input_schema": {"type": "object",
                      "properties": {"text": {"type": "string"}},
                      "required": ["text"]}},
    {"name": "recall",
     "description": "Search this room's stored notes and past conversation. "
                    "An empty query returns the newest notes.",
     "input_schema": {"type": "object",
                      "properties": {"query": {"type": "string"}}}},
    {"name": "compact",
     "description": "Replace the old conversation history with a summary "
                    "you write yourself; keep_last recent messages survive "
                    "(default 6). Use it when the conversation grows long.",
     "input_schema": {"type": "object",
                      "properties": {"summary": {"type": "string"},
                                     "keep_last": {"type": "integer"}},
                      "required": ["summary"]}},
]
TRAJECTORY_BRIEF = (
    "This room keeps memory across sessions: remember stores a fact that "
    "future turns will see under Room notes. "
    "recall searches the stored notes and the recorded conversation. "
    "When the conversation grows long, call compact with a summary you "
    "write yourself to shrink the history without losing the thread."
)

def trajectory_tools():
    return TRAJECTORY_TOOLS if TRAJECTORY is not None else []

# Offered only when UPSTREAM_HOSTS gives ocr_image a /v1/ocr to post to, on
# the same precedent: no backing config, no tool. Only natively-sent captures
# are re-readable -- an ocr-mode capture was already consumed to text, so
# there is nothing left to read and that is correct, not a gap.
OCR_TOOL = [
    {"name": "ocr",
     "description": "Read the exact text out of a recently attached "
                    "picture. which counts back from the most recent "
                    "(1 = latest); with no input every retained picture "
                    "is read in order.",
     "input_schema": {"type": "object",
                      "properties": {"which": {"type": "integer"}}}},
]
OCR_BRIEF = (
    "When a picture was attached and its exact text matters, call ocr to "
    "read it precisely rather than squinting."
)

def ocr_tools():
    return OCR_TOOL if UPSTREAM_HOSTS else []

# Web egress exists only through a forward proxy: with PORTAL_FETCH_PROXY
# unset neither web tool is offered and no fetch code path is reachable. The
# fetchproxies chains are SOCKS5; what belongs here is their HTTP bridge
# (gost -L http://... -F socks5://:chainport), the shape nitter chains
# through. Kagi rides the same proxy -- the server never dials any target
# host directly.
FETCH_PROXY = os.environ.get('PORTAL_FETCH_PROXY', '')
KAGI_KEY = os.environ.get('PORTAL_KAGI_KEY', '')
KAGI_URL = 'https://kagi.com/api/v0/search?q='
WEB_TIMEOUT = float(os.environ.get('PORTAL_WEB_TIMEOUT', '10'))
WEB_MAX_BYTES = int(os.environ.get('PORTAL_WEB_MAX_BYTES', str(1024 * 1024)))
WEB_MAX_CHARS = int(os.environ.get('PORTAL_WEB_MAX_CHARS', '40000'))
WEB_MAX_REDIRECTS = 3
WEB_RESULTS = 6

WEB_TOOL_DEFS = [
    {"name": "web_search",
     "description": "Search the public web. Returns the top results as "
                    "'title -- url -- snippet' lines.",
     "input_schema": {"type": "object",
                      "properties": {"query": {"type": "string"}},
                      "required": ["query"]}},
    {"name": "fetch_url",
     "description": "Fetch one public http(s) page and return its text, "
                    "tags stripped.",
     "input_schema": {"type": "object",
                      "properties": {"url": {"type": "string"}},
                      "required": ["url"]}},
]
WEB_BRIEFS = {
    "web_search": "Use web_search when the answer needs facts from the "
                  "public web that you do not already have.",
    "fetch_url": "Use fetch_url to read one specific public page as text.",
}

def web_tools():
    """The web descriptors the current config supports: none without a
    proxy, fetch_url alone without a Kagi key."""
    if not FETCH_PROXY:
        return []
    return [t for t in WEB_TOOL_DEFS
            if t["name"] != "web_search" or KAGI_KEY]

def check_url(url):
    """The refusal (a string) for a URL no request may be made to, else
    None. Only http(s) to a public-looking host: an address literal that is
    loopback, private, link-local or otherwise non-global would point the
    proxy at the deployment's own network. Hostnames pass here untouched --
    resolving them blocks, so that half lives in check_url_resolved, which
    must run off the loop."""
    u = urlparse(url)
    if u.scheme not in ('http', 'https'):
        return f"only http(s) URLs can be fetched, got {url[:100]!r}"
    host = u.hostname or ''
    if not host:
        return f"no host in {url[:100]!r}"
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return None
    if not ip.is_global:
        return f"{host} is not a public address"
    return None

def check_url_resolved(url):
    """check_url plus hostname resolution: a name is refused when ANY
    address it resolves to, either family, is non-global -- otherwise an
    internal name walks straight past the literal check and the proxy
    resolves it onto the deployment's own network. Blocking (getaddrinfo),
    so web_get's executor thread runs it for every hop, the first included.
    Honestly a TOCTOU remains: the proxy re-resolves at fetch time, so a
    DNS-rebinding upstream can still race this check -- it raises the bar,
    and the proxy's own egress policy is the real boundary."""
    problem = check_url(url)
    if problem:
        return problem
    host = urlparse(url).hostname or ''
    try:
        ipaddress.ip_address(host)
        return None
    except ValueError:
        pass
    try:
        infos = socket.getaddrinfo(host, None)
    except OSError as e:
        return f"{host} did not resolve: {e}"
    for info in infos:
        ip = ipaddress.ip_address(str(info[4][0]).partition('%')[0])
        if not ip.is_global:
            return f"{host} resolves to {ip}, which is not a public address"
    return None

class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None

def web_get(url, headers=None):
    """Blocking GET through the forward proxy (run in an executor):
    (status, content_type, body, truncated). Redirects are followed by hand
    so every hop is re-validated before a byte leaves, and the read is
    capped rather than trusted to end."""
    opener = urllib.request.build_opener(
        urllib.request.ProxyHandler({'http': FETCH_PROXY,
                                     'https': FETCH_PROXY}),
        NoRedirect)
    for _ in range(WEB_MAX_REDIRECTS + 1):
        problem = check_url_resolved(url)
        if problem:
            raise Exception(problem)
        req = urllib.request.Request(url, headers=headers or {})
        try:
            resp = opener.open(req, timeout=WEB_TIMEOUT)
        except urllib.error.HTTPError as e:
            resp = e
        with resp:
            location = resp.headers.get('Location')
            if resp.status in (301, 302, 303, 307, 308) and location:
                url = urljoin(url, location)
                continue
            body = resp.read(WEB_MAX_BYTES + 1)
        return (resp.status,
                (resp.headers.get('Content-Type') or '').lower(),
                body[:WEB_MAX_BYTES], len(body) > WEB_MAX_BYTES)
    raise Exception(f"more than {WEB_MAX_REDIRECTS} redirects")

TAG_BLOCK = re.compile(r'<(script|style)\b.*?</\1\s*>', re.S | re.I)
TAG = re.compile(r'<[^>]*>')
TITLE_TAG = re.compile(r'<title[^>]*>(.*?)</title>', re.S | re.I)

def strip_tags(markup):
    return html.unescape(TAG.sub(' ', TAG_BLOCK.sub(' ', markup)))

def kagi_search(query):
    """Blocking Kagi search through the proxy (run in an executor). t == 0
    entries are the organic results; the rest (related searches) are noise
    at this size."""
    status, _, body, _ = web_get(KAGI_URL + quote(query),
                                 {'Authorization': 'Bot ' + KAGI_KEY})
    if status != 200:
        raise Exception(f"kagi {status}: "
                        + body[:200].decode('utf-8', 'replace'))
    doc = json.loads(body)
    lines = []
    for item in (doc.get('data') or [] if isinstance(doc, dict) else []):
        if not isinstance(item, dict) or item.get('t') != 0:
            continue
        parts = [" ".join(strip_tags(str(item.get(k) or '')).split())
                 for k in ('title', 'url', 'snippet')]
        lines.append(" -- ".join(p for p in parts if p))
        if len(lines) >= WEB_RESULTS:
            break
    return "\n".join(lines) or "no results"

def fetch_url_text(url):
    """Blocking page fetch through the proxy (run in an executor): the page
    as whitespace-collapsed text, title first. Only text/* answers are
    kept -- a PDF or an image is refused, not decoded."""
    status, ctype, body, truncated = web_get(
        url, {'User-Agent': 'portal-fetch/1', 'Accept': 'text/html, text/*'})
    if status != 200:
        raise Exception(f"{url[:100]} answered {status}: "
                        + body[:200].decode('utf-8', 'replace'))
    kind = ctype.split(';')[0].strip()
    if kind and not kind.startswith('text/'):
        raise Exception(f"{kind} is not text; only text/* pages can be read")
    m = re.search(r'charset=([\w.-]+)', ctype)
    try:
        text = body.decode(m.group(1) if m else 'utf-8', 'replace')
    except LookupError:
        text = body.decode('utf-8', 'replace')
    title = ''
    if kind in ('', 'text/html'):
        tm = TITLE_TAG.search(text)
        if tm:
            title = " ".join(strip_tags(tm.group(1)).split())
            text = text[:tm.start()] + text[tm.end():]
        text = strip_tags(text)
    text = " ".join(text.split())
    if title:
        text = f"{title}\n\n{text}"
    if truncated or len(text) > WEB_MAX_CHARS:
        return (text[:WEB_MAX_CHARS]
                + "\n[truncated: the page went on past this point]")
    return text

def now_line():
    t = datetime.now().astimezone()
    return (f"It is {t.strftime('%A')}, {t.strftime('%B')} {t.day}, "
            f"{t.year}, {t.strftime('%H:%M')} {t.tzname()}. "
            f"ISO {t.isoformat(timespec='seconds')}")

async def deliver_reminder(room, delay, text, rid=None):
    await asyncio.sleep(delay)
    line = "Reminder: " + text
    await room_broadcast(room, {"t": "say", "text": line})
    await speak_text(room, line)
    if rid is not None and TRAJECTORY is not None:
        try:
            await TRAJECTORY.mark_fired(rid)
        except Exception as e:
            print(f"\033[33m[TRAJ]\033[0m {room.name}: mark_fired: {e}")

async def arm_reminder(room, inp):
    """Parse, persist when the store allows, start the timer. Returns
    (result line, is_error)."""
    text = str(inp.get("text") or "").strip()
    if not text:
        return "text is required", True
    minutes, at = inp.get("minutes"), inp.get("at")
    if minutes is not None:
        try:
            delay = float(minutes) * 60.0
        except (TypeError, ValueError):
            return f"minutes must be a number, got {minutes!r}", True
        if delay < 0:
            return "minutes must not be negative", True
    elif at is not None:
        m = re.match(r'^([01]?\d|2[0-3]):([0-5]\d)$', str(at).strip())
        if not m:
            return f"at must be HH:MM, got {at!r}", True
        now = datetime.now()
        due = now.replace(hour=int(m.group(1)), minute=int(m.group(2)),
                          second=0, microsecond=0)
        # A clock time already behind us means tomorrow, not right now.
        if due <= now:
            due += timedelta(days=1)
        delay = (due - now).total_seconds()
    else:
        return "one of minutes or at is required", True
    rid = None
    if TRAJECTORY is not None:
        try:
            rid = await TRAJECTORY.add_reminder(room.name,
                                                time.time() + delay, text)
        except Exception as e:
            print(f"\033[33m[TRAJ]\033[0m {room.name}: add_reminder: {e}")
    spawn(deliver_reminder(room, delay, text, rid))
    when = (datetime.now() + timedelta(seconds=delay)).strftime('%H:%M')
    line = f"reminder set for {when}"
    if rid is None:
        line += " (not persisted: it is lost if the server restarts)"
    return line, False

def rearm_reminders(room):
    """Restart the timers of a room's unfired reminders when the room first
    materializes. Startup cannot do it: the disk only holds hashes of room
    names, so a reminder is reachable again only once someone names its room.
    A reminder already past due fires immediately rather than never."""
    if TRAJECTORY is None:
        return
    async def rearm():
        try:
            rows = await TRAJECTORY.unfired_reminders(room.name)
        except Exception as e:
            print(f"\033[33m[TRAJ]\033[0m {room.name}: rearm: {e}")
            return
        for row in rows:
            delay = max(0.0, float(row["at"]) - time.time())
            spawn(deliver_reminder(room, delay, str(row["text"]), row["id"]))
    try:
        spawn(rearm())
    except RuntimeError:
        pass

def meta_mode(room):
    # getattr: system_for is also fed stripped-down room doubles that never
    # carried an audio lane.
    return META_ON and getattr(room, 'audio', None) is not None

def system_for(room):
    meta = meta_mode(room)
    if room.bridge is not None and room.tools:
        base = AGENT_SYSTEM + "\n\n" + BRIDGE_BRIEF.format(
            root=room.root or "a directory on the user's machine",
            tools=", ".join(t.get("name", "?") for t in room.tools),
            access=("write_file and edit_file change real files there, so "
                    "read a file before you overwrite it and keep edits exact"
                    if getattr(room, 'write', False) else "all read-only"),
            steps=META_STEPS if meta else AGENT_TOOL_STEPS)
        if any(t.get("name") == "claude_ask" for t in room.tools):
            base += "\n\n" + CLAUDE_BRIEF
    else:
        base = AGENT_SYSTEM + "\n\n" + NO_BRIDGE_BRIEF
    if meta:
        base += "\n\n" + META_BRIEF
        if ocr_tools():
            base += " " + OCR_BRIEF
        if TRAJECTORY is not None:
            base += " " + TRAJECTORY_BRIEF
        for t in web_tools():
            base += " " + WEB_BRIEFS[t["name"]]
    notes = getattr(room, 'notes', '')
    if notes:
        base += ("\n\nRoom notes, remembered in earlier sessions "
                 "(newest first):\n" + notes)
    return base

async def call_bridge_tool(room, block, timeout=60):
    """Forward one tool_use block to the bridge; returns {content, is_error?}."""
    if not room.bridge:
        return {"content": "No console bridge connected -- file access unavailable.",
                "is_error": True}
    if block["name"] in EXEC_BRIDGE_TOOLS:
        # These block at the bridge for up to 60s of human approval before
        # the command even starts; a 60s ceiling would turn every approved
        # call into a spurious timeout. An explicit timeout_s stretches the
        # wait for that one call (bridge-side cap 600s).
        timeout = max(timeout, EXEC_TOOL_TIMEOUT)
        try:
            want = float((block.get("input") or {}).get("timeout_s") or 0)
        except (TypeError, ValueError):
            want = 0.0
        if want > 0:
            timeout = max(timeout, 60 + min(want, 600) + 30)
    else:
        timeout = max(timeout, ASK_TOOL_TIMEOUT)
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

SENTENCE_END = '.!?\n。！？'
SENTENCE_TRAIL = '")\']}’”'

def sentence_cut(s, min_chars=None):
    """Index just past the first sentence terminator at or beyond min_chars
    (SPEAK_MIN_CHARS by default) that is followed by whitespace, else 0."""
    floor = SPEAK_MIN_CHARS if min_chars is None else min_chars
    for i, ch in enumerate(s):
        if ch not in SENTENCE_END:
            continue
        j = i + 1
        while j < len(s) and s[j] in SENTENCE_TRAIL:
            j += 1
        if j >= floor and j < len(s) and (ch == '\n' or s[j].isspace()):
            return j
    return 0

async def queue_speech(room, rest):
    """Cut what is complete into chunks and hand them to the speak queue,
    returning the tail that is not a sentence yet."""
    first = min(SPEAK_FIRST_CHARS, SPEAK_MIN_CHARS)
    while True:
        cut = sentence_cut(rest, first if room.speak_first else None)
        if not cut:
            return rest
        await room.speak_q.put(rest[:cut])
        room.speak_first = False
        rest = rest[cut:]

async def speak_text(room, text):
    if room.audio is None or not room.speak_on:
        return
    rest = await queue_speech(room, text)
    if rest.strip():
        await room.speak_q.put(rest)
        room.speak_first = False

async def emit_delta(room, piece, buf):
    """Serialized so the fragments reach clients in generation order."""
    async with room.delta_lock:
        await room_broadcast(room, {"t": "chat_delta", "text": piece})
        # In a meta turn the streamed text is a working log; only what the
        # model routes through say may reach the speaker.
        if room.audio is None or not room.speak_on or room.meta_turn:
            return
        buf.append(piece)
        rest = "".join(buf)
        del buf[:]
        buf.append(await queue_speech(room, rest))

async def emit_tool_delta(room, key, name, args):
    """One in-flight tool call as the model writes it: the full accumulated
    argument text so far, so a client simply replaces what it shows. The id
    lets a client pair frames per call when one message carries two calls to
    the same tool. Serialized with the text deltas so frames land in
    generation order."""
    async with room.delta_lock:
        await room_broadcast(room, {"t": "tool_delta", "id": str(key),
                                    "name": name, "args": args})

async def emit_think(room, key, piece):
    """One fragment of the model's own reasoning, serialized with the text
    and tool frames so it lands in generation order. The key changes with
    each thinking block, which is how a client keeps the blocks of one turn
    apart instead of running them together. Never queued for speech: this is
    the model working, not the model talking."""
    async with room.delta_lock:
        await room_broadcast(room, {"t": "think_delta", "id": str(key),
                                    "text": piece})

async def emit_tool_result(room, key, name, ok, content):
    """What actually came back from a tool, so a call's outcome is visible
    rather than implied by the model's next sentence."""
    text = str(content)
    await room_broadcast(room, {"t": "tool_result", "id": str(key),
                                "name": name, "ok": ok,
                                "bytes": len(text), "preview": text[:160]})

# How often one tool call's accumulating arguments go out as tool_delta
# frames. The first fragment and the completed document always go; between
# them the frames are coalesced, since a long grep pattern arriving five
# tokens at a time is not worth five broadcasts.
TOOL_DELTA_EVERY = float(os.environ.get('PORTAL_TOOL_DELTA_EVERY', '0.15'))

async def flush_delta(room, buf, pending):
    """The executor thread only schedules its deltas, so a turn that is about to
    claim the buffer must first wait for the ones already dispatched: otherwise
    chat_final overtakes them and the fragments land after the whole reply."""
    dispatched = pending[:]
    del pending[:]
    for fut in dispatched:
        try:
            await asyncio.wrap_future(fut)
        except Exception:
            pass
    async with room.delta_lock:
        rest = "".join(buf)
        del buf[:]
        if (rest.strip() and room.audio is not None and room.speak_on
                and not room.meta_turn):
            await room.speak_q.put(rest)
            room.speak_first = False

def nudge(history, text):
    """Add a closing instruction without opening a second user turn in a row:
    an Anthropic history ends its tool round on a user message full of
    tool_result blocks, and roles there alternate. An OpenAI history ends on
    role "tool", where a user message is the way to say anything at all."""
    last = history[-1] if history else None
    if (isinstance(last, dict) and last.get("role") == "user"
            and isinstance(last.get("content"), list)):
        last["content"] = last["content"] + [{"type": "text", "text": text}]
    else:
        history.append({"role": "user", "content": text})

def wire_history(history):
    """What actually goes upstream: the replay tag a final stamps on its
    history entry is portal-local state, and the real Anthropic API refuses
    unknown message fields, so tagged entries go out as tag-free shallow
    copies while the live entries keep theirs."""
    return [{k: v for k, v in m.items() if k != "tag"}
            if isinstance(m, dict) and "tag" in m else m
            for m in history]

def stamp_replay_tag(resp):
    """A final's trajectory tag lives on its own history entry from here on:
    the replay join reads the tag straight off the entry, so a rewind that
    truncates the history discards the tag together with the turn it labels
    and a surviving same-text bubble can never adopt it. Only a server with
    a store stamps -- without one there is no verdict to re-arm, and
    replayed bubbles stay thumbless."""
    if TRAJECTORY is not None and resp.get("traj_tag"):
        resp["assistant"]["tag"] = resp["traj_tag"]

def turn_result_holders(messages):
    """The dicts whose "content" key holds a tool result, in either backend's
    history shape: an Anthropic round packs tool_result blocks into one user
    message, an OpenAI round appends role-"tool" messages."""
    holders = []
    for m in messages:
        if not isinstance(m, dict):
            continue
        if m.get("role") == "tool":
            holders.append(m)
        elif isinstance(m.get("content"), list):
            holders.extend(b for b in m["content"] if isinstance(b, dict)
                           and b.get("type") == "tool_result")
    return holders

def elide_turn_results(entries):
    """Every step of a turn re-uploads the whole accumulated history, so
    unbounded tool results grow per-turn upstream bytes quadratically and a
    long meta turn can hit the model's context limit mid-turn. Once this
    turn's results exceed TOOL_HISTORY_BYTES, the oldest contents collapse to
    a stub until under budget. Invariant: only content strings are rewritten
    in place -- no message is removed or reordered, so tool_use/tool_result
    pairing and role alternation stay valid on both backend history shapes --
    and the two most recent steps' results stay whole. say/end_turn results
    are one word each, so they are skipped rather than elided."""
    total = sum(len(e["holder"].get("content") or "")
                for e in entries if not e["skip"])
    if total <= TOOL_HISTORY_BYTES:
        return
    keep_from = max(e["step"] for e in entries) - 1
    for e in entries:
        if total <= TOOL_HISTORY_BYTES:
            return
        if e["skip"] or e["step"] >= keep_from:
            continue
        content = e["holder"].get("content") or ""
        stub = f"[elided: was {len(content)} bytes]"
        if len(stub) >= len(content):
            continue
        e["holder"]["content"] = stub
        e["skip"] = True
        total -= len(content) - len(stub)

async def discard_delta(room, buf, pending):
    """Throw away the half-sentence a failed attempt streamed, so the retry
    does not read as two answers. What already left for the speaker cannot be
    unsaid, but the rest of the queue can still be dropped."""
    dispatched = pending[:]
    del pending[:]
    for fut in dispatched:
        try:
            await asyncio.wrap_future(fut)
        except Exception:
            pass
    async with room.delta_lock:
        del buf[:]
        # A meta turn keeps its deltas off the queue, so what waits there is
        # say audio already committed to history -- a retry must not drop it.
        if room.meta_turn:
            return
        while not room.speak_q.empty():
            room.speak_q.get_nowait()
        room.speak_first = True

async def call_agent(room, backend, system, tools, agent, on_delta, force,
                     buf, pending, on_tool=None, on_think=None, think=False):
    """One backend call, retried while the failure looks transient. Raises the
    explained failure once the attempts are spent. Each attempt sends a fresh
    x-trajectory-tag upstream, and the successful attempt's tag rides back on
    resp["traj_tag"], so a thumb on the final bubble can label exactly the
    generation the reader saw -- proxies rewrite response ids, tags survive."""
    loop = asyncio.get_running_loop()
    reset_tools = getattr(on_tool, "reset", None)
    attempt = 0
    warm_until = None
    while True:
        if reset_tools is not None:
            reset_tools()
        traj_tag = uuid.uuid4().hex
        try:
            resp = await loop.run_in_executor(
                None, backend.call, system, wire_history(room.history), tools,
                agent["key"], agent["host"], agent["model"], on_delta, force,
                on_tool, on_think, think, traj_tag)
        except Exception as e:
            if on_delta:
                await discard_delta(room, buf, pending)
            starting = warming(e)
            print(f"\033[33m[AGENT]\033[0m {room.name}: "
                  + ("warming" if starting else f"attempt {attempt + 1}")
                  + f": {e}")
            # A server that has not finished starting has not failed, and it
            # must not spend the retries meant for a reply that died
            # mid-sentence: three of those are gone in seconds, where a model
            # server takes minutes to load. It waits on its own budget and
            # says so, once per poll, so the reader sees why nothing is
            # happening instead of watching an empty turn.
            if starting:
                now = loop.time()
                if warm_until is None:
                    warm_until = now + AGENT_WARMUP_WAIT
                if now < warm_until:
                    await room_broadcast(room, {
                        "t": "chat_warming", "e": explain(e),
                        "waiting": max(0, round(warm_until - now))})
                    await asyncio.sleep(AGENT_WARMUP_POLL)
                    continue
                raise RuntimeError(explain(e)) from e
            attempt += 1
            if attempt > AGENT_RETRIES or not transient(e):
                raise RuntimeError(explain(e, attempt)) from e
            await room_broadcast(room, {"t": "chat_retry",
                                        "e": explain(e), "attempt": attempt})
            await asyncio.sleep(AGENT_RETRY_DELAY * attempt)
            continue
        resp["traj_tag"] = traj_tag
        if on_delta:
            await flush_delta(room, buf, pending)
        if on_think is None and resp.get("thinking"):
            # Streaming off: there were no fragments, so the whole thought
            # goes out at once as this call's single block.
            await emit_think(room, id(resp), resp["thinking"])
        return resp

async def send_feedback(room, agent, tag, label):
    """A thumb on a bubble: recorded in the room trajectory, relayed to the
    upstream /v1/trajectory/label endpoint so the serving side can join it to
    its own log by the request tag, then acked to every client so all open
    views settle on the same pill state. The upstream leg is best-effort -- a
    proxy that does not route /v1/trajectory/ answers 404, which is logged
    and dropped, never surfaced as a turn failure."""
    await record_event(room, 'feedback', 'user',
                       json.dumps({"tag": tag, "label": label}), tag)
    headers = ({'Authorization': 'Bearer ' + agent["key"]}
               if agent.get("key") else {})
    try:
        await asyncio.to_thread(_post_json, agent["host"],
                                '/v1/trajectory/label',
                                {"tag": tag, "label": label}, headers)
    except Exception as e:
        print(f"\033[33m[FEEDBACK]\033[0m {room.name}: {e}")
    await room_broadcast(room, {"t": "feedback_ack",
                                "tag": tag, "label": label})


async def record_event(room, kind, role, text, tag=None):
    """One trajectory append, spawned rather than awaited: the turn never
    waits on the store. Order still holds -- spawned tasks take their first
    step in creation order, and the store's single worker thread runs the
    submissions in that order. A write failure is logged, never a turn's."""
    if TRAJECTORY is None or not text:
        return

    async def write():
        try:
            await TRAJECTORY.record(room.name, kind, role, text, tag)
        except Exception as e:
            print(f"\033[33m[TRAJ]\033[0m {room.name}: {kind}: {e}")
    spawn(write())

async def refresh_notes(room):
    """Room notes ride in every system prompt but only remember changes
    them, so they are fetched when the room materializes and refreshed
    after remember and compact -- never on the turn path. system_for keeps
    reading room.notes."""
    if TRAJECTORY is None:
        return
    try:
        room.notes = await TRAJECTORY.notes(room.name)
    except Exception as e:
        print(f"\033[33m[TRAJ]\033[0m {room.name}: notes: {e}")

def clean_boundary(m):
    """A history position compaction may cut at: a plain user message, on
    either backend shape. Cutting anywhere else strands a tool_use or a
    tool_result, or breaks role alternation."""
    if not isinstance(m, dict) or m.get("role") != "user":
        return False
    c = m.get("content")
    if isinstance(c, str):
        return True
    return isinstance(c, list) and not any(
        isinstance(b, dict) and b.get("type") == "tool_result" for b in c)

def compact_history(room, summary, keep, boundary):
    """Drop all but the last `keep` messages before `boundary` (this
    turn's user message, which stays intact with everything after it),
    folding the summary into the first surviving user message. It cannot
    be its own assistant message: the Anthropic API rejects a history
    whose first message is not a user turn. The cut walks back to a clean
    boundary, so at least `keep` messages survive; returns the drop count."""
    cut = boundary - keep
    while cut > 0 and not clean_boundary(room.history[cut]):
        cut -= 1
    if cut <= 0:
        return 0
    head = room.history[cut]
    note = f"[conversation summary] {summary}"
    c = head.get("content")
    if isinstance(c, str):
        head["content"] = f"{note}\n\n{c}"
    else:
        head["content"] = [{"type": "text", "text": note}] + list(c)
    del room.history[:cut]
    return cut

HISTORY_KEEP = 40

def trim_history(room, keep=HISTORY_KEEP):
    """Bound a room's live history without stranding a tool round. Slicing to
    a fixed length is exactly what compact_history and rewind_history walk
    back to avoid: a cut landing inside a tool round leaves a tool_result
    whose tool_use is gone, or an assistant message first, and the Anthropic
    API rejects both -- so one long meta turn (META_STEPS rounds, two messages
    each) could brick the room it had just worked in. The cut walks back to
    the same clean boundary they use, so at least `keep` messages survive and
    usually more; a turn with no boundary behind it keeps its whole history
    rather than being cut into an invalid one."""
    if len(room.history) <= keep:
        return 0
    cut = len(room.history) - keep
    while cut > 0 and not clean_boundary(room.history[cut]):
        cut -= 1
    if cut <= 0:
        return 0
    del room.history[:cut]
    return cut

async def agent_turn(room, text, agent=None, images=None, capture=None,
                     answer=True):
    """One user turn: LLM call, tool loop via the bridge, final text.

    text=None answers what is already recorded without adding a message --
    the brain button, which asks for a reply to a turn that was only logged.
    answer=False is the other half: record the message and stop, which is what
    a send with auto-answer off does."""
    agent = dict(agent or default_agent_config())
    loop = asyncio.get_running_loop()
    backend = BACKENDS.get(agent["api"], AGENT_BACKEND)
    buf = []
    pending = []
    images = images or []
    if images and (capture or CAPTURE_MODE_DEFAULT) == 'ocr':
        # OCR is one blocking upstream call per capture, so it runs off the
        # loop and folds into the prompt as text -- there is nothing left for
        # the backend to render as an image part.
        read = await loop.run_in_executor(None, ocr_captures, images)
        text = f"{text}\n\n{read}" if text else read
        images = []
    if images:
        # Only captures that ride natively stay re-readable by the ocr tool,
        # most recent last.
        room.recent_images.extend(images)
        del room.recent_images[:-RECENT_IMAGES_MAX]

    def push_delta(piece):
        pending.append(
            asyncio.run_coroutine_threadsafe(emit_delta(room, piece, buf), loop))

    tool_seen = {}

    def push_tool(key, name, args, done):
        """Coalesce one call's argument fragments: the opening fragment and
        the completed document always broadcast, growth in between at most
        every TOOL_DELTA_EVERY seconds. Keyed per call, not per tool name,
        so two same-name calls in one message stream independently."""
        seen = tool_seen.setdefault(key, [0.0, -1])
        if len(args) <= seen[1]:
            return
        now = time.monotonic()
        if not done and seen[1] >= 0 and now - seen[0] < TOOL_DELTA_EVERY:
            return
        seen[0], seen[1] = now, len(args)
        pending.append(asyncio.run_coroutine_threadsafe(
            emit_tool_delta(room, key, name, args), loop))

    # call_agent resets this before every attempt: a retried attempt
    # regenerates its calls from scratch, so the guard must not carry the
    # dead attempt's lengths into the new stream.
    push_tool.reset = tool_seen.clear

    def push_think(key, piece):
        pending.append(asyncio.run_coroutine_threadsafe(
            emit_think(room, key, piece), loop))

    on_delta = push_delta if AGENT_STREAM else None
    on_tool = push_tool if AGENT_STREAM else None
    # Not gated on the thinking setting: an Anthropic host only produces
    # these once asked, but an OpenAI-shaped reasoning model sends them
    # unasked, and dropping those would hide reasoning the reader has
    # already paid for.
    on_think = push_think if AGENT_STREAM else None
    think = bool(agent.get("think"))
    async with room.turn_lock:
        room.speak_first = True
        content = backend.user_content(text, images) if text is not None else None
        last = room.history[-1] if room.history else None
        # A meta end_turn leaves an Anthropic history on its tool_result user
        # message, and a rewind can leave it on a plain user message; roles
        # alternate on that shape, so the next turn folds into the trailing
        # user message (as nudge does) instead of opening a second user turn.
        if content is None:
            pass
        elif isinstance(last, dict) and last.get("role") == "user":
            held = last.get("content")
            if isinstance(held, str) and isinstance(content, str):
                last["content"] = f"{held}\n\n{content}"
            else:
                if isinstance(held, str):
                    held = [{"type": "text", "text": held}]
                if isinstance(content, str):
                    content = [{"type": "text", "text": content}]
                last["content"] = list(held) + content
        else:
            room.history.append({"role": "user", "content": content})
        if content is not None:
            trim_history(room)
            await record_event(room, 'turn', 'user', text)
        if not answer:
            # Auto-answer is off: the message is on the record and the history
            # is ready for a turn, but nothing runs until a reader asks. Other
            # clients still need to see it -- the sender already drew its own.
            await room_broadcast(room, {"t": "chat_user", "text": text})
            return
        # The compaction boundary: everything from this turn's user message
        # on must survive a compact call verbatim.
        turn_user_at = len(room.history) - 1
        await room_broadcast(room, {"t": "chat_start"})
        meta = meta_mode(room)
        said = []
        log = []
        turn_results = []
        try:
            room.meta_turn = meta
            system = system_for(room)
            bridge_tools = room.tools if (room.bridge and room.tools) else []
            fs_bridge = any(t.get("name") in READ_ONLY_BRIDGE_TOOLS
                            | WRITE_BRIDGE_TOOLS for t in bridge_tools)
            offered = (list(bridge_tools)
                       + (META_TOOLS + ocr_tools() + trajectory_tools()
                          + web_tools() if meta else []))
            tools = backend.tools(offered) if offered else None
            for step in range(META_STEPS if meta else AGENT_TOOL_STEPS):
                # A model that picks tools on its own says it will read the
                # folder and then does not: laguna-xs narrates under
                # tool_choice auto and calls perfectly when required. So the
                # opening step of a folder turn is forced, and every step
                # after it is free -- otherwise the turn could never end in
                # an answer, only in more tool calls. The force only applies
                # when the bridge carries file tools: an exec-only bridge
                # (shell/tmux/claude/agent, every call ask-gated at the
                # console) must not compel an arbitrary command on every
                # turn --
                # "hello" would trigger a shell call that blocks a minute
                # waiting for a human to deny it.
                force = fs_bridge and step == 0
                elide_turn_results(turn_results)
                resp = await call_agent(room, backend, system, tools, agent,
                                        on_delta, force, buf, pending, on_tool,
                                        on_think, think)
                room.history.append(resp["assistant"])
                if resp["stop"] == "refusal":
                    await room_broadcast(room, {"t": "chat_final",
                        "text": "(request declined by safety filters)"})
                    return
                if resp["stop"] != "tool_use":
                    if not resp["text"]:
                        await room_broadcast(room, {"t": "chat_err", "e": (
                            "the model returned an empty message" + (
                                " -- it generated tokens but the upstream parsed them as "
                                "neither text nor a tool call, which is what a model "
                                "emitting tool-call syntax with no tool-call parser "
                                "configured looks like" if tools else "")
                        )})
                        return
                    # A meta stream keeps its deltas off the speak queue, so
                    # a model that stops in plain text is voiced here -- once.
                    if meta or not on_delta:
                        await speak_text(room, resp["text"])
                    stamp_replay_tag(resp)
                    await record_event(room, 'final', 'assistant',
                                       resp["text"], resp.get("traj_tag"))
                    await room_broadcast(room, {
                        "t": "chat_final", "text": resp["text"],
                        "tag": resp.get("traj_tag")})
                    return
                if resp["text"]:
                    log.append(resp["text"])
                results = []
                tiny = set()
                ended = False
                for tu in resp["tool_uses"]:
                    err = tu.get("error")
                    if err:
                        # Arguments that were not JSON never reach a tool:
                        # the model is told exactly what it sent and the
                        # client sees the same failure, so nobody is left
                        # inferring what happened from the next sentence.
                        results.append((tu["id"], err, True))
                        await emit_tool_result(room, tu["id"],
                                               tu["name"] or "?", False, err)
                        continue
                    if meta and tu["name"] == "say":
                        line = str((tu.get("input") or {}).get("text") or "")
                        await room_broadcast(room, {"t": "say", "text": line})
                        await speak_text(room, line)
                        said.append(line)
                        await record_event(room, 'say', 'assistant', line)
                        tiny.add(tu["id"])
                        results.append((tu["id"], "spoken", False))
                        await emit_tool_result(room, tu["id"], "say", True,
                                               line)
                        continue
                    if meta and tu["name"] == "end_turn":
                        tiny.add(tu["id"])
                        results.append((tu["id"], "ended", False))
                        ended = True
                        await emit_tool_result(room, tu["id"], "end_turn",
                                               True, "ended")
                        continue
                    if meta and tu["name"] == "tune_voice":
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        rate, voice = inp.get("rate"), inp.get("voice")
                        problem = None
                        if rate is not None:
                            try:
                                rate = clamp_rate(rate)
                            except (TypeError, ValueError):
                                problem = (f"rate must be a number between "
                                           f"0.5 and 2.0, got {rate!r}")
                        if problem is None and voice is not None:
                            voice = str(voice).strip()
                            if not VOICE_OK.match(voice):
                                problem = (f"voice must be a plain voice id, "
                                           f"got {voice!r}")
                        tiny.add(tu["id"])
                        if problem:
                            results.append((tu["id"], problem, True))
                            await emit_tool_result(room, tu["id"],
                                                   "tune_voice", False,
                                                   problem)
                            continue
                        if rate is not None or voice is not None:
                            if rate is not None:
                                room.tts_rate = rate
                            if voice is not None:
                                room.tts_voice = voice
                            await apply_voice_settings(room)
                            await room_broadcast(room, tuned_frame(room))
                        # With no input nothing changes: the result simply
                        # reports the current settings.
                        line = (f"rate {room.tts_rate}, voice "
                                f"{room.tts_voice or 'default'}")
                        results.append((tu["id"], line, False))
                        await emit_tool_result(room, tu["id"], "tune_voice",
                                               True, line)
                        continue
                    if meta and tu["name"] == "now":
                        line = now_line()
                        tiny.add(tu["id"])
                        results.append((tu["id"], line, False))
                        await emit_tool_result(room, tu["id"], "now", True,
                                               line)
                        continue
                    if meta and tu["name"] == "set_reminder":
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        line, bad = await arm_reminder(room, inp)
                        tiny.add(tu["id"])
                        results.append((tu["id"], line, bad))
                        await emit_tool_result(room, tu["id"], "set_reminder",
                                               not bad, line)
                        continue
                    if meta and tu["name"] == "set_turn_detection":
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        got = clamp_tuning({
                            "silence_duration_ms": inp.get("silence_ms"),
                            "threshold": inp.get("threshold")})
                        tiny.add(tu["id"])
                        if not got:
                            line = ("nothing usable: silence_ms is 50-5000, "
                                    "threshold is 0-1")
                            results.append((tu["id"], line, True))
                            await emit_tool_result(room, tu["id"],
                                                   "set_turn_detection",
                                                   False, line)
                            continue
                        # Merge, as the user tune path does for voice and
                        # rate: a key this call does not carry keeps its
                        # current value.
                        room.turn.update(got)
                        await apply_voice_settings(room)
                        await room_broadcast(room, tuned_frame(room))
                        line = ", ".join(f"{k} {v}" for k, v
                                         in sorted(room.turn.items()))
                        results.append((tu["id"], line, False))
                        await emit_tool_result(room, tu["id"],
                                               "set_turn_detection", True,
                                               line)
                        continue
                    if meta and tu["name"] in ("hold", "resume"):
                        room.auto = tu["name"] == "resume"
                        await room_broadcast(room, {"t": "auto",
                                                    "on": room.auto})
                        tiny.add(tu["id"])
                        line = ("answering again" if room.auto else
                                "holding: listening without answering")
                        results.append((tu["id"], line, False))
                        await emit_tool_result(room, tu["id"], tu["name"],
                                               True, line)
                        continue
                    if meta and tu["name"] == "chime":
                        await room_broadcast(room, {"t": "chime"})
                        tiny.add(tu["id"])
                        results.append((tu["id"], "chimed", False))
                        await emit_tool_result(room, tu["id"], "chime", True,
                                               "chimed")
                        continue
                    if meta and UPSTREAM_HOSTS and tu["name"] == "ocr":
                        # Blocking upstream reads run off the loop, as the
                        # web tools do. Never tiny: OCR text can be pages,
                        # so history elision must be able to reach it.
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        held = list(room.recent_images)
                        which = inp.get("which")
                        if which is None:
                            pick = held
                        else:
                            try:
                                which = int(which)
                            except (TypeError, ValueError):
                                which = 0
                            pick = ([held[-which]]
                                    if 1 <= which <= len(held) else [])
                        if not pick:
                            content, is_err = ("no recent pictures to read",
                                               True)
                        elif which is None:
                            content = await loop.run_in_executor(
                                None, ocr_captures, pick)
                            is_err = False
                        else:
                            try:
                                content = await loop.run_in_executor(
                                    None, ocr_image, *pick[0])
                                is_err = False
                            except Exception as e:
                                content, is_err = str(e), True
                        results.append((tu["id"], content, is_err))
                        await emit_tool_result(room, tu["id"], "ocr",
                                               not is_err, content)
                        continue
                    if (meta and TRAJECTORY is not None
                            and tu["name"] == "remember"):
                        note = str((tu.get("input") or {})
                                   .get("text") or "").strip()
                        tiny.add(tu["id"])
                        if not note:
                            line, bad = "text is required", True
                        else:
                            try:
                                await TRAJECTORY.add_note(room.name, note)
                                await refresh_notes(room)
                                line, bad = "remembered", False
                            except Exception as e:
                                line, bad = f"could not store it: {e}", True
                        results.append((tu["id"], line, bad))
                        await emit_tool_result(room, tu["id"], "remember",
                                               not bad, line)
                        continue
                    if (meta and TRAJECTORY is not None
                            and tu["name"] == "recall"):
                        query = str((tu.get("input") or {})
                                    .get("query") or "")
                        try:
                            found = await TRAJECTORY.recall(room.name, query)
                            line = ("\n".join(found) if found
                                    else "nothing stored matches that")
                            bad = False
                        except Exception as e:
                            line, bad = f"recall failed: {e}", True
                        results.append((tu["id"], line, bad))
                        await emit_tool_result(room, tu["id"], "recall",
                                               not bad, line)
                        continue
                    if (meta and TRAJECTORY is not None
                            and tu["name"] == "compact"):
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        summary = str(inp.get("summary") or "").strip()
                        tiny.add(tu["id"])
                        if not summary:
                            line, bad = "summary is required", True
                        else:
                            try:
                                keep = max(1, int(inp.get("keep_last", 6)))
                            except (TypeError, ValueError):
                                keep = 6
                            dropped = compact_history(room, summary, keep,
                                                      turn_user_at)
                            if dropped:
                                turn_user_at -= dropped
                                await record_event(room, 'compact',
                                                   'assistant', summary)
                                await refresh_notes(room)
                            line = (f"compacted {dropped} messages into "
                                    "the summary" if dropped else
                                    "nothing old enough to compact")
                            bad = False
                        results.append((tu["id"], line, bad))
                        await emit_tool_result(room, tu["id"], "compact",
                                               not bad, line)
                        continue
                    if meta and FETCH_PROXY and (
                            tu["name"] == "fetch_url"
                            or (tu["name"] == "web_search" and KAGI_KEY)):
                        # A refused URL, a dead proxy or an upstream 500
                        # costs the call as an is_error result, never the
                        # turn.
                        inp = tu.get("input")
                        inp = inp if isinstance(inp, dict) else {}
                        key = ("query" if tu["name"] == "web_search"
                               else "url")
                        arg = str(inp.get(key) or "").strip()
                        if not arg:
                            content, is_err = f"{key} is required", True
                        else:
                            fn = (kagi_search if tu["name"] == "web_search"
                                  else fetch_url_text)
                            try:
                                content = await loop.run_in_executor(
                                    None, fn, arg)
                                is_err = False
                            except Exception as e:
                                content, is_err = str(e), True
                        results.append((tu["id"], content, is_err))
                        await emit_tool_result(room, tu["id"], tu["name"],
                                               not is_err, content)
                        continue
                    await room_broadcast(room, {"t": "tool", "id": tu["id"],
                                                "name": tu["name"],
                                                "input": tu["input"]})
                    r = await call_bridge_tool(room, tu)
                    content = str(r.get("content", ""))[:100000]
                    is_err = bool(r.get("is_error"))
                    results.append((tu["id"], content, is_err))
                    await emit_tool_result(room, tu["id"], tu["name"],
                                           not is_err, content)
                msgs = backend.results_to_messages(results)
                room.history.extend(msgs)
                for holder in turn_result_holders(msgs):
                    tid = holder.get("tool_use_id") or holder.get("tool_call_id")
                    turn_results.append({"step": step, "holder": holder,
                                         "skip": tid in tiny})
                if ended:
                    if said:
                        # The says were rendered and voiced as they happened;
                        # "spoken" tells the client to close the turn without
                        # another bubble or its own TTS.
                        await room_broadcast(room, {"t": "chat_final",
                            "text": "\n".join(said), "spoken": True,
                            "tag": resp.get("traj_tag")})
                        return
                    # end_turn with nothing said: nothing was rendered or
                    # voiced yet, so the log closes as an ordinary reply.
                    text_out = "\n".join(log)
                    await speak_text(room, text_out)
                    stamp_replay_tag(resp)
                    await record_event(room, 'final', 'assistant', text_out,
                                       resp.get("traj_tag"))
                    await room_broadcast(room, {"t": "chat_final",
                        "text": text_out or "(done)",
                        "tag": resp.get("traj_tag")})
                    return
            # The budget is spent, but everything read on the way there is
            # still in history: one tool-free call turns it into an answer,
            # which is worth more to the reader than "(stopped)" on top of
            # eight useful reads.
            nudge(room.history,
                  "The tool budget for this turn is spent. Answer now from "
                  "what you have already read, and name what you did not "
                  "get to.")
            elide_turn_results(turn_results)
            resp = await call_agent(room, backend, system, None, agent,
                                    on_delta, False, buf, pending, None,
                                    on_think, think)
            room.history.append(resp["assistant"])
            if meta or not on_delta:
                await speak_text(room, resp["text"])
            stamp_replay_tag(resp)
            await record_event(room, 'final', 'assistant', resp["text"],
                               resp.get("traj_tag"))
            await room_broadcast(room, {"t": "chat_final", "text": resp["text"]
                                        or "(stopped: tool-call limit reached)",
                                        "tag": resp.get("traj_tag")})
        except Exception as e:
            print(f"\033[33m[AGENT]\033[0m {room.name}: {e}")
            # A turn that died with images aboard must not leave them in
            # history: every later call would re-send them and fail the same
            # way, bricking the room until a reset. The words stay, the
            # pictures go. (Observed live: an OCR-bridge outage plus one
            # image turned every following turn into the same 400.)
            strip_history_images(room, turn_user_at)
            await room_broadcast(room, {"t": "chat_err", "e": str(e)})
        finally:
            room.meta_turn = False

async def answer_models(ws, asked):
    """The listing runs as its own task: awaiting it inline would stall every
    later message on this socket behind a slow model host's timeout."""
    try:
        models = await asyncio.get_running_loop().run_in_executor(
            None, list_models, asked)
        payload = {"t": "models", "models": models, "host": asked["host"]}
    except Exception as e:
        payload = {"t": "models", "models": [], "e": str(e)[:200]}
    try:
        await ws.send(json.dumps(payload))
    except websockets.exceptions.ConnectionClosed:
        pass

async def answer_server_status(ws, agent):
    """One t:server_status reply on the asking socket only, dispatched as its
    own task like answer_models so a slow upstream never stalls the receive
    loop. Every field degrades alone -- a dead model host or audio upstream
    reads as an empty list, never an error frame -- and the key itself never
    rides along, only hasKey. The three upstream reads run serially: status
    is a rare settings-sheet query, and serial keeps one probe's failure from
    tangling with another's."""
    loop = asyncio.get_running_loop()
    try:
        models = await loop.run_in_executor(None, list_models, agent)
    except Exception as e:
        print(f"\033[33m[STATUS]\033[0m models {agent['host']}: {e}")
        models = []
    audio = await loop.run_in_executor(None, list_audio_models)
    try:
        voices = await voices_cached()
    except Exception:
        voices = []
    payload = {
        "t": "server_status",
        "agent": {"api": agent["api"], "host": agent["host"],
                  "model": agent["model"], "hasKey": bool(agent["key"])},
        "models": models,
        "audio": {"configured": to_http_target(SPEACHES_URL or SPEACHES_WS)
                                is not None,
                  "models": audio, "voices": voices},
        "features": {"trajectory": TRAJECTORY is not None,
                     "web": bool(FETCH_PROXY), "meta": META_ON},
    }
    try:
        await ws.send(json.dumps(payload))
    except websockets.exceptions.ConnectionClosed:
        pass

def field(msg, name):
    """One text field off a client message, whatever arrived. A JSON document
    can put a bool or a number where a string belongs, and `(x or "").strip()`
    raises AttributeError on those -- outside the ConnectionClosed the receive
    loop catches, so a single stray field dropped the whole socket."""
    v = msg.get(name)
    return '' if v is None or isinstance(v, (dict, list)) else str(v).strip()

def resolve_agent_config(msg):
    """Host allowlist and key scoping for a submitted or draft agent config.
    The deployment key is scoped to its configured host; a custom host must
    bring its own credential. Returns (config, error)."""
    api = field(msg, "api").lower()
    host = field(msg, "host") or AGENT_HOST
    if host not in AGENT_ALLOWED_HOSTS:
        return None, f"Model host {host} is not allowed by this portal server."
    supplied = field(msg, "key")
    think = field(msg, "think").lower()
    return {
        "api": api if api in BACKENDS else AGENT_API,
        "host": host,
        "model": field(msg, "model") or AGENT_MODEL,
        "key": supplied if host != AGENT_HOST else supplied or AGENT_KEY,
        "think": think == "on" if think in ("on", "off") else AGENT_THINK,
    }, None

HISTORY_REPLAY_ITEMS = 20

# The client packs attached files onto the wire text as "[file NAME]" header
# lines each followed by the file body, blocks joined -- and appended to any
# typed text -- with a blank line (static/index.html send()). Anchored to
# that shape: a header only counts at the start of the text or after a blank
# line, and it must fill its whole line, so a mid-sentence "[file x]" mention
# is left alone.
FILE_BLOCK_HEADER = re.compile(r"(?:\A|\n\n)\[file ([^\n]+)\](?=\n|\Z)")

def collapse_file_blocks(text):
    """The replay counterpart of the client's live display: packed file
    blocks never render -- the typed text keeps its place and the blocks
    become the same short label the sender saw, '(2 files: a.txt, b.md)'."""
    m = FILE_BLOCK_HEADER.search(text)
    if not m:
        return text
    names = FILE_BLOCK_HEADER.findall(text[m.start():])
    label = "(%d file%s: %s)" % (
        len(names), "" if len(names) == 1 else "s", ", ".join(names))
    typed = text[:m.start()].strip()
    return "%s %s" % (typed, label) if typed else label

def strip_history_images(room, at):
    """Drop image parts from one history entry, keeping its words. Content
    lists only -- plain-string entries carry no images by construction."""
    try:
        msg = room.history[at]
    except (IndexError, TypeError):
        return
    content = msg.get("content") if isinstance(msg, dict) else None
    if not isinstance(content, list):
        return
    kept = [b for b in content if not (isinstance(b, dict)
            and b.get("type") in ("image", "image_url"))]
    if len(kept) == len(content):
        return
    kept.append({"type": "text",
                 "text": "[a picture was attached here but could not be processed]"})
    msg["content"] = kept

def visible_text(m):
    """What a person saw of one history entry, else ''. Entries are plain
    strings or content lists depending on backend, so anything that is not
    user/assistant text (tool machinery, images, thinking) reads as empty --
    a tool_result-only user message contributes nothing. User entries also
    trade their packed file blocks for the label the sender's own client
    showed, so a join replay never dumps file bodies into the log."""
    if not isinstance(m, dict) or m.get("role") not in ("user", "assistant"):
        return ""
    content = m.get("content")
    if isinstance(content, list):
        text = " ".join(b.get("text", "") for b in content
                        if isinstance(b, dict) and b.get("type") == "text")
    else:
        text = content if isinstance(content, str) else ""
    text = text.strip()
    return collapse_file_blocks(text) if m.get("role") == "user" else text

def visible_history(history):
    """The joining client's replay: only what a person saw as conversation,
    each final's trajectory tag riding along from the entry it was stamped
    on (stamp_replay_tag), so the replay never has to guess which turn a
    bubble came from."""
    items = []
    for m in history:
        text = visible_text(m)
        if not text:
            continue
        item = {"role": m["role"], "text": text}
        if m.get("tag"):
            item["tag"] = m["tag"]
        items.append(item)
    return items[-HISTORY_REPLAY_ITEMS:]

async def attach_feedback(room, items):
    """Re-arm thumbs on a history replay: each assistant item already
    carries the tag its turn stamped on the live history entry -- a rewind
    that truncated the history took the discarded turns' tags with it, so a
    surviving bubble with the same wording as a discarded one keeps its own
    tag -- and here it gains that tag's newest recorded verdict, looked up
    per tag so a verdict never ages out behind later feedback. No store
    means bare, thumbless items by construction (nothing stamped tags), and
    a store failure costs the pills, never the replay."""
    wanted = [it["tag"] for it in items if it.get("tag")]
    if TRAJECTORY is None or not wanted:
        return items
    try:
        labels = await TRAJECTORY.feedback_labels(room.name, wanted)
    except Exception as e:
        print(f"\033[33m[TRAJ]\033[0m {room.name}: feedback_labels: {e}")
        return items
    for it in items:
        tag = it.get("tag")
        if tag in labels:
            it["fb"] = labels[tag]
    return items

def dangling_tools(m):
    """Whether ending the history on `m` strands a tool round: an assistant
    turn whose tool_use blocks (or OpenAI tool_calls) would have no results
    after the cut. Results themselves always follow their call, so a prefix
    can only dangle forward, never backward."""
    if not isinstance(m, dict):
        return False
    if m.get("tool_calls"):
        return True
    c = m.get("content")
    return isinstance(c, list) and any(
        isinstance(b, dict) and b.get("type") == "tool_use" for b in c)

def rewind_history(room, at):
    """Truncate the live history to visible item `at` -- the same items, in
    the same window, that visible_history sends -- keeping everything up to
    and including it. The cut then walks back past any tail that ends on a
    dangling tool_use, so both backend shapes stay valid (compact_history
    guards its cut the same way). Only the live history rewinds; a trajectory
    store keeps the full past. Returns the item rewound to, else None when
    `at` names nothing."""
    pos = [i for i, m in enumerate(room.history) if visible_text(m)]
    pos = pos[-HISTORY_REPLAY_ITEMS:]
    if isinstance(at, bool) or not isinstance(at, int) or not 0 <= at < len(pos):
        return None
    target = room.history[pos[at]]
    item = {"role": target["role"], "text": visible_text(target)}
    end = pos[at] + 1
    while end > 0 and dangling_tools(room.history[end - 1]):
        end -= 1
    del room.history[end:]
    return item

async def chat_client_handler(ws, room):
    room.clients.add(ws)
    agent = default_agent_config()
    models_task = None
    status_task = None
    await ws.send(json.dumps(bridge_status_msg(room)))
    await ws.send(json.dumps(config_status(agent)))
    # The joining socket only, never a broadcast: the room's recent visible
    # conversation, so a second client does not arrive blind. An empty room
    # sends no frame at all.
    items = await attach_feedback(room, visible_history(room.history))
    if items:
        await ws.send(json.dumps({"t": "history", "items": items}))
    try:
        async for message in ws:
            if isinstance(message, bytes):
                continue
            try:
                msg = json.loads(message)
            except ValueError:
                continue
            if msg.get("t") == "chat":
                text = field(msg, "text")
                images = collect_images(msg.get("images"))
                capture = msg.get("capture")
                if capture not in CAPTURE_MODES:
                    capture = CAPTURE_MODE_DEFAULT
                # A capture with no question is a turn too ("what is this?"),
                # so images alone are enough to start one.
                if text or images:
                    # answer defaults true so a client that predates the brain
                    # button keeps its old behaviour exactly.
                    spawn(agent_turn(room, text, agent, images, capture,
                                     answer=bool(msg.get("answer", True))))
            elif msg.get("t") == "feedback":
                tag = field(msg, "tag")
                label = field(msg, "label")
                # good/bad is the whole vocabulary on purpose: the label
                # feeds a training filter, and a filter keyed on an open
                # string set silently trains on typos.
                if tag and label in ("good", "bad"):
                    spawn(send_feedback(room, agent, tag, label))
            elif msg.get("t") == "generate":
                # The brain button: answer what is already recorded. Both
                # refusals are states the button is not supposed to be
                # offered in, so they say what is wrong rather than quietly
                # starting a turn that answers the wrong thing.
                if room.turn_lock.locked():
                    await ws.send(json.dumps({"t": "chat_err", "e":
                        "a turn is already running -- wait for it to finish"}))
                    continue
                last = room.history[-1] if room.history else None
                if not (isinstance(last, dict) and last.get("role") == "user"):
                    await ws.send(json.dumps({"t": "chat_err", "e":
                        "there is no unanswered message to respond to"}))
                    continue
                spawn(agent_turn(room, None, agent))
            elif msg.get("t") == "reset":
                # Guarded like the rewind below it, and for the same reason:
                # a clear landing mid-turn lets the running agent_turn append
                # its assistant message to an empty history, and an
                # assistant-first history is what compact_history documents
                # the API as rejecting. The room would then answer nothing
                # until someone reset it again.
                if room.turn_lock.locked():
                    await ws.send(json.dumps({"t": "chat_err", "e":
                        "a turn is still running -- wait for it to finish, "
                        "then reset"}))
                    continue
                room.history.clear()
                await ws.send(json.dumps({"t": "reset_ok"}))
                # Every other client is still rendering a log the server no
                # longer has; rewind tells them all, and so does this.
                await room_broadcast(room, {"t": "history", "items": [],
                                            "reset": True})
            elif msg.get("t") == "rewind":
                # Not queued behind the lock on purpose: a rewind decided
                # before the running turn's answer would land after it and
                # silently throw that answer away.
                if room.turn_lock.locked():
                    await ws.send(json.dumps({"t": "chat_err", "e":
                        "a turn is still running -- wait for it to finish, "
                        "then rewind"}))
                    continue
                item = rewind_history(room, msg.get("at"))
                if item is None:
                    await ws.send(json.dumps({"t": "chat_err", "e":
                        "that message is not in the visible history, so "
                        "there is nothing to rewind to"}))
                    continue
                await record_event(room, 'rewind', item["role"], item["text"])
                # reset:true tells every client, joined or mid-session, to
                # drop its log and re-render from these items.
                await room_broadcast(room, {
                    "t": "history", "items": await attach_feedback(
                        room, visible_history(room.history)),
                    "reset": True})
            elif msg.get("t") == "models":
                # Answered on this socket only, against the agent config in
                # force here -- the per-connection override when one was set.
                # A request carrying api/host/key fields is a draft: the
                # settings sheet asking for the fields as edited, before any
                # t:config saved them, under the same host allowlist and
                # key-scoping rules as t:config itself.
                if any(field(msg, k) for k in ("api", "host", "key")):
                    asked, err = resolve_agent_config(msg)
                    if err:
                        await ws.send(json.dumps({
                            "t": "models", "models": [], "e": err}))
                        continue
                    asked["model"] = agent["model"]
                else:
                    asked = dict(agent)
                # At most one listing in flight per socket: a new request
                # supersedes the old one, so a slow host cannot pile up a
                # queue of stale answers behind it.
                if models_task is not None and not models_task.done():
                    models_task.cancel()
                models_task = spawn(answer_models(ws, asked))
            elif msg.get("t") == "server_status":
                # The settings sheet's whole-server snapshot, answered on
                # this socket only against the agent config in force here.
                # Superseded like the models listing: a new query cancels
                # the one still probing.
                if status_task is not None and not status_task.done():
                    status_task.cancel()
                status_task = spawn(answer_server_status(ws, dict(agent)))
            elif msg.get("t") == "config":
                cfg, err = resolve_agent_config(msg)
                if err:
                    await ws.send(json.dumps({"t": "config_err", "e": err}))
                    continue
                agent = cfg
                await ws.send(json.dumps(config_status(agent)))
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        if models_task is not None:
            models_task.cancel()
        if status_task is not None:
            status_task.cancel()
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
                allowed = READ_ONLY_BRIDGE_TOOLS | EXEC_BRIDGE_TOOLS | (
                    WRITE_BRIDGE_TOOLS if msg.get("write") else frozenset())
                room.tools = [t for t in tools if isinstance(t, dict)
                              and t.get("name") in allowed
                              and t.get("input_schema")]
                room.root = str(msg.get("root") or "")[:64]
                room.write = any(t.get("name") in WRITE_BRIDGE_TOOLS
                                 for t in room.tools)
                caps = msg.get("caps", [])
                room.caps = [c for c in caps
                             if isinstance(c, str) and len(c) <= 16][:8] \
                    if isinstance(caps, list) else []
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
            room.root = ""
            room.write = False
            room.caps = []
            for fut in room.pending.values():
                if not fut.done():
                    fut.set_result({"content": "Console bridge disconnected.",
                                    "is_error": True})
            await room_broadcast(room, bridge_status_msg(room))
        print(f"\033[33m[BRIDGE]\033[0m room '{room.name}' disconnected")

def tools_snapshot(room):
    """What a tools-lane client needs to drive the bridge itself: the full
    advertised tool documents, not just the names bridge_status_msg carries."""
    return {"t": "tools", "connected": room.bridge is not None,
            "root": room.root, "write": room.write, "tools": room.tools}

TOOLS_LANE_SEQ = iter(range(1, 1 << 62)).__next__

async def tools_call(room, ws, msg):
    """One lane call, spawned per message so a slow bridge tool (or one
    parked at the bridge's approval prompt) never blocks the next call."""
    cid = str(msg.get("id") or "")[:128]
    name = str(msg.get("name") or "")
    inp = msg.get("input") if isinstance(msg.get("input"), dict) else {}
    if any(t.get("name") == name for t in room.tools):
        # The lane shares room.pending with agent turns, whose ids are
        # model-issued; a lane-owned id can never collide with those.
        block = {"id": "lane-%d" % TOOLS_LANE_SEQ(), "name": name,
                 "input": inp}
        res = await call_bridge_tool(room, block)
    else:
        res = {"content": "Unknown tool %r -- the bridge advertises: %s"
               % (name, ", ".join(t.get("name", "?") for t in room.tools)
                  or "nothing (no bridge connected)"),
               "is_error": True}
    try:
        await ws.send(json.dumps({"t": "result", "id": cid,
                                  "content": res.get("content", ""),
                                  "is_error": bool(res.get("is_error"))}))
    except Exception:
        pass

async def tools_handler(ws, room):
    """?intent=tools: direct per-call access to the room's console bridge,
    for machine clients (the portal-mcp shim) that want the files without an
    LLM in between. Grants nothing a chat client could not already obtain by
    instructing the room's agent: the callable set is exactly what the bridge
    advertised, and exec tools still stop at the bridge's own ask gate. The
    socket joins room.clients so bridge status changes arrive as they
    happen; a client re-requests {"t": "tools"} for fresh schemas."""
    print(f"\033[33m[TOOLS]\033[0m lane opened on room '{room.name}'")
    room.clients.add(ws)
    try:
        await ws.send(json.dumps(tools_snapshot(room)))
        async for message in ws:
            if isinstance(message, bytes):
                continue
            try:
                msg = json.loads(message)
            except ValueError:
                continue
            if msg.get("t") == "tools":
                await ws.send(json.dumps(tools_snapshot(room)))
            elif msg.get("t") == "call":
                spawn(tools_call(room, ws, msg))
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        room.clients.discard(ws)
        print(f"\033[33m[TOOLS]\033[0m lane closed on room '{room.name}'")

TUNING = {
    # name: (lowest, highest) accepted by the realtime upstream. Anything
    # outside is clamped rather than refused: a slider that silently stops
    # working is worse than one that stops moving.
    'threshold': (0.0, 1.0),
    'prefix_padding_ms': (0, 1000),
    'silence_duration_ms': (50, 5000),
}
VOICE_OK = re.compile(r'^[A-Za-z0-9_.-]{1,40}$')

def clamp_tuning(msg):
    """The turn-detection subset a browser may set, clamped to what the
    upstream accepts. Absent and unparseable keys are simply left out."""
    out = {}
    for name, (low, high) in TUNING.items():
        if msg.get(name) in (None, ''):
            continue
        try:
            v = float(msg[name])
        except (TypeError, ValueError):
            continue
        v = max(low, min(high, v))
        out[name] = v if name == 'threshold' else int(round(v))
    return out

def session_payload(room):
    turn = {"type": "server_vad", "create_response": False,
            "interrupt_response": True}
    turn.update(room.turn)
    session = {"turn_detection": turn,
               "input_audio_format": "pcm16",
               "output_audio_format": "pcm16"}
    if room.tts_voice:
        session["voice"] = room.tts_voice
    session["speed"] = room.tts_rate
    return {"type": "session.update", "session": session}

RATE_RANGE = (0.5, 2.0)

def clamp_rate(v):
    """Raises on a value that is not a number at all; clamps the rest."""
    return max(RATE_RANGE[0], min(RATE_RANGE[1], float(v)))

def tuned_frame(room):
    return {"t": "tuned", **room.turn, "voice": room.tts_voice,
            "rate": room.tts_rate}

async def apply_voice_settings(room):
    """Push the room's voice/rate/turn-detection to the live upstream session
    when one exists. Best-effort: a lane that opens later sends
    session_payload itself, so the settings survive reconnects and eviction
    either way."""
    up = room.voice
    if up is None:
        return
    try:
        await up.send(json.dumps(session_payload(room)))
    except Exception:
        pass

async def drop_speech(up, q, done):
    """Silence now: nothing queued survives, and the response being spoken is
    cancelled. A response cancelled before its brackets opened never reports
    done, so the one-outstanding gate is reopened here rather than waited on."""
    while not q.empty():
        q.get_nowait()
    await up.send(json.dumps({"type": "response.cancel"}))
    done.set()

async def voice_up(ws, up, room, q, done, listen=False):
    """Browser PCM16 24 kHz mono -> input_audio_buffer.append. Binary frames
    are not accepted on the realtime socket, so base64 is the only path. Text
    frames carry the mic owner's switches: auto-answer decides whether a
    finished utterance runs the agent, speak decides whether replies come back
    as audio at all, and speak_stop cuts the reply being spoken right now.
    A listen lane is playback-only: its binary frames are dropped so nothing
    it sends can reach the transcriber, and auto belongs to the mic owner, so
    a listen lane may not flip it either."""
    try:
        async for message in ws:
            if isinstance(message, bytes) and message:
                if listen:
                    continue
                await up.send(json.dumps({
                    "type": "input_audio_buffer.append",
                    "audio": base64.b64encode(message).decode('ascii')}))
            elif isinstance(message, str):
                try:
                    msg = json.loads(message)
                except ValueError:
                    continue
                kind = msg.get("t")
                if kind == "auto":
                    if not listen:
                        room.auto = bool(msg.get("on"))
                elif kind == "speak":
                    room.speak_on = bool(msg.get("on"))
                    if not room.speak_on:
                        await drop_speech(up, q, done)
                elif kind == "speak_stop":
                    await drop_speech(up, q, done)
                elif kind == "tune":
                    # A settings save merges: a key the message does not
                    # carry keeps its current value, so a rate or voice the
                    # agent set through tune_voice is not silently reset.
                    room.turn = clamp_tuning(msg)
                    if "voice" in msg:
                        voice = field(msg, "voice")
                        room.tts_voice = voice if VOICE_OK.match(voice) else ''
                    if "rate" in msg:
                        try:
                            room.tts_rate = clamp_rate(msg["rate"])
                        except (TypeError, ValueError):
                            pass
                    await apply_voice_settings(room)
                    await ws.send(json.dumps(tuned_frame(room)))
    except websockets.exceptions.ConnectionClosed:
        pass

async def voice_down(ws, up, room, q, done):
    """speaches -> browser: audio as binary frames, VAD edges, partial
    transcripts and cancellation as JSON control frames, and each finished
    transcript into the agent loop."""
    heard = {}
    try:
        async for message in up:
            if isinstance(message, bytes):
                continue
            try:
                ev = json.loads(message)
            except ValueError:
                continue
            typ = ev.get("type")
            if typ == "response.output_audio.delta":
                try:
                    pcm = base64.b64decode(ev.get("delta") or "")
                except Exception:
                    continue
                if pcm:
                    await ws.send(pcm)
            elif typ in ("conversation.item.input_audio_transcription.delta",
                         "input_audio_buffer.partial_transcription"):
                # Two spellings of the same thing: the realtime API streams
                # deltas to append, speaches replaces the whole partial.
                item = ev.get("item_id") or ""
                if typ.endswith(".delta"):
                    said = heard.get(item, "") + (ev.get("delta") or "")
                else:
                    said = ev.get("transcript") or ev.get("text") or ""
                heard[item] = said
                if said.strip():
                    await ws.send(json.dumps({"t": "partial", "text": said}))
            elif typ == "conversation.item.input_audio_transcription.completed":
                heard.pop(ev.get("item_id") or "", None)
                said = (ev.get("transcript") or "").strip()
                if not said:
                    # VAD heard speech that transcribed to nothing; say so, or
                    # the browser is left showing a partial that never lands.
                    await ws.send(json.dumps({"t": "heard_nothing"}))
                elif room.auto:
                    await room_broadcast(room, {"t": "chat_user", "text": said})
                    spawn(agent_turn(room, said))
                else:
                    await ws.send(json.dumps({"t": "dictated", "text": said}))
            elif typ == "input_audio_buffer.speech_started":
                heard.clear()
                await ws.send(json.dumps({"t": "speech_started"}))
            elif typ == "input_audio_buffer.speech_stopped":
                await ws.send(json.dumps({"t": "speech_stopped"}))
            elif typ == "response.done":
                status = (ev.get("response") or {}).get("status") or ""
                if status == "cancelled":
                    while not q.empty():
                        q.get_nowait()
                    await ws.send(json.dumps({"t": "speak_cancelled"}))
                done.set()
            elif typ == "error":
                err = ev.get("error") or {}
                print(f"\033[33m[AUDIO]\033[0m {room.name}: upstream "
                      f"{err.get('code')} {err.get('message')}")
                done.set()
    except websockets.exceptions.ConnectionClosed:
        pass

async def voice_speak(ws, up, room, q, done):
    """At most one outstanding response: a second response.create while one is
    open is rejected, and the rejected item is then spoken out of order later.
    A response cancelled before its brackets opened emits no response.done at
    all, so the gate falls back on a timeout.

    Each chunk is announced before it is synthesised, so the browser can follow
    the reply's audio through the text it is reading."""
    seq = 0
    try:
        while True:
            text = await q.get()
            if not text.strip():
                continue
            seq += 1
            done.clear()
            await ws.send(json.dumps({"t": "speaking", "text": text}))
            item_id = f"portal_item_{seq}"
            await up.send(json.dumps({
                "type": "conversation.item.create",
                "event_id": f"portal_spk_{seq}",
                "item": {"id": item_id, "type": "message", "role": "assistant",
                         "status": "completed",
                         "content": [{"type": "output_text", "text": text}]}}))
            await up.send(json.dumps({"type": "response.create",
                                      "event_id": f"portal_rsp_{seq}",
                                      "response": {"speak_item_id": item_id}}))
            try:
                await asyncio.wait_for(done.wait(), SPEAK_TIMEOUT)
            except asyncio.TimeoutError:
                print(f"\033[33m[AUDIO]\033[0m {room.name}: speak {seq} timed out")
            if q.empty():
                await ws.send(json.dumps({"t": "speak_idle"}))
    except websockets.exceptions.ConnectionClosed:
        pass

async def evict_lane(ws, by):
    """Best-effort: name the kind of lane that displaced this one, then close."""
    try:
        await ws.send(json.dumps({"t": "evicted", "by": by}))
    except Exception:
        pass
    try:
        await ws.close()
    except Exception:
        pass

async def audio_handler(ws, room, listen=False):
    if not SPEACHES_WS:
        await ws.send(json.dumps({"t": "audio_err", "e":
            "no realtime upstream configured -- set PORTAL_SPEACHES_WS"}))
        return
    print(f"\033[33m[AUDIO]\033[0m connected to room '{room.name}'"
          + (" (listen)" if listen else ""))
    # The claim is atomic on the event loop: no await between reading the old
    # lane and installing the new one, so two racing connections converge to
    # exactly one live lane. A mic lane may evict any lane; a listen lane may
    # not evict a live mic -- the newcomer is refused instead, leaving the
    # mic lane's queue and upstream untouched.
    old = room.audio
    if old is not None and listen and not room.audio_listen:
        await evict_lane(ws, "mic")
        return
    # A listen lane counts as room.audio on purpose: the user is in the voice
    # scenario, so replies stay voiced upstream and meta mode stays on. It
    # also means the newest lane, mic or listen, is the only queue consumer:
    # each lane's tasks hold their own queue and gate, so an evicted lane
    # still winding down cannot steal a chunk or open the new lane's gate.
    room.audio = ws
    room.audio_listen = listen
    room.speak_q = asyncio.Queue()
    room.speak_done = asyncio.Event()
    q, done = room.speak_q, room.speak_done
    room.speak_on = True
    if old is not None:
        await evict_lane(old, "listen" if listen else "mic")
    url = SPEACHES_WS + '/v1/realtime?intent=conversation'
    kw = {'max_size': None}
    if url.startswith('wss://'):
        kw['ssl'] = SSL_CTX
    tasks = []
    up = None
    try:
        up = await ws_connect(url, **kw)
        room.voice = up
        await up.send(json.dumps(session_payload(room)))
        tasks = [asyncio.create_task(voice_up(ws, up, room, q, done, listen)),
                 asyncio.create_task(voice_down(ws, up, room, q, done)),
                 asyncio.create_task(voice_speak(ws, up, room, q, done))]
        finished, _ = await asyncio.wait(tasks,
                                         return_when=asyncio.FIRST_COMPLETED)
        for t in finished:
            if not t.cancelled() and t.exception():
                raise t.exception()
    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"\033[33m[AUDIO]\033[0m {room.name}: {e}")
        try:
            await ws.send(json.dumps({"t": "audio_err", "e": str(e)}))
        except Exception:
            pass
    finally:
        for t in tasks:
            t.cancel()
        if up is not None:
            try:
                await up.close()
            except Exception:
                pass
        if room.voice is up:
            room.voice = None
        if room.audio is ws:
            room.audio = None
        print(f"\033[33m[AUDIO]\033[0m room '{room.name}' disconnected")

def first_header(request, name):
    """The first value of a header, tolerating a duplicate.

    websockets' Headers.get() raises MultipleValuesError when a header
    arrives twice, which is a crash rather than a refusal: a proxy that sets
    Host on top of one already forwarded made every browser handshake fail
    with a 500 while curl, sending no Origin, sailed past the check that
    reads it."""
    values = request.headers.get_all(name)
    return values[0] if values else None


def origin_ok(request):
    """Whether this handshake's Origin may open a socket here. Compared
    against the request's own Host rather than a configured name, so a portal
    reached under several names, or on a laptop at 127.0.0.1, needs no
    configuration to keep working -- only a genuinely cross-origin page is
    refused. A proxy must therefore pass the original Host through
    (proxy_set_header Host $host); one that rewrites it to the upstream
    address makes every browser session look cross-origin, and the name it
    does send belongs in PORTAL_ALLOWED_ORIGINS."""
    origin = first_header(request, "Origin")
    if origin is None:
        return True
    o = origin.strip().lower().rstrip('/')
    if o in ALLOWED_ORIGINS:
        return True
    host = (first_header(request, "Host") or '').strip().lower()
    return bool(host) and urlparse(o).netloc == host

def _json_response(status, obj):
    body = json.dumps(obj).encode()
    headers = websockets.datastructures.Headers([
        ('Content-Type', 'application/json'),
        ('Content-Length', str(len(body))),
        ('Cache-Control', 'no-store'),
    ])
    return websockets.http11.Response(status, 'OK' if status == 200 else 'Error', headers, body)


OCR_PAGE_EXTS = (('.png', 'image/png'), ('.jpg', 'image/jpeg'),
                 ('.jpeg', 'image/jpeg'), ('.webp', 'image/webp'),
                 ('.gif', 'image/gif'))


def ocr_page_ext(media_type):
    for ext, mt in OCR_PAGE_EXTS:
        if mt == media_type:
            return ext
    return '.png'


def ocr_feedback_http(path):
    """Read side of the ocr-feedback store: the document library and the
    reopen path for /ocr-read. Absent PORTAL_DATA_DIR means no store, so
    every route answers an empty-but-valid shape rather than an error."""
    if not DATA_DIR:
        if path == '/ocr-feedback/index':
            return _json_response(200, {'docs': [], 'store': False})
        return _json_response(404, {'error': 'no data store (PORTAL_DATA_DIR unset)'})
    fb_dir = os.path.join(DATA_DIR, 'ocr-feedback')
    pages_dir = os.path.join(fb_dir, 'pages')
    fb_path = os.path.join(fb_dir, 'feedback.jsonl')

    def rows():
        try:
            with open(fb_path) as f:
                return [json.loads(l) for l in f if l.strip()]
        except (OSError, ValueError):
            return []

    if path == '/ocr-feedback/index':
        docs = {}
        try:
            names = os.listdir(pages_dir)
        except OSError:
            names = []
        for name in names:
            stem, ext = os.path.splitext(name)
            if ext in ('.json',) or len(stem) != 64:
                continue
            full = os.path.join(pages_dir, name)
            try:
                mtime = os.path.getmtime(full)
            except OSError:
                continue
            docs[stem] = {'sha': stem, 'ext': ext, 'mtime': mtime,
                          'regions': None, 'corrected': 0,
                          'distinct': 0, '_keys': set()}
            el = os.path.join(pages_dir, stem + '.elements.json')
            if os.path.exists(el):
                try:
                    with open(el) as f:
                        els = json.load(f).get('elements')
                    if isinstance(els, list):
                        docs[stem]['regions'] = len(els)
                except (OSError, ValueError):
                    pass
        for r in rows():
            d = docs.get(r.get('page_sha'))
            if d is not None:
                d['corrected'] += 1
                key = (r.get('region'), json.dumps(r.get('bbox')))
                if key not in d['_keys']:
                    d['_keys'].add(key)
                    d['distinct'] += 1
        out = []
        for d in sorted(docs.values(), key=lambda d: -d['mtime']):
            d.pop('_keys', None)
            out.append(d)
        return _json_response(200, {'docs': out, 'store': True})

    if path.startswith('/ocr-feedback/page/'):
        sha = path.rsplit('/', 1)[1]
        if len(sha) != 64 or not all(c in '0123456789abcdef' for c in sha):
            return _json_response(404, {'error': 'bad sha'})
        for ext, ctype in OCR_PAGE_EXTS:
            full = os.path.join(pages_dir, sha + ext)
            if os.path.exists(full):
                with open(full, 'rb') as f:
                    body = f.read()
                headers = websockets.datastructures.Headers([
                    ('Content-Type', ctype),
                    ('Content-Length', str(len(body))),
                    ('Cache-Control', 'max-age=86400'),
                ])
                return websockets.http11.Response(200, 'OK', headers, body)
        return _json_response(404, {'error': 'no such page'})

    if path.startswith('/ocr-feedback/doc/'):
        sha = path.rsplit('/', 1)[1]
        if len(sha) != 64 or not all(c in '0123456789abcdef' for c in sha):
            return _json_response(404, {'error': 'bad sha'})
        doc = {'sha': sha, 'elements': None, 'basis': None, 'corrections': []}
        el = os.path.join(pages_dir, sha + '.elements.json')
        if os.path.exists(el):
            try:
                with open(el) as f:
                    side = json.load(f)
                doc['elements'] = side.get('elements')
                doc['basis'] = side.get('basis')
            except (OSError, ValueError):
                pass
        doc['corrections'] = [r for r in rows() if r.get('page_sha') == sha]
        return _json_response(200, doc)

    return _json_response(404, {'error': 'unknown ocr-feedback route'})


async def http_handler(connection, request):
    """Called by websockets for every request. Return Response to handle as HTTP, or None to proceed as WebSocket."""
    if (first_header(request, "Upgrade") or "").lower() == "websocket":
        if not origin_ok(request):
            print(f"\033[33m[WS]\033[0m refused cross-origin handshake from "
                  f"{request.headers.get('Origin')!r}")
            return websockets.http11.Response(
                403, "Forbidden", websockets.datastructures.Headers(),
                b"cross-origin WebSocket handshakes are refused")
        return None

    path = request.path.split('?', 1)[0]
    if path == '/':
        path = '/index.html'
    if path == '/ocr-read':
        path = '/ocr-read.html'

    if path.startswith('/ocr-feedback/'):
        return await asyncio.to_thread(ocr_feedback_http, path)

    if path == '/_health':
        headers = websockets.datastructures.Headers([
            ('Content-Type', 'text/plain'),
            ('Content-Length', '2'),
            ('Cache-Control', 'no-store'),
            ('Access-Control-Allow-Origin', '*'),
        ])
        return websockets.http11.Response(200, "OK", headers, b"ok")

    if path == '/voices':
        voices = await voices_cached()
        body = json.dumps({"voices": voices}).encode()
        headers = websockets.datastructures.Headers([
            ('Content-Type', 'application/json'),
            ('Content-Length', str(len(body))),
            ('Cache-Control', 'no-store'),
            ('Access-Control-Allow-Origin', '*'),
        ])
        return websockets.http11.Response(200, "OK", headers, body)

    if path == '/portal-defaults.js':
        defaults = {"url": SPEACHES_URL, "model": STT_MODEL,
                    "audio": bool(SPEACHES_WS),
                    "agentApi": AGENT_API, "agentHost": AGENT_HOST,
                    "agentModel": AGENT_MODEL, "hasKey": bool(AGENT_KEY),
                    "presets": PRESETS}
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

def ocr_relay_frame(ev):
    """One upstream SSE frame respelled into this server's vocabulary, or
    None for a type outside it. Each frame is a literal so the vocabulary
    gate (tests/test_frames.py) pins the lane to wire/frames.json."""
    typ = ev.get('type')
    if typ == 'phase':
        return {'t': 'ocr_phase', 'phase': ev.get('phase'),
                'elapsed_ms': ev.get('elapsed_ms')}
    if typ == 'meta':
        return {'t': 'ocr_meta', 'width': ev.get('width'),
                'height': ev.get('height')}
    if typ == 'region':
        return {'t': 'ocr_region', 'order': ev.get('order'),
                'bbox': ev.get('bbox'), 'category': ev.get('category'),
                'text': ev.get('text')}
    if typ == 'delta':
        return {'t': 'ocr_delta', 'text': ev.get('text')}
    if typ == 'done':
        return {'t': 'ocr_done', 'text': ev.get('text'),
                'elements': ev.get('elements'),
                'truncated': ev.get('truncated'),
                'looped': ev.get('looped'),
                'elapsed_ms': ev.get('elapsed_ms')}
    if typ == 'error':
        return {'t': 'ocr_err', 'e': ev.get('message') or 'the reader failed'}
    return None

async def ocr_ws_handler(websocket):
    """/ocr-read's lane. Binary frames accumulate one page image; {t:'go'}
    runs it through the upstream's streaming OCR endpoint and relays every
    SSE frame as one JSON message via ocr_relay_frame. The socket stays open
    for another begin/go round, so a follow-up page skips the reconnect.
    After a run, {t:'correct'} appends one human-corrected region to the OCR
    feedback store (the training-label loop); the page bytes and serving
    basis of the last run are kept on the session so a correction can be
    tied to the exact image and reader that produced the model text."""
    print(f"\033[33m[OCR]\033[0m stream session from {websocket.remote_address}")
    buf = bytearray()
    media_type = 'image/png'
    oversize = False
    page_bytes = b''
    page_media = ''
    page_sha = ''
    last_basis = {}
    last_elements = None
    run_complete = False
    loop = asyncio.get_running_loop()

    async def fail(message):
        await websocket.send(json.dumps({'t': 'ocr_err', 'e': message}))

    try:
        async for message in websocket:
            if isinstance(message, bytes):
                # An oversize upload latches until the next begin: silently
                # buffering the chunks that arrive after the rejection would
                # hand the upstream the tail of a JPEG and read back as an
                # undecodable-image error instead of the size limit.
                if oversize:
                    continue
                if len(buf) + len(message) > OCR_STREAM_MAX_BYTES:
                    buf.clear()
                    oversize = True
                    await fail(f'image exceeds {OCR_STREAM_MAX_BYTES} bytes '
                               f'(PORTAL_OCR_STREAM_MAX_BYTES)')
                    continue
                buf.extend(message)
                continue
            try:
                msg = json.loads(message)
            except ValueError:
                await fail('unparseable message')
                continue
            t = msg.get('t')
            if t == 'begin':
                buf.clear()
                oversize = False
                mt = msg.get('media_type', 'image/png')
                if mt not in IMAGE_MEDIA_TYPES:
                    await fail(f'unsupported media type {mt!r}')
                    continue
                media_type = mt
            elif t == 'go':
                if oversize:
                    await fail(f'image exceeds {OCR_STREAM_MAX_BYTES} bytes '
                               f'(PORTAL_OCR_STREAM_MAX_BYTES)')
                    continue
                if not buf:
                    await fail('no image received; send begin, binary frames, then go')
                    continue
                fields = {}
                mode = msg.get('mode')
                if mode in OCR_STREAM_MODES:
                    fields['mode'] = mode
                backend = msg.get('backend') or OCR_BACKEND
                if backend in OCR_STREAM_BACKENDS:
                    fields['backend'] = backend
                ext = (mimetypes.guess_extension(media_type) or '.png')
                body, ct = build_multipart(
                    fields, {'file': (f'page{ext}', bytes(buf), media_type)})
                page_bytes = bytes(buf)
                page_media = media_type
                page_sha = hashlib.sha256(page_bytes).hexdigest()
                last_basis = {'mode': fields.get('mode', ''),
                              'backend': fields.get('backend', ''),
                              'upstream': ''}
                last_elements = None
                run_complete = False
                buf = bytearray()
                q = asyncio.Queue()

                def pump(body=body, ct=ct):
                    try:
                        for ev in ocr_stream_events(body, ct):
                            loop.call_soon_threadsafe(q.put_nowait, ev)
                    except Exception as e:
                        loop.call_soon_threadsafe(
                            q.put_nowait, {'type': 'error', 'message': str(e)})
                    finally:
                        loop.call_soon_threadsafe(q.put_nowait, None)

                fut = loop.run_in_executor(None, pump)
                while True:
                    ev = await q.get()
                    if ev is None:
                        break
                    if isinstance(ev, dict) and ev.get('type') == '_serving_host':
                        last_basis['upstream'] = ev.get('host', '')
                        continue
                    if isinstance(ev, dict) and ev.get('type') == 'region':
                        if last_elements is None:
                            last_elements = []
                        last_elements.append({'bbox': ev.get('bbox'),
                                              'category': ev.get('category'),
                                              'text': ev.get('text')})
                    if isinstance(ev, dict) and ev.get('type') == 'done':
                        run_complete = True
                        if (last_elements is None
                                and isinstance(ev.get('elements'), list)):
                            last_elements = ev.get('elements')
                    out = ocr_relay_frame(ev) if isinstance(ev, dict) else None
                    if out is not None:
                        if out['t'] == 'ocr_done':
                            out['page_sha'] = page_sha
                        await websocket.send(json.dumps(out))
                await fut
            elif t == 'attach':
                if not DATA_DIR:
                    await fail('attach needs PORTAL_DATA_DIR set')
                    continue
                sha = str(msg.get('sha') or '')
                if len(sha) != 64 or not all(c in '0123456789abcdef' for c in sha):
                    await fail('attach needs a page sha')
                    continue
                pages_dir = os.path.join(DATA_DIR, 'ocr-feedback', 'pages')
                found = None
                for ext, mt in OCR_PAGE_EXTS:
                    full = os.path.join(pages_dir, sha + ext)
                    if os.path.exists(full):
                        found = (full, mt)
                        break
                if found is None:
                    await fail('no stored page for that sha')
                    continue
                page_bytes = await asyncio.to_thread(
                    lambda: open(found[0], 'rb').read())
                page_media = found[1]
                page_sha = sha
                last_elements = None
                last_basis = {}
                el_path = os.path.join(pages_dir, sha + '.elements.json')
                if os.path.exists(el_path):
                    try:
                        with open(el_path) as f:
                            side = json.load(f)
                        last_elements = side.get('elements')
                        last_basis = side.get('basis') or {}
                    except (OSError, ValueError):
                        pass
                run_complete = True
                await websocket.send(json.dumps(
                    {'t': 'ocr_attach_ok', 'page_sha': sha}))
            elif t == 'correct':
                if not DATA_DIR:
                    await fail('corrections need PORTAL_DATA_DIR set')
                    continue
                if not page_bytes:
                    await fail('no page in this session to correct')
                    continue
                corrected = msg.get('corrected_text')
                if not isinstance(corrected, str) or not corrected.strip():
                    await fail('correct needs a non-empty corrected_text')
                    continue
                bbox = msg.get('bbox')
                if bbox is not None and not (
                        isinstance(bbox, list) and len(bbox) == 4
                        and all(isinstance(v, (int, float))
                                and not isinstance(v, bool)
                                and math.isfinite(v) for v in bbox)):
                    await fail('correct bbox must be four finite numbers')
                    continue
                region = msg.get('region')
                if region is not None and not (
                        isinstance(region, int) and not isinstance(region, bool)
                        and region >= 1):
                    await fail('correct region must be a positive integer')
                    continue
                sha = page_sha
                fb_dir = os.path.join(DATA_DIR, 'ocr-feedback')
                pages_dir = os.path.join(fb_dir, 'pages')
                os.makedirs(pages_dir, exist_ok=True)
                ext = ocr_page_ext(page_media)
                page_path = os.path.join(pages_dir, sha + ext)
                if not os.path.exists(page_path):
                    def write_page(path=page_path, data=page_bytes):
                        with open(path, 'wb') as f:
                            f.write(data)
                    await asyncio.to_thread(write_page)
                # The elements sidecar is what lets a stored document reopen
                # with its regions; written once, from the run that produced
                # the model text being corrected.
                el_path = os.path.join(pages_dir, sha + '.elements.json')
                if (run_complete and last_elements is not None
                        and not os.path.exists(el_path)):
                    with open(el_path, 'w') as f:
                        json.dump({'elements': last_elements,
                                   'basis': dict(last_basis),
                                   'media_type': page_media}, f)
                row = {'ts': time.time(),
                       'page_sha': sha,
                       'media_type': page_media,
                       'region': region,
                       'bbox': bbox,
                       'category': msg.get('category'),
                       'model_text': msg.get('model_text'),
                       'corrected_text': corrected,
                       'source': msg.get('source') if msg.get('source') in ('typed', 'voice') else 'typed',
                       'basis': dict(last_basis)}
                with open(os.path.join(fb_dir, 'feedback.jsonl'), 'a') as f:
                    f.write(json.dumps(row, allow_nan=False) + '\n')
                await websocket.send(json.dumps(
                    {'t': 'ocr_correct_ok', 'page_sha': sha}))
            else:
                await fail(f'unknown command {t!r}')
    except websockets.exceptions.ConnectionClosed:
        pass
    finally:
        print("\033[33m[OCR]\033[0m stream session ended")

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
    if intent == 'tools':
        await tools_handler(websocket, get_room(room_name))
        return
    if intent == 'audio':
        listen = (q.get('listen') or [''])[0] == '1'
        await audio_handler(websocket, get_room(room_name), listen)
        return
    if intent == 'admin':
        await admin_handler(websocket, (q.get('token') or [''])[0])
        return
    if intent == 'ocr':
        await ocr_ws_handler(websocket)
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
        ping_interval=20,
        ping_timeout=60,
        # A read_bytes result is one JSON frame carrying a whole file in
        # base64: the cap must clear MAX_BYTES_READ * 4/3 plus envelope,
        # or the bridge socket dies mid-transfer on the first screenshot.
        max_size=8 * 1024 * 1024,
    ):
        print(f"Serving on http://{HOST}:{PORT}")
        print(f"WebSocket on ws://localhost:{PORT}")
        print(f"Static files from {STATIC_DIR}")
        print(f"STT/LLM via {' -> '.join(UPSTREAM_HOSTS)}" if UPSTREAM_HOSTS
              else "\033[33mSTT/LLM upstream unset\033[0m -- set PORTAL_UPSTREAM to enable dictation")
        print(f"Agent chat via {AGENT_HOST} [{AGENT_API}] ({AGENT_MODEL})"
              + ("" if AGENT_KEY else " -- no API key set")
              + ("" if AGENT_STREAM else " -- streaming off"))
        print(f"Voice proxy via {SPEACHES_WS}/v1/realtime" if SPEACHES_WS
              else "\033[33mRealtime upstream unset\033[0m -- set PORTAL_SPEACHES_WS to enable ?intent=audio")
        if FETCH_PROXY:
            print(f"Web tools via proxy {FETCH_PROXY}"
                  + ("" if KAGI_KEY else " -- no Kagi key, fetch_url only"))
        if not ADMIN_TOKEN:
            print("\033[33mAdmin lane is loopback-only\033[0m -- set "
                  "PORTAL_ADMIN_TOKEN when a reverse proxy fronts this port, "
                  "or every proxied peer counts as loopback")
        print()
        spawn(sweep_rooms())
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
