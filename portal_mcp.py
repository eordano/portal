#!/usr/bin/env python3
"""MCP shim: portal's tools lane as a Model Context Protocol server.

An MCP client (Claude Code, or anything speaking MCP over stdio) launches
this process; it dials the portal server's ?intent=tools lane and re-exposes
whatever the room's console bridge advertises as MCP tools. The point is
reach: the bridge dials *out* to portal from the machine holding the files,
so an agent anywhere portal is reachable gets confined file access to that
machine with no inbound port, no sync, no copy.

A read_bytes result whose mime is image/* comes back as an MCP image content
block, so a screenshot lands straight in the model's context instead of as
base64 text.

    python3 portal_mcp.py --server ws://portal.example:8080 --room mine

Claude Code registration:

    claude mcp add portal -- python3 /path/to/portal_mcp.py \
        --server ws://portal.example:8080 --room mine

The connection is managed in the background with backoff, like tui.py's
pump: portal restarts surface as failed calls and a tools/list_changed
notification once the lane is back, never as a dead shim.
"""

import argparse
import asyncio
import json
import os
import sys
import time

from websockets.asyncio.client import connect

BACKOFF_MAX = 15.0
CONNECT_WAIT = 6.0
# EXEC_TOOL_TIMEOUT server-side is 60+300+30 and a call may stretch it to
# ~690s with timeout_s; past that the server itself reports the timeout, so
# the shim only needs a ceiling above every server-side one.
CALL_TIMEOUT = 720.0
MAX_WS_MESSAGE = 8 * 1024 * 1024

def log(line):
    print("[portal-mcp] %s" % line, file=sys.stderr, flush=True)


class Lane:
    """The portal side: one tools-lane socket, reconnected forever, with
    request/response correlation and the current tool listing."""

    def __init__(self, url):
        self.url = url
        self.ws = None
        self.tools = []
        self.connected_once = asyncio.Event()
        self.pending = {}
        self.seq = 0
        self.on_tools_changed = None

    async def pump(self):
        delay = 1.0
        while True:
            try:
                async with connect(self.url, ping_interval=20,
                                   max_size=MAX_WS_MESSAGE) as ws:
                    self.ws = ws
                    delay = 1.0
                    log("connected to %s" % self.url)
                    async for message in ws:
                        if isinstance(message, bytes):
                            continue
                        try:
                            msg = json.loads(message)
                        except ValueError:
                            continue
                        await self.on_frame(msg)
            except Exception as e:
                log("disconnected: %s" % e)
            self.ws = None
            self.fail_pending("portal connection lost")
            await asyncio.sleep(delay)
            delay = min(delay * 2, BACKOFF_MAX)

    async def on_frame(self, msg):
        t = msg.get("t")
        if t == "tools":
            before = [t_.get("name") for t_ in self.tools]
            self.tools = [t_ for t_ in (msg.get("tools") or [])
                          if isinstance(t_, dict)]
            self.connected_once.set()
            after = [t_.get("name") for t_ in self.tools]
            if before != after and self.on_tools_changed:
                await self.on_tools_changed()
        elif t == "bridge":
            # Status frames carry names only; ask for the full schemas.
            if self.ws:
                await self.ws.send(json.dumps({"t": "tools"}))
        elif t == "result":
            fut = self.pending.pop(msg.get("id"), None)
            if fut and not fut.done():
                fut.set_result(msg)

    def fail_pending(self, why):
        for fut in self.pending.values():
            if not fut.done():
                fut.set_result({"content": why, "is_error": True})
        self.pending.clear()

    async def call(self, name, arguments):
        # A call can race the pump's (re)connect -- at client startup, and
        # after a portal restart. Give the lane a moment before declaring
        # the portal unreachable, or the first call after a blip fails for
        # no reason the caller can act on.
        for _ in range(int(CONNECT_WAIT / 0.1)):
            if self.ws is not None:
                break
            await asyncio.sleep(0.1)
        if self.ws is None:
            return {"content": "portal is unreachable at %s" % self.url,
                    "is_error": True}
        self.seq += 1
        cid = "mcp-%d" % self.seq
        fut = asyncio.get_running_loop().create_future()
        self.pending[cid] = fut
        try:
            await self.ws.send(json.dumps(
                {"t": "call", "id": cid, "name": name,
                 "input": arguments or {}}))
            return await asyncio.wait_for(fut, CALL_TIMEOUT)
        except asyncio.TimeoutError:
            return {"content": "portal did not answer the %s call" % name,
                    "is_error": True}
        except Exception as e:
            return {"content": "call failed: %s" % e, "is_error": True}
        finally:
            self.pending.pop(cid, None)


def tool_content(name, res):
    """MCP content blocks for one lane result. read_bytes carrying an image
    becomes an image block -- that is the reason this shim exists."""
    text = res.get("content", "")
    if name == "read_bytes" and not res.get("is_error"):
        try:
            doc = json.loads(text)
            if isinstance(doc, dict) and str(doc.get("mime", "")).startswith("image/"):
                return [{"type": "image", "data": doc["b64"],
                         "mimeType": doc["mime"]}]
        except (ValueError, KeyError):
            pass
    return [{"type": "text", "text": str(text)}]


class Mcp:
    """Newline-delimited JSON-RPC 2.0 over stdio, the MCP way. One writer
    task serializes stdout so concurrent tool calls cannot interleave."""

    def __init__(self, lane):
        self.lane = lane
        self.outbox = asyncio.Queue()
        self.initialized = False
        lane.on_tools_changed = self.tools_changed

    async def tools_changed(self):
        if self.initialized:
            await self.outbox.put({"jsonrpc": "2.0",
                                   "method": "notifications/tools/list_changed"})

    async def writer(self):
        while True:
            msg = await self.outbox.get()
            sys.stdout.write(json.dumps(msg) + "\n")
            sys.stdout.flush()

    async def reply(self, rid, result=None, error=None):
        msg = {"jsonrpc": "2.0", "id": rid}
        if error is not None:
            msg["error"] = error
        else:
            msg["result"] = result
        await self.outbox.put(msg)

    async def handle(self, msg):
        method = msg.get("method")
        rid = msg.get("id")
        params = msg.get("params") or {}
        if method == "initialize":
            await self.reply(rid, {
                "protocolVersion": params.get("protocolVersion", "2025-06-18"),
                "capabilities": {"tools": {"listChanged": True}},
                "serverInfo": {"name": "portal-mcp", "version": "1.0.0"},
            })
        elif method == "notifications/initialized":
            self.initialized = True
        elif method == "ping":
            await self.reply(rid, {})
        elif method == "tools/list":
            # First listing waits briefly for the lane: Claude Code lists
            # right at startup, and an empty answer there would hide every
            # tool until the client happens to re-list.
            try:
                await asyncio.wait_for(self.lane.connected_once.wait(),
                                       CONNECT_WAIT)
            except asyncio.TimeoutError:
                pass
            await self.reply(rid, {"tools": [
                {"name": t.get("name"),
                 "description": t.get("description", ""),
                 "inputSchema": t.get("input_schema",
                                      {"type": "object", "properties": {}})}
                for t in self.lane.tools]})
        elif method == "tools/call":
            name = params.get("name")
            res = await self.lane.call(name, params.get("arguments"))
            await self.reply(rid, {
                "content": tool_content(name, res),
                "isError": bool(res.get("is_error")),
            })
        elif rid is not None:
            await self.reply(rid, error={"code": -32601,
                                         "message": "method not found: %s" % method})

    async def reader(self):
        loop = asyncio.get_running_loop()
        while True:
            line = await loop.run_in_executor(None, sys.stdin.readline)
            if not line:
                return
            line = line.strip()
            if not line:
                continue
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            # Each request in its own task: a ten-minute bridge tool call
            # must not stall the ping keeping the client happy.
            asyncio.ensure_future(self.handle(msg))


async def run(url):
    lane = Lane(url)
    mcp = Mcp(lane)
    pump = asyncio.create_task(lane.pump())
    writer = asyncio.create_task(mcp.writer())
    try:
        await mcp.reader()
        # stdin closed: give the writer a beat to flush, then leave.
        await asyncio.sleep(0.1)
    finally:
        pump.cancel()
        writer.cancel()


def lane_url(server, room):
    server = server.rstrip('/')
    for scheme, ws in (('https://', 'wss://'), ('http://', 'ws://')):
        if server.startswith(scheme):
            server = ws + server[len(scheme):]
    if not server.startswith(('ws://', 'wss://')):
        server = 'ws://' + server
    from urllib.parse import quote
    return '%s/?intent=tools&room=%s' % (server, quote(room, safe=''))


def main():
    ap = argparse.ArgumentParser(description='portal tools lane as an MCP server')
    ap.add_argument('--server', default=os.environ.get('PORTAL_MCP_SERVER', ''),
                    help='portal base URL, e.g. ws://host:8080 (http/https accepted)')
    ap.add_argument('--room', default=os.environ.get('PORTAL_MCP_ROOM', 'default'))
    args = ap.parse_args()
    if not args.server:
        ap.error('--server (or PORTAL_MCP_SERVER) is required')
    try:
        asyncio.run(run(lane_url(args.server, args.room)))
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
