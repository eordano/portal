"""?intent=tools: the room's console bridge driven directly by a machine
client -- the portal-mcp shim -- with no LLM in between. The lane may only
call what the bridge advertised, results route back by the caller's own id
however the bridge orders its answers, and a read_bytes image survives the
trip as bytes rather than mangled UTF-8."""

import asyncio
import base64
import json
import unittest

import fakes
from fakes import (PortalServer, attach_bridge, recv_json, serve_tool_calls)

import portal_mcp


CLAUDE_TOOLS = fakes.BRIDGE_TOOLS + [
    {"name": "claude_list", "description": "list Claude Code panes",
     "input_schema": {"type": "object", "properties": {}}},
    {"name": "claude_ask", "description": "ask another Claude Code session",
     "input_schema": {"type": "object", "properties": {
         "pane": {"type": "string"}, "prompt": {"type": "string"}}}},
]
READ_BYTES_TOOLS = fakes.BRIDGE_TOOLS + [
    {"name": "read_bytes", "description": "read raw bytes",
     "input_schema": {"type": "object", "properties": {
         "path": {"type": "string"}}}},
]


async def open_tools(portal, room, **kw):
    """Tools socket past its greeting snapshot."""
    ws = await portal.connect('tools', room, **kw)
    first = await recv_json(ws)
    assert first.get('t') == 'tools', first
    return ws, first


async def lane_frame(ws, kind, timeout=5.0):
    """The next frame of one kind; broadcast noise (bridge status, chat
    frames mirrored to room.clients) is skipped, not asserted absent."""
    while True:
        msg = await recv_json(ws, timeout)
        if msg.get('t') == kind:
            return msg


class ToolsLane(unittest.IsolatedAsyncioTestCase):

    async def test_snapshot_before_any_bridge(self):
        async with PortalServer() as portal:
            ws, first = await open_tools(portal, 'tl-none')
            self.assertFalse(first['connected'])
            self.assertEqual(first['tools'], [])
            await ws.close()

    async def test_call_round_trip_with_full_schemas(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-rt')
            bridge = await attach_bridge(portal, 'tl-rt', ws)
            await ws.send(json.dumps({"t": "tools"}))
            snap = await lane_frame(ws, 'tools')
            self.assertTrue(snap['connected'])
            by_name = {t['name']: t for t in snap['tools']}
            self.assertIn('input_schema', by_name['read_file'])
            await ws.send(json.dumps({"t": "call", "id": "c1",
                                      "name": "read_file",
                                      "input": {"path": "a.txt"}}))
            calls = await serve_tool_calls(bridge, 1, reply='hello world')
            self.assertEqual(calls[0]['name'], 'read_file')
            self.assertEqual(calls[0]['input'], {"path": "a.txt"})
            # Lane-owned ids keep room.pending safe from collision with
            # model-issued tool_use ids on the agent path.
            self.assertTrue(calls[0]['id'].startswith('lane-'))
            res = await lane_frame(ws, 'result')
            self.assertEqual(res['id'], 'c1')
            self.assertEqual(res['content'], 'hello world')
            self.assertFalse(res['is_error'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_unadvertised_tool_is_refused_not_forwarded(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-deny')
            bridge = await attach_bridge(portal, 'tl-deny', ws)
            await ws.send(json.dumps({"t": "call", "id": "c2",
                                      "name": "write_file",
                                      "input": {"path": "x", "content": "y"}}))
            res = await lane_frame(ws, 'result')
            self.assertTrue(res['is_error'])
            self.assertIn('write_file', res['content'])
            self.assertIn('read_file', res['content'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_reaching_another_claude_session_survives_the_hello_filter(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-claude')
            bridge = await attach_bridge(portal, 'tl-claude', ws,
                                         tools=CLAUDE_TOOLS)
            await ws.send(json.dumps({"t": "tools"}))
            snap = await lane_frame(ws, 'tools')
            names = [t['name'] for t in snap['tools']]
            self.assertIn('claude_list', names)
            self.assertIn('claude_ask', names)
            await ws.send(json.dumps({"t": "call", "id": "c9",
                                      "name": "claude_ask",
                                      "input": {"pane": "0:3.2",
                                                "prompt": "what broke?"}}))
            await serve_tool_calls(bridge, 1, reply='\u25cf The lockfile drifted.')
            res = await lane_frame(ws, 'result')
            self.assertFalse(res['is_error'])
            self.assertIn('lockfile drifted', res['content'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_reaching_another_codex_session_survives_the_hello_filter(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-codex')
            bridge = await attach_bridge(portal, 'tl-codex', ws,
                                         tools=[{**t, "name": t["name"].replace("claude_", "codex_")} for t in CLAUDE_TOOLS])
            await ws.send(json.dumps({"t": "tools"}))
            snap = await lane_frame(ws, 'tools')
            names = [t['name'] for t in snap['tools']]
            self.assertIn('codex_list', names)
            self.assertIn('codex_ask', names)
            await ws.send(json.dumps({"t": "call", "id": "c9",
                                      "name": "codex_ask",
                                      "input": {"pane": "0:3.2",
                                                "prompt": "what broke?"}}))
            await serve_tool_calls(bridge, 1, reply='\u25cf The lockfile drifted.')
            res = await lane_frame(ws, 'result')
            self.assertFalse(res['is_error'])
            self.assertIn('lockfile drifted', res['content'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_call_without_bridge_is_a_plain_error(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-alone')
            await ws.send(json.dumps({"t": "call", "id": "c3",
                                      "name": "read_file",
                                      "input": {"path": "a"}}))
            res = await lane_frame(ws, 'result')
            self.assertTrue(res['is_error'])
            self.assertIn('no bridge connected', res['content'])
            await ws.close()

    async def test_results_route_by_id_out_of_order(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-ooo')
            bridge = await attach_bridge(portal, 'tl-ooo', ws)
            for cid, path in (("first", "a.txt"), ("second", "b.txt")):
                await ws.send(json.dumps({"t": "call", "id": cid,
                                          "name": "read_file",
                                          "input": {"path": path}}))
            calls = [await recv_json(bridge, 5.0) for _ in range(2)]
            for call in reversed(calls):
                await bridge.send(json.dumps(
                    {"t": "tool_result", "id": call["id"],
                     "content": "read " + call["input"]["path"]}))
            got = {}
            for _ in range(2):
                res = await lane_frame(ws, 'result')
                got[res['id']] = res['content']
            self.assertEqual(got, {"first": "read a.txt",
                                   "second": "read b.txt"})
            for sock in (ws, bridge):
                await sock.close()

    async def test_bridge_death_fails_the_call_in_flight(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-dead')
            bridge = await attach_bridge(portal, 'tl-dead', ws)
            await ws.send(json.dumps({"t": "call", "id": "c4",
                                      "name": "read_file",
                                      "input": {"path": "a"}}))
            await recv_json(bridge, 5.0)
            await bridge.close()
            res = await lane_frame(ws, 'result')
            self.assertTrue(res['is_error'])
            self.assertIn('disconnected', res['content'])
            await ws.close()

    async def test_read_bytes_survives_the_hello_filter_and_a_big_payload(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'tl-bin',
                                     max_size=8 * 1024 * 1024)
            bridge = await attach_bridge(portal, 'tl-bin', ws,
                                         tools=READ_BYTES_TOOLS)
            await ws.send(json.dumps({"t": "tools"}))
            snap = await lane_frame(ws, 'tools')
            self.assertIn('read_bytes', [t['name'] for t in snap['tools']])
            blob = base64.b64encode(b'\x89PNG' + b'\x00' * (2 * 1024 * 1024))
            reply = json.dumps({"b64": blob.decode(), "mime": "image/png",
                                "size": 4 + 2 * 1024 * 1024})
            await ws.send(json.dumps({"t": "call", "id": "c5",
                                      "name": "read_bytes",
                                      "input": {"path": "0001.png"}}))
            await serve_tool_calls(bridge, 1, reply=reply)
            res = await lane_frame(ws, 'result')
            self.assertFalse(res['is_error'])
            self.assertEqual(json.loads(res['content'])['b64'], blob.decode())
            for sock in (ws, bridge):
                await sock.close()


class McpShim(unittest.IsolatedAsyncioTestCase):
    """portal_mcp's Lane and Mcp against the real lane on loopback: the
    stdio framing is trivial, so what earns a socket test is the proxy --
    listing, call routing, and the image conversion the shim exists for."""

    async def shim(self, portal, room):
        lane = portal_mcp.Lane('%s/?intent=tools&room=%s' % (portal.url, room))
        mcp = portal_mcp.Mcp(lane)
        pump = asyncio.create_task(lane.pump())
        self.addAsyncCleanup(self.stop, pump)
        return lane, mcp

    @staticmethod
    async def stop(task):
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    @staticmethod
    async def outframe(mcp):
        return await asyncio.wait_for(mcp.outbox.get(), 5.0)

    async def test_initialize_then_list_reflects_the_bridge(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'shim1')
            bridge = await attach_bridge(portal, 'shim1', ws,
                                         tools=READ_BYTES_TOOLS)
            lane, mcp = await self.shim(portal, 'shim1')
            await mcp.handle({"jsonrpc": "2.0", "id": 1,
                              "method": "initialize", "params": {}})
            init = await self.outframe(mcp)
            self.assertEqual(init['result']['serverInfo']['name'], 'portal-mcp')
            await mcp.handle({"jsonrpc": "2.0", "id": 2,
                              "method": "tools/list"})
            listed = await self.outframe(mcp)
            by_name = {t['name']: t for t in listed['result']['tools']}
            self.assertIn('read_bytes', by_name)
            self.assertIn('inputSchema', by_name['read_file'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_image_call_returns_an_mcp_image_block(self):
        async with PortalServer() as portal:
            ws, _ = await open_tools(portal, 'shim2')
            bridge = await attach_bridge(portal, 'shim2', ws,
                                         tools=READ_BYTES_TOOLS)
            lane, mcp = await self.shim(portal, 'shim2')
            await asyncio.wait_for(lane.connected_once.wait(), 5.0)
            png = base64.b64encode(b'\x89PNG\r\n\x1a\nfake').decode()
            reply = json.dumps({"b64": png, "mime": "image/png", "size": 12})
            call = asyncio.create_task(mcp.handle(
                {"jsonrpc": "2.0", "id": 3, "method": "tools/call",
                 "params": {"name": "read_bytes",
                            "arguments": {"path": "0002.png"}}}))
            await serve_tool_calls(bridge, 1, reply=reply)
            await call
            res = await self.outframe(mcp)
            block = res['result']['content'][0]
            self.assertEqual(block['type'], 'image')
            self.assertEqual(block['mimeType'], 'image/png')
            self.assertEqual(block['data'], png)
            self.assertFalse(res['result']['isError'])
            for sock in (ws, bridge):
                await sock.close()

    async def test_text_and_error_results_stay_text(self):
        err = portal_mcp.tool_content('read_bytes',
                                      {"content": "boom", "is_error": True})
        self.assertEqual(err, [{"type": "text", "text": "boom"}])
        plain = portal_mcp.tool_content('read_bytes', {"content": json.dumps(
            {"b64": "QQ==", "mime": "application/octet-stream", "size": 1})})
        self.assertEqual(plain[0]['type'], 'text')
        listing = portal_mcp.tool_content('list_dir', {"content": "a\nb"})
        self.assertEqual(listing, [{"type": "text", "text": "a\nb"}])


if __name__ == '__main__':
    unittest.main()
