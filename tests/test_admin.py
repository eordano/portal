"""The loopback-only admin lane: room names are the only credential a
portal has, so the operator surface must never answer a remote peer, and
what it does answer is observation only -- it can never inject a turn."""

import asyncio
import json
import types
import unittest
from unittest import mock

import websockets

import fakes
from fakes import (TURN_DONE, FakeHTTPS, PortalServer, attach_bridge, collect_until_any,
                   drain_for, eventually, open_chat, recv_json)

import server
import tui

from test_chat import final, kinds, text_stream


async def open_admin(portal):
    """Admin socket past its greeting snapshot."""
    ws = await portal.connect('admin', 'ignored')
    first = await recv_json(ws)
    assert first.get('t') == 'rooms', first
    return ws, first


async def activity_until(ws, kind, timeout=5.0):
    """Every activity mirror up to and including the first whose inner
    frame is `kind`; the interleaved rooms snapshots are dropped."""
    out = []
    while True:
        msg = await recv_json(ws, timeout)
        if msg.get('t') != 'activity':
            continue
        out.append(msg)
        if (msg.get('frame') or {}).get('t') == kind:
            return out


class AdminCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        server.ADMIN_OBSERVERS.clear()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEACHES_WS='',
            ADMIN_SNAPSHOT_EVERY=0.2)
        self.env.start()
        self.addCleanup(self.env.stop)


class LoopbackOnlyTest(AdminCase):
    async def test_non_loopback_peer_is_closed(self):
        async with PortalServer() as portal:
            with mock.patch.object(server, 'peer_host',
                                   lambda ws: '203.0.113.9'):
                ws = await portal.connect('admin', 'x')
                with self.assertRaises(
                        websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(ws.recv(), 3.0)
                self.assertEqual(ws.close_code, 1008)
            self.assertEqual(server.ADMIN_OBSERVERS, set())

    def test_loopback_detection(self):
        def peer(addr):
            return types.SimpleNamespace(remote_address=addr)
        self.assertTrue(server.admin_peer_ok(peer(('127.0.0.1', 55555))))
        self.assertTrue(server.admin_peer_ok(peer(('::1', 55555, 0, 0))))
        self.assertFalse(server.admin_peer_ok(peer(('192.168.0.9', 55555))))
        self.assertFalse(server.admin_peer_ok(peer(('100.100.100.100', 55555))))
        self.assertFalse(server.admin_peer_ok(peer(None)))


class SnapshotTest(AdminCase):
    async def test_snapshot_shape_with_bridge_and_running_turn(self):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'ops')
            bridge = await attach_bridge(portal, 'ops', chat,
                                         caps=['fs', 'shell'])
            room = server.ROOMS['ops']
            await room.turn_lock.acquire()
            try:
                admin, snap = await open_admin(portal)
            finally:
                room.turn_lock.release()
            row = {r['name']: r for r in snap['rooms']}['ops']
            self.assertEqual(row['clients'], 1)
            self.assertEqual(row['bridge'], ['fs', 'shell'])
            self.assertFalse(row['audio'])
            self.assertEqual(row['turn'], 'running')
            self.assertIsInstance(row['lastActivity'], int)
            self.assertGreaterEqual(row['lastActivity'], 0)
            self.assertEqual(row['historyLen'], 0)
            for ws in (admin, bridge, chat):
                await ws.close()

    async def test_bridge_reads_null_without_one(self):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'bare')
            admin, snap = await open_admin(portal)
            row = {r['name']: r for r in snap['rooms']}['bare']
            self.assertIsNone(row['bridge'])
            self.assertEqual(row['turn'], 'idle')
            await admin.close()
            await chat.close()


class MirrorTest(AdminCase):
    async def test_a_chat_turn_reaches_the_observer(self):
        pieces = ['Watched ', 'from the console.']
        self.fake.push_sse(text_stream(pieces))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'mir')
            admin, _ = await open_admin(portal)
            await chat.send(json.dumps({"t": "chat", "text": "status?"}))
            frames = await collect_until_any(chat, TURN_DONE)
            self.assertNotIn('chat_err', kinds(frames))
            acts = await activity_until(admin, 'chat_final')
            self.assertTrue(all(a['room'] == 'mir' for a in acts), acts)
            inner = [a['frame']['t'] for a in acts]
            self.assertIn('chat_start', inner)
            self.assertIn('chat_delta', inner)
            self.assertEqual(acts[-1]['frame']['text'], ''.join(pieces))
            await admin.close()
            await chat.close()

    async def test_a_dead_observer_never_stalls_a_room(self):
        class DeadObserver:
            async def send(self, data):
                raise RuntimeError('observer gone')
        self.fake.push_sse(text_stream(['still ', 'flowing.']))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'dead')
            corpse = DeadObserver()
            server.ADMIN_OBSERVERS.add(corpse)
            await chat.send(json.dumps({"t": "chat", "text": "go"}))
            frames = await collect_until_any(chat, TURN_DONE)
            self.assertEqual(final(frames), 'still flowing.')
            gone = await eventually(
                lambda: corpse not in server.ADMIN_OBSERVERS)
            self.assertTrue(gone, 'the failed observer must be dropped')
            await chat.close()


class ReadOnlyTest(AdminCase):
    async def test_admin_lane_cannot_inject(self):
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'inj')
            admin, _ = await open_admin(portal)
            for msg in ({"t": "chat", "text": "evil"},
                        {"t": "reset"},
                        {"t": "config", "host": "attacker.example"}):
                await admin.send(json.dumps(msg))
            quiet = await drain_for(chat, 0.8)
            self.assertEqual([f for f in quiet if f.get('t') in
                              ('chat_start', 'chat_user', 'chat_final')], [])
            self.assertEqual(server.ROOMS['inj'].history, [])
            self.assertEqual(self.fake.requests, [])
            # The lane survives being talked at: snapshots keep landing.
            nxt = await recv_json(admin)
            self.assertEqual(nxt['t'], 'rooms')
            await admin.close()
            await chat.close()


class RenderLineTest(unittest.TestCase):
    def test_tool_line_leads_with_pane_and_cmd(self):
        line = tui.render_event({"t": "tool", "name": "tmux_run",
                                 "input": {"pane": "0:1.2",
                                           "cmd": "make test",
                                           "timeout_s": 30}})
        self.assertEqual(line, 'tool tmux_run: pane 0:1.2  cmd make test')

    def test_conversation_flips_and_errors(self):
        self.assertEqual(
            tui.render_event({"t": "chat_user", "text": " hi\nthere "}),
            'user: hi there')
        self.assertEqual(tui.render_event({"t": "say", "text": "done"}),
                         'say: done')
        self.assertEqual(tui.render_event({"t": "auto", "on": False}),
                         'auto: hold')
        self.assertEqual(
            tui.render_event({"t": "tool_result", "name": "grep",
                              "ok": False, "bytes": 7, "preview": "boom"}),
            '  -> grep ERR (7 bytes) boom')
        self.assertEqual(
            tui.render_event({"t": "chat_err", "e": "model fell over"}),
            'error: model fell over')

    def test_deltas_ride_the_streaming_tail_not_the_feed(self):
        self.assertIsNone(tui.render_event({"t": "chat_delta", "text": "x"}))
        self.assertIsNone(tui.render_event({"t": "tool_delta", "id": "1",
                                            "name": "grep", "args": "{"}))


if __name__ == '__main__':
    unittest.main()
