"""The gates that stand between an unauthenticated portal and the machines
around it: who may open a socket at all, who may watch the admin lane, and
the shapes a client can put on the wire that used to cost the server more
than the client.
"""

import asyncio
import json
import threading
import unittest
from unittest import mock

import websockets

import fakes
from fakes import (FakeHTTPS, PortalServer, collect_until_any, drain_for,
                   eventually, open_chat, recv_json)

import server

from test_chat import anthropic_text_stream, final, kinds, text_stream


class ServerCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        server.ADMIN_OBSERVERS.clear()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEACHES_WS='')
        self.env.start()
        self.addCleanup(self.env.stop)


class OriginTest(ServerCase):
    """A WebSocket handshake is not subject to the same-origin policy, so
    without a check any page the reader visits can open a socket to a portal
    their browser can reach -- the tools lane under the bridge's own default
    room name, or the admin lane, which a page on the reader's own machine
    reaches as a genuine loopback peer."""

    async def test_a_cross_origin_handshake_is_refused(self):
        async with PortalServer() as portal:
            with self.assertRaises(
                    websockets.exceptions.InvalidStatus) as caught:
                await portal.connect('realtime', 'x',
                                     origin='https://evil.example')
            self.assertEqual(caught.exception.response.status_code, 403)

    async def test_the_servers_own_origin_is_allowed(self):
        """Compared against the request's own Host, so a portal reached under
        any name -- or at 127.0.0.1 in development -- needs no configuration."""
        async with PortalServer() as portal:
            origin = 'http://127.0.0.1:%d' % portal.port
            ws = await portal.connect('realtime', 'x', origin=origin)
            self.assertEqual((await recv_json(ws))['t'], 'bridge')
            await ws.close()

    async def test_a_handshake_with_no_origin_is_left_alone(self):
        """connect.mjs, portal_mcp.py and tui.py send none: a header only
        browsers are obliged to send cannot be a gate for anything else."""
        async with PortalServer() as portal:
            ws = await portal.connect('bridge', 'x')
            await ws.close()

    async def test_an_allowlisted_origin_is_allowed(self):
        with mock.patch.object(server, 'ALLOWED_ORIGINS',
                               frozenset({'https://portal.example'})):
            async with PortalServer() as portal:
                ws = await portal.connect('realtime', 'x',
                                          origin='https://portal.example')
                self.assertEqual((await recv_json(ws))['t'], 'bridge')
                await ws.close()

    def test_origin_ok_reads_host_not_a_configured_name(self):
        def req(headers):
            # Header reads go through first_header, which asks for every value
            # a name carries: a proxy that duplicates Host must not turn a
            # policy decision into a 500.
            return mock.Mock(headers=mock.Mock(
                get_all=lambda name: ([headers[name]] if name in headers
                                      else [])))
        self.assertTrue(server.origin_ok(
            req({'Origin': 'https://p.example', 'Host': 'p.example'})))
        self.assertFalse(server.origin_ok(
            req({'Origin': 'https://evil.example', 'Host': 'p.example'})))
        # A proxy that rewrites Host to its upstream address makes every
        # browser session look cross-origin; that name belongs in the
        # allowlist, and without it the refusal is the honest answer.
        self.assertFalse(server.origin_ok(
            req({'Origin': 'https://p.example', 'Host': '127.0.0.1:1799'})))


class AdminTokenTest(ServerCase):
    """The loopback check is not a boundary behind a reverse proxy: a proxy
    terminating TLS on the same machine makes every remote connection a
    loopback one, so the lane mirroring every room's traffic would answer
    the whole internet while still passing admin_peer_ok."""

    async def test_the_lane_needs_the_token_once_one_is_set(self):
        with mock.patch.object(server, 'ADMIN_TOKEN', 's3cret'):
            async with PortalServer() as portal:
                ws = await portal.connect('admin', 'ignored')
                with self.assertRaises(
                        websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(ws.recv(), 3.0)
                self.assertEqual(ws.close_code, 1008)
                self.assertEqual(server.ADMIN_OBSERVERS, set())

    async def test_a_wrong_token_is_refused(self):
        with mock.patch.object(server, 'ADMIN_TOKEN', 's3cret'):
            async with PortalServer() as portal:
                ws = await connect_admin(portal, 'not-it')
                with self.assertRaises(
                        websockets.exceptions.ConnectionClosed):
                    await asyncio.wait_for(ws.recv(), 3.0)
                self.assertEqual(ws.close_code, 1008)

    async def test_the_right_token_opens_it(self):
        with mock.patch.object(server, 'ADMIN_TOKEN', 's3cret'):
            async with PortalServer() as portal:
                ws = await connect_admin(portal, 's3cret')
                self.assertEqual((await recv_json(ws))['t'], 'rooms')
                await ws.close()

    async def test_no_token_configured_keeps_the_old_behaviour(self):
        """A portal run by hand on a laptop is loopback-only and needs no
        secret to be observable from its own terminal."""
        with mock.patch.object(server, 'ADMIN_TOKEN', ''):
            async with PortalServer() as portal:
                ws = await portal.connect('admin', 'ignored')
                self.assertEqual((await recv_json(ws))['t'], 'rooms')
                await ws.close()

    def test_the_token_comparison_is_constant_time(self):
        with mock.patch.object(server, 'ADMIN_TOKEN', 'abc'):
            self.assertTrue(server.admin_token_ok('abc'))
            self.assertFalse(server.admin_token_ok('ab'))
            self.assertFalse(server.admin_token_ok(''))
            self.assertFalse(server.admin_token_ok(None))


def connect_admin(portal, token):
    return websockets.asyncio.client.connect(
        '%s/?intent=admin&token=%s' % (portal.url, token), ping_interval=None)


class HistoryCapTest(ServerCase):
    """The live history is bounded, and the bound must not cut inside a tool
    round: a stranded tool_result, or an assistant message first, is rejected
    by the Anthropic API -- the same two failures compact_history and
    rewind_history walk back to a clean boundary to avoid. One meta turn
    writes two messages per step, so a long voice turn overruns any fixed
    window on its own."""

    def rounds(self, room, n):
        for i in range(n):
            room.history.append({"role": "user", "content": "q%d" % i})
            room.history.append({"role": "assistant", "content": [
                {"type": "tool_use", "id": "t%d" % i, "name": "grep",
                 "input": {}}]})
            room.history.append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t%d" % i,
                 "content": "hit"}]})
            room.history.append({"role": "assistant", "content": [
                {"type": "text", "text": "a%d" % i}]})

    def test_the_cut_never_strands_a_tool_result(self):
        for tail in range(4):
            with self.subTest(tail=tail):
                fakes.reset_rooms()
                room = server.get_room('cap')
                self.rounds(room, 25)
                for _ in range(tail):
                    room.history.append({"role": "assistant",
                                         "content": [{"type": "text",
                                                      "text": "pad"}]})
                server.trim_history(room)
                ids = {b['id'] for m in room.history
                       if isinstance(m.get('content'), list)
                       for b in m['content']
                       if isinstance(b, dict) and b.get('type') == 'tool_use'}
                orphans = [b['tool_use_id'] for m in room.history
                           if isinstance(m.get('content'), list)
                           for b in m['content']
                           if isinstance(b, dict)
                           and b.get('type') == 'tool_result'
                           and b['tool_use_id'] not in ids]
                self.assertEqual(orphans, [])
                self.assertEqual(room.history[0].get('role'), 'user',
                                 'the API rejects an assistant-first history')
                self.assertTrue(server.clean_boundary(room.history[0]))

    def test_a_short_history_is_left_alone(self):
        room = server.get_room('cap2')
        self.rounds(room, 2)
        before = list(room.history)
        self.assertEqual(server.trim_history(room), 0)
        self.assertEqual(room.history, before)

    def test_a_turn_with_no_boundary_behind_it_keeps_its_history(self):
        """Better a history over the window than one cut into a shape the
        API refuses: the elision budget is what bounds a long turn's bytes."""
        room = server.get_room('cap3')
        room.history.append({"role": "user", "content": "start"})
        for i in range(60):
            room.history.append({"role": "assistant", "content": [
                {"type": "tool_use", "id": "t%d" % i, "name": "grep",
                 "input": {}}]})
            room.history.append({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": "t%d" % i,
                 "content": "hit"}]})
        self.assertEqual(server.trim_history(room), 0)

    async def test_a_capped_room_still_sends_a_valid_history_upstream(self):
        room = server.get_room('cap4')
        self.rounds(room, 25)
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'cap4')
                self.fake.push_sse(anthropic_text_stream('ok'))
                await ws.send(json.dumps({"t": "chat", "text": "next"}))
                frames = await collect_until_any(ws,
                                                 {'chat_final', 'chat_err'})
                self.assertNotIn('chat_err', kinds(frames))
                await ws.close()
        msgs = self.fake.requests[-1]['payload']['messages']
        self.assertEqual(msgs[0]['role'], 'user')
        for a, b in zip(msgs, msgs[1:]):
            self.assertNotEqual(a['role'], b['role'], 'roles alternate')


class ResetTest(ServerCase):
    async def test_reset_is_refused_while_a_turn_runs(self):
        """Guarded like the rewind beside it: a clear landing mid-turn lets
        the running turn append its assistant message to an empty history,
        and an assistant-first history is what the API rejects."""
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rs1')
            room = server.ROOMS['rs1']
            room.history.append({"role": "user", "content": "q"})
            await room.turn_lock.acquire()
            try:
                await ws.send(json.dumps({"t": "reset"}))
                msg = await recv_json(ws)
            finally:
                room.turn_lock.release()
            self.assertEqual(msg['t'], 'chat_err')
            self.assertIn('still running', msg['e'])
            self.assertEqual(len(room.history), 1, 'history survives')
            await ws.close()

    async def test_reset_tells_every_client_not_just_the_sender(self):
        """The others are still rendering a log the server no longer has."""
        self.fake.push_sse(text_stream(['Answered.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'rs2')
            await ws.send(json.dumps({"t": "chat", "text": "hi"}))
            self.assertEqual(
                final(await collect_until_any(ws, {'chat_final', 'chat_err'})),
                'Answered.')
            other = await open_chat(portal, 'rs2')
            self.assertEqual((await recv_json(other))['t'], 'history')
            await ws.send(json.dumps({"t": "reset"}))
            mine = await collect_until_any(ws, {'history'})
            theirs = await recv_json(other)
            self.assertIn('reset_ok', kinds(mine))
            self.assertIs(theirs['reset'], True)
            self.assertEqual(theirs['items'], [])
            self.assertEqual(server.ROOMS['rs2'].history, [])
            await other.close()
            await ws.close()


class OddFieldTest(ServerCase):
    """A JSON document can put a bool or a number where a string belongs.
    `(x or "").strip()` raises AttributeError on those, outside the
    ConnectionClosed the receive loop catches -- so one stray field dropped
    the whole socket."""

    def test_field_coerces_whatever_arrived(self):
        self.assertEqual(server.field({'a': True}, 'a'), 'True')
        self.assertEqual(server.field({'a': 5}, 'a'), '5')
        self.assertEqual(server.field({'a': None}, 'a'), '')
        self.assertEqual(server.field({}, 'a'), '')
        self.assertEqual(server.field({'a': ' x '}, 'a'), 'x')
        self.assertEqual(server.field({'a': ['x']}, 'a'), '')

    async def test_a_non_string_config_field_does_not_drop_the_socket(self):
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'odd')
            await ws.send(json.dumps({"t": "config", "think": True,
                                      "api": 5}))
            msg = await recv_json(ws)
            self.assertIn(msg['t'], ('config_ok', 'config_err'))
            # Still alive: the socket answers the next message.
            await ws.send(json.dumps({"t": "reset"}))
            self.assertIn('reset_ok',
                          kinds(await collect_until_any(ws, {'history'})))
            await ws.close()

    async def test_a_non_string_chat_text_is_coerced_and_answered(self):
        self.fake.push_sse(text_stream(['Twelve.']))
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'odd2')
            await ws.send(json.dumps({"t": "chat", "text": 12}))
            frames = await collect_until_any(ws, {'chat_final', 'chat_err'})
            self.assertNotIn('chat_err', kinds(frames))
            self.assertEqual(final(frames), 'Twelve.')
            await ws.close()
        sent = self.fake.requests[-1]['payload']['messages']
        self.assertEqual(sent[-1]['content'], '12')


class SessionStartTest(unittest.TestCase):
    """The dictation loops exit on `alive`, which a second start never
    clears: N starts on one socket left 2N threads racing over one
    transcript."""

    def test_a_second_start_spawns_no_second_pair_of_loops(self):
        loop = asyncio.new_event_loop()
        try:
            session = server.Session(mock.Mock(), loop)
            before = threading.active_count()
            with mock.patch.object(session, '_send'):
                session.start({})
                after_one = threading.active_count()
                for _ in range(4):
                    session.start({})
                after_five = threading.active_count()
            session.alive = False
            self.assertEqual(after_one - before, 2)
            self.assertEqual(after_five, after_one)
        finally:
            loop.close()


class RoomSweepTest(ServerCase):
    """Rooms are created on demand by name and nothing authenticates that
    name, so without a sweep anyone reaching the port can mint permanent Room
    objects. The durable half already lives in the trajectory store."""

    async def test_only_a_quiet_unattached_room_is_swept(self):
        async with PortalServer() as portal:
            held = await open_chat(portal, 'busy')
            idle = server.get_room('idle')
            idle.last_activity = 0
            server.ROOMS['busy'].last_activity = 0
            running = server.get_room('running')
            running.last_activity = 0
            await running.turn_lock.acquire()
            try:
                with mock.patch.object(server, 'ROOM_TTL', 1.0):
                    self.assertEqual(server.idle_rooms(), ['idle'])
            finally:
                running.turn_lock.release()
            await held.close()

    async def test_a_recently_active_room_survives(self):
        server.get_room('fresh')
        with mock.patch.object(server, 'ROOM_TTL', 3600.0):
            self.assertEqual(server.idle_rooms(), [])


if __name__ == '__main__':
    unittest.main()
