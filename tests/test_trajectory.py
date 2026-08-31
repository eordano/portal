"""The trajectory store: per-room persistence behind PORTAL_DATA_DIR."""

import json
import os
import sqlite3
import tempfile
import unittest
from unittest import mock

import fakes
from fakes import (TURN_DONE, FakeHTTPS, FakeSpeaches, PortalServer, collect_until_any,
                   disk_bytes, eventually, open_chat, tool_results)

import server
import trajectory

from test_chat import final, kinds, text_stream
from test_meta import anthropic_stream, tool_stream


class TrajectoryCase(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.fake = FakeHTTPS()
        self.patcher = self.fake.patch()
        self.patcher.start()
        self.addCleanup(self.patcher.stop)
        self.env = mock.patch.multiple(
            server, AGENT_API='openai', AGENT_HOST='llm.test', AGENT_MODEL='m',
            AGENT_KEY='k', AGENT_STREAM=True, SPEAK_MIN_CHARS=10, META_ON=True,
            SPEACHES_WS='')
        self.env.start()
        self.addCleanup(self.env.stop)
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.store = trajectory.Store(self.tmp.name)
        self.traj = mock.patch.object(server, 'TRAJECTORY', self.store)
        self.traj.start()
        self.addCleanup(self.traj.stop)

    async def meta_turn(self, room, text='hi'):
        async with FakeSpeaches() as speaches, PortalServer() as portal:
            with mock.patch.object(server, 'SPEACHES_WS', speaches.url):
                chat = await open_chat(portal, room)
                audio = await portal.connect('audio', room)
                await speaches.take_type('session.update')
                await chat.send(json.dumps({"t": "chat", "text": text}))
                frames = await collect_until_any(chat,
                                                 TURN_DONE)
                await fakes.drain_for(audio, 0.3)
                await audio.close()
                await chat.close()
        return frames

    async def plain_turn(self, room, text='hi'):
        async with PortalServer() as portal:
            chat = await open_chat(portal, room)
            await chat.send(json.dumps({"t": "chat", "text": text}))
            frames = await collect_until_any(chat, TURN_DONE)
            await chat.close()
        return frames

    # The store creates its schema lazily, on its first write, in a worker
    # thread of its own -- so a poll from here can arrive before the tables
    # exist. That is "nothing recorded yet", not a failure, and treating it as
    # one made these tests fail about half the time. Every other sqlite error
    # still raises, so a genuinely broken query is not swallowed.
    NOT_YET = ('no such table', 'unable to open database file')

    def db_rows(self, sql, args=()):
        conn = sqlite3.connect(os.path.join(self.tmp.name, 'trajectory.db'))
        try:
            return conn.execute(sql, args).fetchall()
        except sqlite3.OperationalError as e:
            if any(m in str(e) for m in self.NOT_YET):
                return []
            raise
        finally:
            conn.close()

    def db_count(self, table):
        """Rows in one table; 0 also when the store has yet to create it."""
        rows = self.db_rows(f'SELECT count(*) FROM {table}')
        return rows[0][0] if rows else 0

    async def event_rows(self, count):
        """The events table once at least `count` fire-and-forget records
        have landed: the turn no longer waits on the store, so the test
        polls for them."""
        sql = 'SELECT kind, role, text FROM events ORDER BY rowid'
        await eventually(lambda: len(self.db_rows(sql)) >= count)
        return self.db_rows(sql)

    @staticmethod
    def offered(request):
        return [t['function']['name'] for t in request['payload']['tools']]


class OffStateTest(TrajectoryCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        off = mock.patch.object(server, 'TRAJECTORY', None)
        off.start()
        self.addCleanup(off.stop)

    async def test_no_store_means_no_tools_no_brief_and_no_db_file(self):
        self.fake.push_sse(text_stream(["Hi there."]))
        frames = await self.meta_turn('off1')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(self.offered(self.fake.requests[0]),
                         [t['name'] for t in server.META_TOOLS])
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertNotIn('Room notes', system)
        self.assertNotIn('remember stores a fact', system)
        self.assertEqual(os.listdir(self.tmp.name), [],
                         'off means nothing ever touches the disk')


class RecordingTest(TrajectoryCase):
    async def test_a_meta_turn_records_the_user_turn_and_the_says(self):
        self.fake.push_sse(tool_stream([("c1", "say",
                                         {"text": "Hello there."})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('tr1', text='what is up')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(self.offered(self.fake.requests[0]),
                         [t['name'] for t in server.META_TOOLS]
                         + ['remember', 'recall', 'compact'])
        rows = await self.event_rows(2)
        self.assertEqual(rows, [('turn', 'user', 'what is up'),
                                ('say', 'assistant', 'Hello there.')])

    async def test_a_plain_turn_records_the_user_turn_and_the_final(self):
        self.fake.push_sse(text_stream(["All done here."]))
        frames = await self.plain_turn('tr2', text='go')

        self.assertNotIn('chat_err', kinds(frames))
        rows = await self.event_rows(2)
        self.assertEqual(rows, [('turn', 'user', 'go'),
                                ('final', 'assistant', 'All done here.')])

    async def test_a_rewind_lands_in_the_events_table(self):
        self.fake.push_sse(text_stream(["All done here."]))
        frames = await self.plain_turn('tr3', text='go')
        self.assertNotIn('chat_err', kinds(frames))

        async with PortalServer() as portal:
            chat = await open_chat(portal, 'tr3')
            await fakes.recv_json(chat)
            await chat.send(json.dumps({"t": "rewind", "at": 0}))
            frame = await fakes.recv_json(chat)
            await chat.close()

        self.assertEqual(frame['t'], 'history')
        self.assertIs(frame['reset'], True)
        self.assertEqual(frame['items'], [{"role": "user", "text": "go"}])
        rows = await self.event_rows(3)
        self.assertEqual(rows[-1], ('rewind', 'user', 'go'),
                         'the store keeps the full past; only the live '
                         'history rewinds')


class RememberRecallTest(TrajectoryCase):
    async def test_remember_then_recall_round_trip(self):
        self.fake.push_sse(tool_stream(
            [("c1", "remember", {"text": "The user's cat is Ada."})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('rr1')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'remember')
        self.assertEqual(len(res), 1)
        self.assertTrue(res[0]['ok'])
        self.assertEqual(res[0]['preview'], 'remembered')

        self.fake.push_sse(tool_stream([("c3", "recall", {"query": "cat"})]))
        self.fake.push_sse(tool_stream([("c4", "end_turn", {})]))
        frames2 = await self.meta_turn('rr1', text='what was my cat called')

        self.assertNotIn('chat_err', kinds(frames2))
        got = [m['content']
               for m in self.fake.requests[-1]['payload']['messages']
               if m.get('role') == 'tool']
        self.assertTrue(any("(note) The user's cat is Ada." in c
                            for c in got),
                        'the model sees the note with its kind: %r' % got)

    async def test_recall_with_an_empty_query_returns_the_newest_notes(self):
        await self.store.add_note('rr2', 'Older fact.')
        await self.store.add_note('rr2', 'Newer fact.')
        found = await self.store.recall('rr2', '')
        self.assertEqual(len(found), 2)
        self.assertIn('Newer fact.', found[0])
        self.assertIn('Older fact.', found[1])

    async def test_recall_never_crosses_rooms(self):
        await self.store.add_note('room-a', 'The launch code is 1234.')
        self.assertEqual(await self.store.recall('room-b', 'launch'), [])

    async def test_a_remember_without_text_is_a_tool_error(self):
        self.fake.push_sse(tool_stream([("c1", "remember", {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('rr3')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'remember')[0]
        self.assertFalse(res['ok'])
        self.assertEqual(self.db_count('notes'), 0)


class NotesPromptTest(TrajectoryCase):
    async def test_notes_reach_the_system_prompt_newest_first(self):
        await self.store.add_note('np1', 'Older fact.')
        await self.store.add_note('np1', 'Newer fact.')
        # Notes load when the room materializes, not per turn, so the room
        # is created here and the fetch waited out before the turn runs.
        server.get_room('np1')
        await eventually(lambda: server.ROOMS['np1'].notes)
        self.fake.push_sse(text_stream(["Hello."]))
        frames = await self.plain_turn('np1')

        self.assertNotIn('chat_err', kinds(frames))
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertIn('Room notes', system)
        self.assertLess(system.index('Newer fact.'),
                        system.index('Older fact.'))

    async def test_the_notes_block_is_byte_capped(self):
        for i in range(100):
            await self.store.add_note('np2', 'note %03d ' % i + 'x' * 60)
        block = await self.store.notes('np2')
        self.assertLessEqual(len(block), trajectory.NOTES_BYTES + 80)
        self.assertTrue(block.startswith('- note 099'),
                        'the newest note leads: %r' % block[:30])


class CompactTest(TrajectoryCase):
    SUMMARY = 'We discussed three questions.'

    async def seed_turns(self, room, streams):
        for i, stream in enumerate(streams):
            self.fake.push_sse(stream)
            frames = await self.plain_turn(room, text='question %d' % i)
            self.assertNotIn('chat_err', kinds(frames))

    async def test_compact_shrinks_history_and_survives_a_follow_up(self):
        await self.seed_turns(
            'cp1', [text_stream(['Answer %d.' % i]) for i in range(3)])
        self.fake.push_sse(tool_stream(
            [("c1", "compact", {"summary": self.SUMMARY, "keep_last": 2})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('cp1', text='tidy up')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'compact')[0]
        self.assertTrue(res['ok'])
        self.assertIn('compacted 4 messages', res['preview'])
        history = server.ROOMS['cp1'].history
        self.assertEqual(history[0], {
            "role": "user",
            "content": ("[conversation summary] " + self.SUMMARY
                        + "\n\nquestion 2")},
            'the summary folds into the first surviving user message: an '
            'assistant-first history is a 400 on the real Anthropic API')
        survivor = dict(history[1])
        self.assertTrue(survivor.pop("tag", None),
                        'a surviving final keeps its replay tag')
        self.assertEqual(survivor,
                         {"role": "assistant", "content": "Answer 2."})
        flat = json.dumps(history)
        self.assertNotIn('question 0', flat)
        self.assertNotIn('Answer 1.', flat)
        self.assertIn('tidy up', flat,
                      "this turn's user message stays intact")
        compacts = "SELECT text FROM events WHERE kind = 'compact'"
        await eventually(lambda: self.db_rows(compacts))
        self.assertEqual(self.db_rows(compacts), [(self.SUMMARY,)])

        self.fake.push_sse(text_stream(["Sure thing."]))
        frames2 = await self.meta_turn('cp1', text='and now?')
        self.assertNotIn('chat_err', kinds(frames2))
        self.assertEqual(final(frames2), 'Sure thing.')
        msgs = self.fake.requests[-1]['payload']['messages']
        self.assertEqual(msgs[1]['content'],
                         '[conversation summary] ' + self.SUMMARY
                         + '\n\nquestion 2')

    async def test_compact_keeps_the_anthropic_shape_valid(self):
        with mock.patch.object(server, 'AGENT_API', 'anthropic'):
            await self.seed_turns(
                'cp2', [anthropic_stream(text='Answer %d.' % i,
                                         stop='end_turn')
                        for i in range(3)])
            self.fake.push_sse(anthropic_stream(
                [("t1", "compact",
                  {"summary": self.SUMMARY, "keep_last": 2}),
                 ("t2", "end_turn", {})]))
            frames = await self.meta_turn('cp2', text='tidy up')
            self.assertNotIn('chat_err', kinds(frames))
            self.assertTrue(tool_results(frames, 'compact')[0]['ok'])
            self.fake.push_sse(anthropic_stream(text='Sure.',
                                                stop='end_turn'))
            frames2 = await self.meta_turn('cp2', text='and now?')

        self.assertNotIn('chat_err', kinds(frames2))
        msgs = self.fake.requests[-1]['payload']['messages']
        roles = [m['role'] for m in msgs]
        self.assertEqual(roles[0], 'user',
                         'the API rejects an assistant-first history')
        for a, b in zip(roles, roles[1:]):
            self.assertNotEqual(a, b, 'roles alternate after compaction')
        uses = [b['id'] for m in msgs if isinstance(m.get('content'), list)
                for b in m['content']
                if isinstance(b, dict) and b.get('type') == 'tool_use']
        res = [b['tool_use_id'] for m in msgs
               if isinstance(m.get('content'), list)
               for b in m['content']
               if isinstance(b, dict) and b.get('type') == 'tool_result']
        self.assertEqual(uses, res,
                         'every tool_use keeps its paired tool_result')
        flat = json.dumps(msgs)
        self.assertIn('[conversation summary] ' + self.SUMMARY, flat)
        self.assertNotIn('question 0', flat)
        self.assertIn('and now?', flat)

    async def test_compact_on_a_short_history_is_a_no_op(self):
        self.fake.push_sse(tool_stream(
            [("c1", "compact", {"summary": "Nothing yet."})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('cp3')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'compact')[0]
        self.assertTrue(res['ok'])
        self.assertIn('nothing old enough', res['preview'])
        self.assertNotIn('[conversation summary]',
                         json.dumps(server.ROOMS['cp3'].history))


class HashedRoomTest(TrajectoryCase):
    async def test_room_names_never_reach_the_disk_in_plaintext(self):
        room = 'sekrit-magnolia-9931'
        self.fake.push_sse(tool_stream(
            [("c1", "remember", {"text": "a fact"})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn(room)

        self.assertNotIn('chat_err', kinds(frames))
        blobs = disk_bytes(self.tmp.name)
        self.assertIn(trajectory.room_hash(room).encode(), blobs,
                      'the writes landed under the hash')
        self.assertNotIn(room.encode(), blobs)


if __name__ == '__main__':
    unittest.main()
