"""The voice quick-win meta tools: now, set_reminder, set_turn_detection,
hold/resume, chime."""

import json
import tempfile
import time
import unittest
from datetime import datetime
from unittest import mock

import fakes
from fakes import kinds, says, spoken_texts, tool_stream
from fakes import (TURN_DONE, PortalServer, collect_until_any, disk_bytes,
                   open_chat, tool_results)

import server
import trajectory

from test_meta import MetaCase


class BrokenStore:
    """A store whose disk is gone: every write raises."""
    async def add_reminder(self, room, at, text):
        raise RuntimeError('disk gone')


class NowTest(MetaCase):
    async def test_now_returns_a_plausible_timestamp_without_broadcasting(self):
        self.fake.push_sse(tool_stream([("c1", "now", {})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, _ = await self.run_turn('nw1')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'now')[0]
        self.assertTrue(res['ok'])
        t = datetime.now().astimezone()
        self.assertIn(str(t.year), res['preview'])
        self.assertIn(t.strftime('%A'), res['preview'])
        self.assertIn('ISO ' + t.isoformat(timespec='seconds')[:11],
                      res['preview'])
        self.assertEqual(says(frames), ['Done.'],
                         'a pure result: only the scripted say is broadcast')


class ReminderTest(MetaCase):
    async def reminder_turn(self, room, args):
        self.fake.push_sse(tool_stream([("c1", "set_reminder", args)]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}),
                                        ("c2", "end_turn", {})]))
        async with fakes.voice() as (speaches, portal):
            chat = await open_chat(portal, room)
            audio = await self.open_audio(portal, speaches, room)
            await chat.send(json.dumps({"t": "chat", "text": "remind me"}))
            frames = await collect_until_any(chat,
                                             TURN_DONE)
            frames += await fakes.drain_for(chat, 1.0)
            await fakes.drain_for(audio, 0.5)
            await audio.close()
            await chat.close()
        return frames, speaches.events

    async def test_a_minutes_reminder_fires_as_a_say_and_is_spoken(self):
        frames, events = await self.reminder_turn(
            'rm1', {"minutes": 0.005, "text": "check the oven"})

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'set_reminder')[0]
        self.assertTrue(res['ok'])
        self.assertIn('reminder set for', res['preview'])
        self.assertIn('not persisted', res['preview'],
                      'with no store the result must say the reminder is '
                      'RAM-only')
        self.assertIn('Reminder: check the oven', says(frames))
        self.assertIn('Reminder: check the oven', spoken_texts(events),
                      'a live lane speaks the reminder')

    async def test_a_reminder_needs_minutes_or_at_and_text(self):
        frames, _ = await self.reminder_turn('rm2', {"text": "tea"})
        res = tool_results(frames, 'set_reminder')[0]
        self.assertFalse(res['ok'])
        self.assertIn('one of minutes or at', res['preview'])

        frames, _ = await self.reminder_turn('rm3', {"minutes": 1})
        res = tool_results(frames, 'set_reminder')[0]
        self.assertFalse(res['ok'])
        self.assertIn('text is required', res['preview'])

        frames, _ = await self.reminder_turn('rm4', {"at": "25:99",
                                                     "text": "tea"})
        res = tool_results(frames, 'set_reminder')[0]
        self.assertFalse(res['ok'])
        self.assertIn('at must be HH:MM', res['preview'])

    async def test_the_store_persists_and_marks_the_fired_reminder(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = trajectory.Store(tmp)
            with mock.patch.object(server, 'TRAJECTORY', store):
                frames, events = await self.reminder_turn(
                    'rm5', {"minutes": 0.005, "text": "stand up"})
                left = await store.unfired_reminders('rm5')
            blobs = disk_bytes(tmp)

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'set_reminder')[0]
        self.assertTrue(res['ok'])
        self.assertNotIn('not persisted', res['preview'])
        self.assertIn('Reminder: stand up', says(frames))
        self.assertEqual(left, [],
                         'the fired reminder is marked in the store')
        self.assertIn(b'stand up', blobs)
        self.assertNotIn(b'rm5', blobs,
                         'reminders land under the room hash too')

    async def test_a_broken_store_falls_back_to_ram_only(self):
        with mock.patch.object(server, 'TRAJECTORY', BrokenStore()):
            frames, _ = await self.reminder_turn(
                'rm6', {"minutes": 0.005, "text": "tea"})
        res = tool_results(frames, 'set_reminder')[0]
        self.assertTrue(res['ok'])
        self.assertIn('not persisted', res['preview'])
        self.assertIn('Reminder: tea', says(frames),
                      'a failed write never loses the timer')

    async def test_a_new_room_rearms_its_unfired_reminders(self):
        with tempfile.TemporaryDirectory() as tmp:
            store = trajectory.Store(tmp)
            rid = await store.add_reminder('rm7', time.time(), 'stretch')
            with mock.patch.object(server, 'TRAJECTORY', store):
                async with PortalServer() as portal:
                    chat = await open_chat(portal, 'rm7')
                    late = await fakes.drain_for(chat, 1.0)
                    await chat.close()
                left = await store.unfired_reminders('rm7')

        self.assertIn('Reminder: stretch', says(late))
        self.assertEqual(left, [], 'the replayed reminder %d is marked '
                         'fired' % rid)


class TurnDetectionTest(MetaCase):
    async def test_set_turn_detection_reaches_the_session_and_the_room(self):
        self.fake.push_sse(tool_stream([("c1", "set_turn_detection",
                                         {"silence_ms": 9999,
                                          "threshold": 0.9})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, events = await self.run_turn('td1')

        self.assertNotIn('chat_err', kinds(frames))
        ups = [e['session'] for e in events
               if e.get('type') == 'session.update']
        turn = ups[-1]['turn_detection']
        self.assertEqual(turn['silence_duration_ms'], 5000,
                         'out-of-range silence is clamped, not refused')
        self.assertEqual(turn['threshold'], 0.9)
        tuned = [f for f in frames if f.get('t') == 'tuned'][-1]
        self.assertEqual(tuned['silence_duration_ms'], 5000)
        self.assertEqual(tuned['threshold'], 0.9)
        res = tool_results(frames, 'set_turn_detection')[0]
        self.assertTrue(res['ok'])
        self.assertIn('silence_duration_ms 5000', res['preview'])

    async def test_unusable_input_is_a_tool_error_that_changes_nothing(self):
        self.fake.push_sse(tool_stream([("c1", "set_turn_detection", {})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, events = await self.run_turn('td2')

        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'set_turn_detection')[0]
        self.assertFalse(res['ok'])
        self.assertNotIn('tuned', kinds(frames))
        self.assertEqual(len([e for e in events
                              if e.get('type') == 'session.update']), 1,
                         'only the lane-open session.update went upstream')


class HoldResumeTest(MetaCase):
    async def test_hold_then_resume_flips_auto_and_broadcasts_each_flip(self):
        self.fake.push_sse(tool_stream([("c1", "hold", {})]))
        self.fake.push_sse(tool_stream([("c2", "resume", {})]))
        self.fake.push_sse(tool_stream([("c3s", "say", {"text": "Done."}), ("c3", "end_turn", {})]))
        frames, _ = await self.run_turn('hr1')

        self.assertNotIn('chat_err', kinds(frames))
        autos = [f['on'] for f in frames if f.get('t') == 'auto']
        self.assertEqual(autos, [False, True])
        self.assertTrue(server.ROOMS['hr1'].auto)
        self.assertIn('holding', tool_results(frames, 'hold')[0]['preview'])
        self.assertTrue(tool_results(frames, 'resume')[0]['ok'])

    async def test_hold_alone_leaves_auto_off(self):
        self.fake.push_sse(tool_stream([("c1", "hold", {})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, _ = await self.run_turn('hr2')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertIn({"t": "auto", "on": False}, frames)
        self.assertFalse(server.ROOMS['hr2'].auto)


class ChimeTest(MetaCase):
    async def test_chime_broadcasts_the_frame_and_reports(self):
        self.fake.push_sse(tool_stream([("c1", "chime", {})]))
        self.fake.push_sse(tool_stream([("c2s", "say", {"text": "Done."}), ("c2", "end_turn", {})]))
        frames, _ = await self.run_turn('ch1')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertIn({"t": "chime"}, frames)
        res = tool_results(frames, 'chime')[0]
        self.assertTrue(res['ok'])
        self.assertEqual(res['preview'], 'chimed')


if __name__ == '__main__':
    unittest.main()
