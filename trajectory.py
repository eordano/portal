"""Per-room persistence: trajectory events, remembered notes and reminders
in one SQLite file under PORTAL_DATA_DIR. Room names are sha256-hashed
before they touch the disk, so the room-name-as-password story survives a
leaked db file. All access runs on the store's own single worker thread --
a single writer, the concurrency WAL mode is built for."""

import asyncio
import concurrent.futures
import hashlib
import json
import os
import sqlite3
import time

SCHEMA = """
CREATE TABLE IF NOT EXISTS events (
  room_hash TEXT NOT NULL, ts REAL NOT NULL, kind TEXT NOT NULL,
  role TEXT NOT NULL, text TEXT NOT NULL, tag TEXT);
CREATE INDEX IF NOT EXISTS events_room ON events (room_hash, ts);
CREATE TABLE IF NOT EXISTS notes (
  room_hash TEXT NOT NULL, ts REAL NOT NULL, text TEXT NOT NULL);
CREATE INDEX IF NOT EXISTS notes_room ON notes (room_hash, ts);
CREATE TABLE IF NOT EXISTS reminders (
  room_hash TEXT NOT NULL, due_ts REAL NOT NULL, text TEXT NOT NULL,
  fired INTEGER NOT NULL DEFAULT 0);
CREATE INDEX IF NOT EXISTS reminders_room ON reminders (room_hash, due_ts);
"""

NOTES_BYTES = 2000
NOTES_LIMIT = 50
SNIPPET_CHARS = 200
RECALL_LIMIT = 8


def room_hash(name):
    return hashlib.sha256(name.encode('utf-8')).hexdigest()


def stamp(ts):
    return time.strftime('%Y-%m-%d %H:%M', time.localtime(ts))


class Store:
    def __init__(self, data_dir):
        self.dir = data_dir
        self.path = os.path.join(data_dir, 'trajectory.db')
        self._pool = None
        self._conn = None

    def _connect(self):
        # Lazy: the db file appears on first use, never at import, so a
        # server that records nothing writes nothing.
        if self._conn is None:
            os.makedirs(self.dir, exist_ok=True)
            conn = sqlite3.connect(self.path, check_same_thread=False)
            conn.execute('PRAGMA journal_mode=WAL')
            conn.execute('PRAGMA synchronous=NORMAL')
            conn.executescript(SCHEMA)
            # A db created before the tag column existed: CREATE TABLE IF
            # NOT EXISTS leaves it alone, so the column is added here.
            if not any(row[1] == 'tag' for row in
                       conn.execute('PRAGMA table_info(events)')):
                conn.execute('ALTER TABLE events ADD COLUMN tag TEXT')
            self._conn = conn
        return self._conn

    def _executor(self):
        # One thread of its own, lazy like the connection: submission order
        # from the event loop is execution order, so writes serialize with
        # no asyncio.Lock held across the pool wait -- and store traffic
        # never queues behind the shared default executor.
        if self._pool is None:
            self._pool = concurrent.futures.ThreadPoolExecutor(max_workers=1)
        return self._pool

    async def _run(self, fn, *args):
        return await asyncio.get_running_loop().run_in_executor(
            self._executor(), fn, *args)

    async def record(self, room, kind, role, text, tag=None):
        await self._run(self._record, room_hash(room), kind, role, text, tag)

    def _record(self, rh, kind, role, text, tag):
        conn = self._connect()
        conn.execute(
            'INSERT INTO events (room_hash, ts, kind, role, text, tag) '
            'VALUES (?, ?, ?, ?, ?, ?)',
            (rh, time.time(), kind, role, text, tag))
        conn.commit()

    async def feedback_labels(self, room, tags):
        return await self._run(self._feedback_labels, room_hash(room),
                               tuple(tags))

    def _feedback_labels(self, rh, tags):
        """The newest verdict for each asked-for tag, however far back it
        was recorded: the replay window names its tags, so the lookup is
        keyed rather than windowed and a verdict can never age out behind
        later feedback rows or stale rewound finals. A feedback row written
        before the tag column existed carries its tag inside the JSON text
        under a NULL column, so NULL rows are read too and resolved from
        the JSON."""
        if not tags:
            return {}
        conn = self._connect()
        marks = ','.join('?' * len(tags))
        rows = conn.execute(
            "SELECT tag, text FROM events WHERE room_hash = ? "
            "AND kind = 'feedback' AND (tag IN (%s) OR tag IS NULL) "
            'ORDER BY ts DESC, rowid DESC' % marks,
            (rh,) + tags).fetchall()
        labels = {}
        for tag, text in rows:
            try:
                fb = json.loads(text)
            except ValueError:
                continue
            tag = tag or fb.get('tag')
            label = fb.get('label')
            if tag in tags and label and tag not in labels:
                labels[tag] = label
        return labels

    async def add_note(self, room, text):
        await self._run(self._add_note, room_hash(room), text)

    def _add_note(self, rh, text):
        conn = self._connect()
        conn.execute('INSERT INTO notes VALUES (?, ?, ?)',
                     (rh, time.time(), text))
        conn.commit()

    async def notes(self, room, cap=NOTES_BYTES):
        return await self._run(self._notes, room_hash(room), cap)

    def _notes(self, rh, cap):
        """Newest first, byte-capped: this block rides in every system
        prompt, so it must not grow with the room's age. The LIMIT and the
        cursor walk keep an old room's note pile off the wire and out of
        memory -- rows past the byte cap are never fetched."""
        cur = self._connect().execute(
            'SELECT text FROM notes WHERE room_hash = ? '
            'ORDER BY ts DESC, rowid DESC LIMIT ?', (rh, NOTES_LIMIT))
        out, total = [], 0
        for (text,) in cur:
            line = '- ' + text
            if out and total + len(line) > cap:
                break
            out.append(line)
            total += len(line) + 1
        return '\n'.join(out)

    async def add_reminder(self, room, due_ts, text):
        return await self._run(self._add_reminder, room_hash(room),
                               due_ts, text)

    def _add_reminder(self, rh, due_ts, text):
        conn = self._connect()
        cur = conn.execute(
            'INSERT INTO reminders (room_hash, due_ts, text) VALUES (?, ?, ?)',
            (rh, due_ts, text))
        conn.commit()
        return cur.lastrowid

    async def unfired_reminders(self, room):
        """Per room, never global: only the hash of a room name reaches the
        disk, so a reminder is recoverable only once someone names the room
        again -- the caller re-arms at room creation, not at startup."""
        return await self._run(self._unfired_reminders, room_hash(room))

    def _unfired_reminders(self, rh):
        rows = self._connect().execute(
            'SELECT rowid, due_ts, text FROM reminders '
            'WHERE room_hash = ? AND fired = 0 ORDER BY due_ts',
            (rh,)).fetchall()
        return [{'id': rid, 'at': due, 'text': text}
                for rid, due, text in rows]

    async def mark_fired(self, rid):
        await self._run(self._mark_fired, rid)

    def _mark_fired(self, rid):
        conn = self._connect()
        conn.execute('UPDATE reminders SET fired = 1 WHERE rowid = ?', (rid,))
        conn.commit()

    async def recall(self, room, query, limit=RECALL_LIMIT):
        return await self._run(self._recall, room_hash(room),
                               (query or '').strip(), limit)

    def _recall(self, rh, query, limit):
        """LIKE search over notes and events; an empty query is 'what do
        you remember' -- the newest notes. User text is escaped so % _ \\
        match literally, and rowid rides along as a tiebreaker: same-second
        rows would otherwise come back in whatever order the union felt
        like."""
        conn = self._connect()
        if not query:
            rows = conn.execute(
                "SELECT ts, 'note' AS kind, text, rowid AS seq FROM notes "
                'WHERE room_hash = ? ORDER BY ts DESC, seq DESC LIMIT ?',
                (rh, limit)).fetchall()
        else:
            escaped = (query.replace('\\', '\\\\').replace('%', '\\%')
                       .replace('_', '\\_'))
            like = '%' + escaped + '%'
            rows = conn.execute(
                "SELECT ts, 'note' AS kind, text, rowid AS seq FROM notes "
                "WHERE room_hash = ? AND text LIKE ? ESCAPE '\\' "
                'UNION ALL '
                'SELECT ts, kind, text, rowid AS seq FROM events '
                "WHERE room_hash = ? AND text LIKE ? ESCAPE '\\' "
                'ORDER BY ts DESC, seq DESC LIMIT ?',
                (rh, like, rh, like, limit)).fetchall()
        return ['[%s] (%s) %s' % (stamp(ts), kind, text[:SNIPPET_CHARS])
                for ts, kind, text, _ in rows]
