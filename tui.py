#!/usr/bin/env python3
"""Operator TUI for a running portal server: which rooms exist, who is
connected, what the agent is doing right now, live conversation and tool
activity per room -- watched from the server's own terminal over the
loopback-only ?intent=admin lane. Strictly read-only: this process can see
everything and change nothing.

python3 tui.py [--port N]        interactive: rooms list, j/k select,
                                 enter opens the room feed, h back, q quits
python3 tui.py --log [--room R]  daemon: the activity feed as plain
                                 timestamped lines on stdout

Log mode also engages on its own when stdout is not a TTY, so running under
launchd/systemd just works. The process's own permissions are the boundary
here: a daemon observer is just a log pipe with no control surface, so
piping it into a service log gives away nothing the shell it runs in did
not already have.

Rendering is plain ANSI full-redraw -- no curses dependency -- and degrades
to whatever width the terminal has."""

import argparse
import asyncio
import json
import os
import shutil
import sys
import termios
import time
import tty
from urllib.parse import quote

from websockets.asyncio.client import connect

FEED_MAX = 500
BACKOFF_MAX = 15.0

# The keys worth surfacing from a tool call's input, most telling first:
# pane and cmd head the console-bridge calls the operator most wants to see.
HEAD_KEYS = ('pane', 'cmd', 'path', 'pattern', 'query', 'url', 'agent',
             'keys', 'prompt', 'text')

def one_line(s, width=200):
    s = ' '.join(str(s or '').split())
    return s if len(s) <= width else s[:width - 3] + '...'

def head(inp):
    if not isinstance(inp, dict):
        return ''
    parts = ['%s %s' % (k, one_line(inp[k], 60)) for k in HEAD_KEYS
             if str(inp.get(k) or '').strip()]
    return '  '.join(parts[:3])

def render_event(frame):
    """One plain line for a broadcast frame, in the app's own voice, else
    None for frames that only matter to a live client (deltas ride the
    streaming tail instead; history replays and greetings are noise here)."""
    t = frame.get('t')
    if t == 'chat_user':
        return 'user: ' + one_line(frame.get('text'))
    if t == 'chat_start':
        return '-- turn'
    if t == 'chat_final':
        tag = 'assistant (spoken)' if frame.get('spoken') else 'assistant'
        return '%s: %s' % (tag, one_line(frame.get('text'), 400))
    if t == 'say':
        return 'say: ' + one_line(frame.get('text'))
    if t == 'tool':
        return 'tool %s: %s' % (frame.get('name'), head(frame.get('input')))
    if t == 'tool_result':
        return '  -> %s %s (%s bytes) %s' % (
            frame.get('name'), 'ok' if frame.get('ok') else 'ERR',
            frame.get('bytes', 0), one_line(frame.get('preview'), 120))
    if t == 'tuned':
        keep = {k: v for k, v in frame.items() if k != 't' and v not in ('', None)}
        return 'tuned: ' + ', '.join('%s %s' % kv for kv in sorted(keep.items()))
    if t == 'auto':
        return 'auto: ' + ('on' if frame.get('on') else 'hold')
    if t == 'chat_err':
        return 'error: ' + one_line(frame.get('e'))
    if t == 'chat_retry':
        return 'retry %s: %s' % (frame.get('attempt'), one_line(frame.get('e')))
    if t == 'bridge':
        if not frame.get('connected'):
            return 'bridge: disconnected'
        caps = ','.join(frame.get('caps') or []) or '-'
        return 'bridge: connected  root %s  caps %s' % (
            one_line(frame.get('root'), 40), caps)
    if t == 'chime':
        return 'chime'
    if t == 'evicted':
        return 'audio lane evicted by ' + str(frame.get('by'))
    if t == 'history' and frame.get('reset'):
        return 'rewind: history reset to %d items' % len(frame.get('items') or [])
    return None

def fmt_ago(sec):
    sec = int(sec)
    if sec < 60:
        return '%ds' % sec
    if sec < 3600:
        return '%dm%02ds' % (sec // 60, sec % 60)
    return '%dh%02dm' % (sec // 3600, sec % 3600 // 60)


class App:
    def __init__(self, url):
        self.url = url
        self.rooms = []
        self.feeds = {}
        self.stream = {}
        self.toolstream = {}
        self.view = None
        self.sel = 0
        self.connected = False
        self.dirty = None

    def feed(self, room):
        return self.feeds.setdefault(room, [])

    def note(self, room, line):
        buf = self.feed(room)
        buf.append('%s  %s' % (time.strftime('%H:%M:%S'), line))
        del buf[:-FEED_MAX]

    def on_frame(self, msg):
        t = msg.get('t')
        if t == 'rooms':
            self.rooms = msg.get('rooms') or []
            self.sel = min(self.sel, max(0, len(self.rooms) - 1))
        elif t == 'activity':
            room = msg.get('room') or '?'
            frame = msg.get('frame') or {}
            ft = frame.get('t')
            if ft == 'chat_delta':
                self.stream[room] = (self.stream.get(room, '')
                                     + (frame.get('text') or ''))
            elif ft == 'tool_delta':
                self.toolstream[room] = '%s %s' % (
                    frame.get('name'), one_line(frame.get('args'), 120))
            else:
                if ft in ('chat_final', 'chat_err'):
                    self.stream.pop(room, None)
                    self.toolstream.pop(room, None)
                if ft in ('tool', 'tool_result'):
                    self.toolstream.pop(room, None)
                line = render_event(frame)
                if line:
                    self.note(room, line)
        self.dirty.set()

    async def pump(self):
        """One admin connection, reconnected with backoff forever: the TUI
        outlives server restarts and simply says so in the header."""
        delay = 1.0
        while True:
            try:
                async with connect(self.url, ping_interval=20) as ws:
                    self.connected = True
                    delay = 1.0
                    self.dirty.set()
                    async for message in ws:
                        if isinstance(message, bytes):
                            continue
                        try:
                            self.on_frame(json.loads(message))
                        except ValueError:
                            continue
            except Exception:
                pass
            self.connected = False
            self.dirty.set()
            await asyncio.sleep(delay)
            delay = min(delay * 2, BACKOFF_MAX)

    def draw(self):
        cols, lines = shutil.get_terminal_size()
        out = ['\x1b[H\x1b[2J']
        state = 'connected' if self.connected else 'reconnecting...'
        if self.view is None:
            out.append(self.clip('portal admin -- %s  [%s]' % (self.url, state), cols))
            out.append(self.clip('  %-20s %7s %-12s %-5s %-8s %8s %6s' % (
                'ROOM', 'CLIENTS', 'BRIDGE', 'AUDIO', 'TURN', 'LAST', 'HIST'), cols))
            for i, r in enumerate(self.rooms[:lines - 4]):
                caps = ','.join(r.get('bridge') or []) if r.get('bridge') is not None else '-'
                row = '%-20s %7s %-12s %-5s %-8s %8s %6s' % (
                    one_line(r.get('name'), 20), r.get('clients'),
                    one_line(caps, 12), 'yes' if r.get('audio') else 'no',
                    r.get('turn'), fmt_ago(r.get('lastActivity') or 0),
                    r.get('historyLen'))
                out.append(self.clip(('> ' if i == self.sel else '  ') + row, cols))
            if not self.rooms:
                out.append('  (no rooms yet)')
            out.append('')
            out.append('j/k select  enter open  q quit')
        else:
            room = self.view
            out.append(self.clip('room %s -- %s  [%s]   h back  q quit'
                                 % (room, self.url, state), cols))
            body = lines - 4
            tail = []
            if self.stream.get(room):
                tail.append(self.clip('... ' + one_line(self.stream[room], cols - 5)[-(cols - 5):], cols))
            if self.toolstream.get(room):
                tail.append(self.clip('~ tool ' + self.toolstream[room], cols))
            for line in self.feed(room)[-(body - len(tail)):]:
                out.append(self.clip(line, cols))
            out.extend(tail)
        sys.stdout.write('\r\n'.join(out) + '\r\n')
        sys.stdout.flush()

    @staticmethod
    def clip(s, cols):
        return s[:max(10, cols - 1)]

    def key(self, ch):
        if ch == 'q':
            raise KeyboardInterrupt
        if self.view is None:
            if ch == 'j':
                self.sel = min(self.sel + 1, max(0, len(self.rooms) - 1))
            elif ch == 'k':
                self.sel = max(self.sel - 1, 0)
            elif ch in ('\r', '\n') and self.rooms:
                self.view = self.rooms[self.sel].get('name')
        elif ch == 'h':
            self.view = None
        self.dirty.set()

    async def run(self):
        # Created under the running loop: an Event built before asyncio.run
        # belongs to a different loop on older Pythons.
        self.dirty = asyncio.Event()
        fd = sys.stdin.fileno()
        old = termios.tcgetattr(fd)
        tty.setcbreak(fd)
        loop = asyncio.get_running_loop()
        loop.add_reader(fd, lambda: self.key(os.read(fd, 1).decode('utf-8', 'replace')))
        pump = asyncio.create_task(self.pump())
        try:
            while True:
                await self.dirty.wait()
                self.dirty.clear()
                self.draw()
        finally:
            pump.cancel()
            loop.remove_reader(fd)
            termios.tcsetattr(fd, termios.TCSADRAIN, old)
            sys.stdout.write('\x1b[H\x1b[2J')
            sys.stdout.flush()


async def run_log(url, only_room):
    """Daemon mode: the same feed as the room view, one timestamped line per
    event on stdout, reconnecting forever -- a log pipe, nothing more."""
    delay = 1.0
    while True:
        try:
            async with connect(url, ping_interval=20) as ws:
                print('%s -- connected %s' % (time.strftime('%F %T'), url),
                      flush=True)
                delay = 1.0
                async for message in ws:
                    if isinstance(message, bytes):
                        continue
                    try:
                        msg = json.loads(message)
                    except ValueError:
                        continue
                    if msg.get('t') != 'activity':
                        continue
                    room = msg.get('room') or '?'
                    if only_room and room != only_room:
                        continue
                    line = render_event(msg.get('frame') or {})
                    if line:
                        print('%s [%s] %s' % (time.strftime('%F %T'), room,
                                              line), flush=True)
        except Exception as e:
            print('%s -- disconnected: %s' % (time.strftime('%F %T'),
                                              one_line(e, 120)), flush=True)
        await asyncio.sleep(delay)
        delay = min(delay * 2, BACKOFF_MAX)


def main():
    ap = argparse.ArgumentParser(description='portal server operator TUI')
    ap.add_argument('--port', type=int,
                    default=int(os.environ.get('PORTAL_PORT', '8080')))
    ap.add_argument('--log', action='store_true',
                    help='plain timestamped lines on stdout, no TUI')
    ap.add_argument('--room', default='',
                    help='log mode: only this room')
    ap.add_argument('--token', default=os.environ.get('PORTAL_ADMIN_TOKEN', ''),
                    help='admin token, when the server requires one')
    args = ap.parse_args()
    # The server only asks for a token when it was given one; a portal run by
    # hand takes the bare URL exactly as before.
    url = 'ws://127.0.0.1:%d/?intent=admin' % args.port
    if args.token:
        url += '&token=' + quote(args.token, safe='')
    try:
        if args.log or not sys.stdout.isatty():
            asyncio.run(run_log(url, args.room))
        else:
            asyncio.run(App(url).run())
    except KeyboardInterrupt:
        pass


if __name__ == '__main__':
    main()
