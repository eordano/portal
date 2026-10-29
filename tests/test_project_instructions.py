"""AGENTS.md from the bridge's own folder rides in the system prompt."""

import asyncio
import json
import os
import shutil
import tempfile
import unittest

import fakes
from fakes import TURN_DONE, PortalServer, collect_until_any, kinds, open_chat, recv_json, text_stream

import server

CONNECT = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
                       'static', 'connect.mjs')


def system_of(request):
    return request['payload']['messages'][0]['content']


@unittest.skipIf(shutil.which('node') is None, 'the real bridge needs node')
class ProjectInstructionsTest(fakes.AgentCase):
    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)

    def write(self, name, text):
        with open(os.path.join(self.dir.name, name), 'w') as f:
            f.write(text)

    async def bridge(self, portal, room, chat):
        proc = await asyncio.create_subprocess_exec(
            'node', CONNECT, '--server', portal.url, '--room', room,
            '--root', self.dir.name, '--no-pane',
            stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.DEVNULL)
        self.addCleanup(lambda: proc.returncode is None and proc.kill())
        while True:
            msg = await recv_json(chat, timeout=15.0)
            if msg.get('t') == 'bridge' and msg.get('connected'):
                return proc

    async def turn(self, chat, text='hi'):
        self.fake.push_sse(text_stream(['Hello.']))
        await chat.send(json.dumps({'t': 'chat', 'text': text}))
        return await collect_until_any(chat, TURN_DONE, timeout=15.0)

    async def test_agents_md_rides_while_its_bridge_is_connected(self):
        self.write('AGENTS.md', '# Guide\nCall notes live in log.md; open items in TODO.md.\n')
        self.write('CLAUDE.md', '@AGENTS.md\n')
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'agents-md')
            proc = await self.bridge(portal, 'agents-md', chat)
            frames = await self.turn(chat)
            self.assertNotIn('chat_err', kinds(frames))
            system = system_of(self.fake.requests[-1])
            self.assertIn('Project instructions from AGENTS.md', system)
            self.assertIn('Call notes live in log.md; open items in TODO.md.', system)

            proc.kill()
            await proc.wait()
            while True:
                msg = await recv_json(chat, timeout=15.0)
                if msg.get('t') == 'bridge' and not msg.get('connected'):
                    break
            await self.turn(chat, 'again')
            self.assertNotIn('Call notes live in log.md', system_of(self.fake.requests[-1]),
                             'the guide leaves with the bridge that sent it')
            await chat.close()

    async def test_claude_md_include_is_followed_and_a_long_guide_is_capped(self):
        self.write('CLAUDE.md', '@docs/GUIDE.md\n')
        os.makedirs(os.path.join(self.dir.name, 'docs'))
        self.write('docs/GUIDE.md', 'START' + 'x' * 30000)
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'agents-md-cap')
            await self.bridge(portal, 'agents-md-cap', chat)
            await self.turn(chat)
            system = system_of(self.fake.requests[-1])
            self.assertIn('Project instructions from CLAUDE.md', system)
            self.assertIn('START', system)
            self.assertLessEqual(system.count('x'), server.PROJECT_INSTRUCTIONS_MAX_CHARS)
            await chat.close()

    async def test_a_folder_without_a_guide_adds_nothing(self):
        self.write('notes.txt', 'nothing to see')
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'agents-md-none')
            await self.bridge(portal, 'agents-md-none', chat)
            await self.turn(chat)
            self.assertNotIn('Project instructions', system_of(self.fake.requests[-1]))
            await chat.close()


if __name__ == '__main__':
    unittest.main()
