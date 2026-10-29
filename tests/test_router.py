"""The tool router in shadow: request shape, the recorded pick, outages."""

import json
import unittest
from unittest import mock

import fakes
from fakes import (PortalServer, attach_bridge, finish_turn,
                   final, kinds, open_chat, text_stream, tool_stream)
from test_trajectory import TrajectoryCase

import server

HISTORY = [
    {"role": "user", "content": "what time is it"},
    {"role": "assistant", "content": "", "tool_calls": [
        {"id": "a", "function": {"name": "now", "arguments": "{}"}}]},
    {"role": "tool", "tool_call_id": "a", "content": "It is 10:00."},
    {"role": "assistant", "content": "", "tool_calls": [
        {"id": "b", "function": {"name": "say",
                                 "arguments": json.dumps({"text": "Ten o'clock."})}}]},
    {"role": "user", "content": "and set a reminder for noon"},
]
OFFERED = [{"name": "say", "description": "Speak."},
           {"name": "end_turn", "description": "Done."},
           {"name": "now", "description": "The server's local date. More text."},
           {"name": "set_reminder", "description": "Schedule a reminder that is shown."}]


class RouterRequestTest(unittest.TestCase):
    def test_state_carries_earlier_turns_and_the_latest_message(self):
        self.assertEqual(server.router_state(HISTORY),
                         "Earlier:\nUser: what time is it\nAssistant used: now\n"
                         "Assistant: Ten o'clock.\n\n"
                         "Latest user message: and set a reminder for noon")

    def test_plumbing_is_never_an_option_and_none_always_is(self):
        body = server.router_request(HISTORY, OFFERED)
        crit = body["questions"]["tool"]["criteria"]
        self.assertEqual(list(crit), ["none", "now", "set_reminder"])
        self.assertEqual(crit["now"], "The server's local date")

    def test_clm_option_texts_include_the_tool_name(self):
        body = server.router_request(HISTORY, OFFERED, 'clm-latest', 'clm')
        crit = body["questions"]["tool"]["criteria"]
        self.assertEqual(body["model"], 'clm-latest')
        self.assertEqual(crit["now"], "now: The server's local date")
        self.assertTrue(crit["none"].startswith("none: "))

    def test_no_capability_tools_means_no_request(self):
        self.assertIsNone(server.router_request(HISTORY, OFFERED[:2]))


class RouterShadowTest(TrajectoryCase):
    def answer(self, choice):
        return {"answers": {"tool": {"type": "choice", "choice": choice,
                                     "probabilities": {choice: 0.9, "none": 0.1}}}}

    async def test_turn_records_pick_next_to_the_first_real_tool(self):
        self.patch_env(ROUTER_URL='http://router.test')
        post = mock.patch.object(server, '_post_json',
                                 return_value=self.answer('set_reminder'))
        sent = post.start()
        self.addCleanup(post.stop)
        self.fake.push_sse(tool_stream([("c0", "say", {"text": "Sure."}),
                                        ("c1", "now", {})]))
        self.fake.push_sse(tool_stream([("c2", "end_turn", {})]))
        frames = await self.meta_turn('rt1', text='remind me at noon')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(sent.call_args.args[1], '/v1/systemone')
        await fakes.eventually(lambda: any(
            r[0] == 'router' for r in self.db_rows(
                'SELECT kind, role, text FROM events')))
        rows = [json.loads(r[2]) for r in self.db_rows(
            'SELECT kind, role, text FROM events') if r[0] == 'router']
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["pick"], "set_reminder")
        self.assertEqual(rows[0]["actual"], "now")
        self.assertFalse(rows[0]["cut"])

    async def test_a_dead_router_costs_the_turn_nothing(self):
        self.patch_env(ROUTER_URL='http://router.test')
        post = mock.patch.object(server, '_post_json',
                                 side_effect=OSError('connection refused'))
        post.start()
        self.addCleanup(post.stop)
        self.fake.push_sse(tool_stream([("c0", "say", {"text": "Hi."}),
                                        ("c1", "end_turn", {})]))
        frames = await self.meta_turn('rt2')

        self.assertNotIn('chat_err', kinds(frames))
        await self.event_rows(2)
        self.assertFalse([r for r in self.db_rows(
            'SELECT kind FROM events') if r[0] == 'router'])

    async def test_off_by_default(self):
        post = mock.patch.object(server, '_post_json')
        sent = post.start()
        self.addCleanup(post.stop)
        self.fake.push_sse(tool_stream([("c0", "say", {"text": "Hi."}),
                                        ("c1", "end_turn", {})]))
        await self.meta_turn('rt3')
        self.assertFalse(any(c.args[1] == '/v1/systemone'
                             for c in sent.call_args_list))


class RouterActiveTest(TrajectoryCase):
    def router(self, choice):
        self.patch_env(ROUTER_URL='http://router.test', ROUTER_MODE='active')
        post = mock.patch.object(server, '_post_json', return_value={
            'answers': {'tool': {'choice': choice,
                                 'probabilities': {choice: 0.9}}}})
        post.start()
        self.addCleanup(post.stop)

    async def test_none_turn_offers_only_the_speech_tools(self):
        self.router('none')
        self.fake.push_sse(tool_stream([('s', 'say', {'text': 'Hello.'}),
                                        ('e', 'end_turn', {})]))
        frames = await self.meta_turn('active-none', text='say hello')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(sorted(t['function']['name'] for t in
                                self.fake.requests[0]['payload']['tools']),
                         ['end_turn', 'say'],
                         'none removes capability tools, never say/end_turn')
        self.assertNotIn('say:', final(frames))
        await fakes.eventually(lambda: any(
            r[0] == 'router' for r in self.db_rows(
                'SELECT kind, role, text FROM events')))
        event = next(json.loads(r[2]) for r in self.db_rows(
            'SELECT kind, role, text FROM events') if r[0] == 'router')
        self.assertEqual((event['pick'], event['actual']), ('none', 'none'))
        self.assertEqual((event['mode'], event['applied']), ('active', True))

    async def test_none_overrides_a_folder_turns_forced_first_tool(self):
        self.router('none')
        self.fake.push_sse(text_stream(['Hello.']))
        async with PortalServer() as portal:
            chat = await open_chat(portal, 'active-folder-none')
            bridge = await attach_bridge(portal, 'active-folder-none', chat)
            await chat.send(json.dumps({'t': 'chat', 'text': 'hello'}))
            frames = await finish_turn(chat, bridge)

        self.assertNotIn('chat_err', kinds(frames))
        self.assertNotIn('tools', self.fake.requests[0]['payload'])

    async def test_selected_tool_is_the_only_one_offered_first(self):
        self.router('now')
        self.fake.push_sse(tool_stream([('n', 'now', {})]))
        self.fake.push_sse(tool_stream([('s', 'say', {'text': 'It is noon.'}),
                                        ('e', 'end_turn', {})]))
        frames = await self.meta_turn('active-now', text='what time is it')

        self.assertNotIn('chat_err', kinds(frames))
        first, second = [r['payload'] for r in self.fake.requests]
        self.assertEqual([t['function']['name'] for t in first['tools']], ['now'])
        self.assertEqual(first['tool_choice'],
                         {'type': 'function', 'function': {'name': 'now'}})
        self.assertIn('say', [t['function']['name'] for t in second['tools']])
        self.assertEqual(second['tool_choice'], 'auto')

    async def test_a_shadow_router_is_recorded_beside_the_active_one_and_never_applied(self):
        self.patch_env(ROUTER_URL='http://router.test', ROUTER_MODE='active',
                       ROUTER_MODEL='serving', ROUTER_SHADOW_URL='http://shadow.test',
                       ROUTER_SHADOW_MODEL='candidate', ROUTER_SHADOW_PROVIDER='clm')
        picks = {'http://router.test': 'now', 'http://shadow.test': 'none'}
        post = mock.patch.object(server, '_post_json', side_effect=lambda url, path, body, h: {
            'answers': {'tool': {'choice': picks[url], 'probabilities': {picks[url]: 0.9}}}})
        sent = post.start()
        self.addCleanup(post.stop)
        self.fake.push_sse(tool_stream([('n', 'now', {})]))
        self.fake.push_sse(tool_stream([('s', 'say', {'text': 'It is noon.'}),
                                        ('e', 'end_turn', {})]))
        frames = await self.meta_turn('active-shadow', text='what time is it')

        self.assertNotIn('chat_err', kinds(frames))
        first = self.fake.requests[0]['payload']
        self.assertEqual([t['function']['name'] for t in first['tools']], ['now'],
                         'only the active router steers the call')
        self.assertEqual({c.args[2]['model'] for c in sent.call_args_list},
                         {'serving', 'candidate'})
        shadow_request = next(c.args[2] for c in sent.call_args_list
                              if c.args[0] == 'http://shadow.test')
        self.assertTrue(shadow_request['questions']['tool']['criteria']['none'].startswith('none: '))
        self.assertTrue(shadow_request['questions']['tool']['criteria']['now'].startswith('now: '))
        await fakes.eventually(lambda: sum(
            r[0] == 'router' for r in self.db_rows('SELECT kind FROM events')) == 2)
        events = {e['model']: e for e in (json.loads(r[2]) for r in self.db_rows(
            'SELECT kind, role, text FROM events') if r[0] == 'router')}
        self.assertEqual((events['serving']['mode'], events['serving']['applied'],
                          events['serving']['pick']), ('active', True, 'now'))
        self.assertEqual((events['candidate']['mode'], events['candidate']['applied'],
                          events['candidate']['pick'], events['candidate']['actual']),
                         ('shadow', False, 'none', 'now'))

    async def test_router_outage_falls_back_to_the_existing_llm_choice(self):
        self.patch_env(ROUTER_URL='http://router.test', ROUTER_MODE='active')
        post = mock.patch.object(server, '_post_json', side_effect=OSError('down'))
        post.start()
        self.addCleanup(post.stop)
        self.fake.push_sse(tool_stream([('s', 'say', {'text': 'Hello.'}),
                                        ('e', 'end_turn', {})]))
        frames = await self.meta_turn('active-down')

        self.assertNotIn('chat_err', kinds(frames))
        self.assertEqual(self.fake.requests[0]['payload']['tool_choice'], 'auto')


if __name__ == '__main__':
    unittest.main()
