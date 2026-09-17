"""Server-defined presets and the t:server_status snapshot: what the settings
sheet needs to offer other backends, pre-picked models and voices, and to say
what the server actually has loaded."""

import asyncio
import json
import unittest
from unittest import mock

import fakes
from fakes import PortalServer, drain_for, open_chat, recv_json

import server

from test_toolstream import http_get

SECRET = 'sk-status-secret'

PRESETS = [
    {"name": "Claude", "api": "anthropic", "host": "api.anthropic.com",
     "model": "claude-opus-5"},
    {"name": "Local", "api": "openai", "host": "llm.test", "model": "m"},
]

# The rust speaches-plus /v1/models shape: every entry carries id/object/
# created/owned_by/root plus a task, TTS entries add voices and sample_rate,
# loaded chat models ride the same listing with task "chat".
AUDIO_MODELS = {
    "object": "list",
    "data": [
        {"id": "deepdml/faster-whisper-large-v3-turbo-ct2", "object": "model",
         "created": 1, "owned_by": "deepdml",
         "root": "deepdml/faster-whisper-large-v3-turbo-ct2",
         "task": "automatic-speech-recognition"},
        {"id": "speaches-ai/Kokoro-82M-v1.0-ONNX", "object": "model",
         "created": 1, "owned_by": "speaches-ai",
         "root": "speaches-ai/Kokoro-82M-v1.0-ONNX",
         "task": "text-to-speech", "sample_rate": 24000,
         "voices": ["af_heart", "af_bella"]},
        {"id": "google/gemma-3n-E4B-it", "object": "model",
         "created": 1, "owned_by": "google",
         "root": "google/gemma-3n-E4B-it",
         "task": "chat", "spec_decode": "on"},
        {"id": "silero_vad_v6", "object": "model",
         "created": 1, "owned_by": "snakers4", "root": "silero_vad_v6",
         "task": "voice-activity-detection"},
        {"bad": "no id, dropped"},
    ],
}

AUDIO_ROWS = [
    {"id": "deepdml/faster-whisper-large-v3-turbo-ct2",
     "task": "automatic-speech-recognition"},
    {"id": "speaches-ai/Kokoro-82M-v1.0-ONNX", "task": "text-to-speech"},
    {"id": "google/gemma-3n-E4B-it", "task": "chat"},
    {"id": "silero_vad_v6", "task": "voice-activity-detection"},
]


class PresetParseTest(unittest.TestCase):
    def test_valid_presets_parse_to_the_four_field_shape(self):
        self.assertEqual(server.parse_presets(json.dumps(PRESETS)), PRESETS)

    def test_extra_fields_are_stripped_so_a_key_never_survives(self):
        raw = json.dumps([dict(PRESETS[0], key='sk-oops', extra=1)])
        got = server.parse_presets(raw)
        self.assertEqual(got, [PRESETS[0]])
        self.assertNotIn('sk-oops', json.dumps(got))

    def test_bad_json_reads_as_no_presets(self):
        self.assertEqual(server.parse_presets('{nope'), [])
        self.assertEqual(server.parse_presets(''), [])
        self.assertEqual(server.parse_presets(None), [])

    def test_a_non_list_document_reads_as_no_presets(self):
        self.assertEqual(server.parse_presets('{"name": "x"}'), [])
        self.assertEqual(server.parse_presets('"top"'), [])

    def test_entries_missing_fields_or_off_api_are_dropped(self):
        raw = json.dumps([
            {"name": "no-host", "api": "openai", "model": "m"},
            {"name": "bad-api", "api": "grpc", "host": "h", "model": "m"},
            {"name": "", "api": "openai", "host": "h", "model": "m"},
            "not-a-dict",
            PRESETS[1],
        ])
        self.assertEqual(server.parse_presets(raw), [PRESETS[1]])

    def test_preset_hosts_join_the_allowlist_by_construction(self):
        with mock.patch.object(server, 'AGENT_HOST', 'llm.test'):
            hosts = server.allowed_hosts(PRESETS)
        self.assertIn('llm.test', hosts)
        self.assertIn('api.anthropic.com', hosts,
                      'a preset the server advertises must be selectable '
                      'through t:config')


class PresetDefaultsTest(unittest.IsolatedAsyncioTestCase):
    async def get_defaults(self, portal):
        status, body = await http_get(portal.port, '/portal-defaults.js')
        self.assertEqual(status, 200)
        text = body.decode()
        prefix = 'window.__PORTAL_DEFAULTS = '
        self.assertTrue(text.startswith(prefix), text[:60])
        return json.loads(text[len(prefix):].rstrip().rstrip(';'))

    async def test_presets_ride_the_served_defaults(self):
        with mock.patch.object(server, 'PRESETS', PRESETS):
            async with PortalServer() as portal:
                doc = await self.get_defaults(portal)
        self.assertEqual(doc['presets'], PRESETS)

    async def test_no_presets_serves_an_empty_list_not_a_missing_key(self):
        with mock.patch.object(server, 'PRESETS', []):
            async with PortalServer() as portal:
                doc = await self.get_defaults(portal)
        self.assertEqual(doc['presets'], [])

    async def test_the_page_id_rides_the_defaults_and_the_bridge_frame(self):
        # A tab loaded before a deploy holds the old id in its defaults
        # script; the bridge frame that opens every connect carries the
        # running server's. The client reloads when they disagree, so the
        # two must actually match on a healthy server.
        async with PortalServer() as portal:
            doc = await self.get_defaults(portal)
            ws = await portal.connect('realtime', 'pg1')
            frame = await recv_json(ws)
            await ws.close()
        self.assertEqual(frame['t'], 'bridge')
        self.assertEqual(frame['page'], doc['page'])
        self.assertEqual(doc['page'], server.PAGE_ID)


class StatusCase(fakes.AgentCase):
    ENV = dict(AGENT_KEY=SECRET,
               SPEACHES_URL='https://audio.test/v1/realtime?intent=x',
               SPEACHES_WS='wss://audio.test',
               FETCH_PROXY='http://127.0.0.1:9', META_ON=True, TRAJECTORY=None)

    async def asyncSetUp(self):
        await super().asyncSetUp()
        fakes.reset_voices(self)

    async def ask_status(self, ws):
        """(raw frame, parsed) so a test can byte-scan what actually left."""
        await ws.send(json.dumps({"t": "server_status"}))
        raw = await asyncio.wait_for(ws.recv(), 5.0)
        while isinstance(raw, bytes):
            raw = await asyncio.wait_for(ws.recv(), 5.0)
        return raw, json.loads(raw)


class ServerStatusTest(StatusCase):
    async def test_the_full_snapshot_lands_on_the_asking_socket_only(self):
        self.fake.push_json({"data": [{"id": "m-1"}, {"id": "m-2"}]})
        self.fake.push_json(AUDIO_MODELS)
        self.fake.push_json(AUDIO_MODELS)
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ss1')
            other = await open_chat(portal, 'ss1')
            raw, doc = await self.ask_status(ws)
            leaked = await drain_for(other, 0.5)
            await other.close()
            await ws.close()

        self.assertEqual(doc, {
            "t": "server_status",
            "agent": {"api": "openai", "host": "llm.test", "model": "m",
                      "hasKey": True},
            "models": ["m-1", "m-2"],
            "audio": {"configured": True, "models": AUDIO_ROWS,
                      "voices": ["af_heart", "af_bella"]},
            "features": {"trajectory": False, "web": True, "meta": True},
        })
        self.assertNotIn(SECRET, raw,
                         'the key must never appear in a status frame')
        self.assertEqual([f for f in leaked
                          if f.get('t') == 'server_status'], [],
                         'the reply belongs to the asking socket alone')
        agent_req, audio_req = self.fake.requests[0], self.fake.requests[1]
        self.assertEqual((agent_req['host'], agent_req['path']),
                         ('llm.test', '/v1/models'))
        self.assertEqual(agent_req['headers'].get('Authorization'),
                         'Bearer ' + SECRET)
        self.assertEqual((audio_req['host'], audio_req['path']),
                         ('audio.test', '/v1/models'))

    async def test_feature_flags_follow_the_configuration(self):
        self.fake.push_json({"data": []})
        self.fake.push_json(AUDIO_MODELS)
        self.fake.push_json(AUDIO_MODELS)
        with mock.patch.multiple(server, TRAJECTORY=object(), FETCH_PROXY='',
                                 META_ON=False):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'ss2')
                _, doc = await self.ask_status(ws)
                await ws.close()
        self.assertEqual(doc['features'],
                         {"trajectory": True, "web": False, "meta": False})

    async def test_no_audio_upstream_reads_as_unconfigured_without_a_probe(self):
        self.fake.push_json({"data": [{"id": "m-1"}]})
        with mock.patch.multiple(server, SPEACHES_URL='', SPEACHES_WS=''):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'ss3')
                _, doc = await self.ask_status(ws)
                await ws.close()
        self.assertEqual(doc['models'], ['m-1'])
        self.assertEqual(doc['audio'],
                         {"configured": False, "models": [], "voices": []})
        self.assertEqual(len(self.fake.requests), 1,
                         'only the agent host may have been probed')

    async def test_a_dead_audio_upstream_degrades_per_field_not_to_an_error(self):
        self.fake.push_json({"data": [{"id": "m-1"}]})
        self.fake.push_raw(b'boom', status=500)
        self.fake.push_raw(b'boom', status=500)
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ss4')
            _, doc = await self.ask_status(ws)
            await ws.close()
        self.assertEqual(doc['t'], 'server_status')
        self.assertEqual(doc['models'], ['m-1'])
        self.assertEqual(doc['audio'],
                         {"configured": True, "models": [], "voices": []})

    async def test_a_dead_agent_host_still_reports_the_audio_side(self):
        self.fake.push_raw(b'no', status=500)
        self.fake.push_json(AUDIO_MODELS)
        self.fake.push_json(AUDIO_MODELS)
        async with PortalServer() as portal:
            ws = await open_chat(portal, 'ss5')
            raw, doc = await self.ask_status(ws)
            await ws.close()
        self.assertEqual(doc['t'], 'server_status')
        self.assertEqual(doc['models'], [])
        self.assertEqual(doc['audio']['models'], AUDIO_ROWS)
        self.assertEqual(doc['audio']['voices'], ["af_heart", "af_bella"])
        self.assertNotIn(SECRET, raw)

    async def test_the_snapshot_follows_the_per_connection_config(self):
        self.fake.push_json({"data": [{"id": "other-m"}]})
        self.fake.push_json(AUDIO_MODELS)
        self.fake.push_json(AUDIO_MODELS)
        with mock.patch.object(server, 'AGENT_ALLOWED_HOSTS',
                               frozenset({'llm.test', 'custom.example.com'})):
            async with PortalServer() as portal:
                ws = await open_chat(portal, 'ss6')
                await ws.send(json.dumps({
                    't': 'config', 'api': 'anthropic',
                    'host': 'custom.example.com', 'model': 'claude-x',
                    'key': 'sk-custom-secret'}))
                self.assertEqual((await recv_json(ws))['t'], 'config_ok')
                raw, doc = await self.ask_status(ws)
                await ws.close()
        self.assertEqual(doc['agent'],
                         {"api": "anthropic", "host": "custom.example.com",
                          "model": "claude-x", "hasKey": True})
        self.assertEqual(doc['models'], ['other-m'])
        self.assertEqual(self.fake.requests[0]['host'], 'custom.example.com')
        self.assertEqual(self.fake.requests[0]['headers'].get('x-api-key'),
                         'sk-custom-secret')
        self.assertNotIn('sk-custom-secret', raw)
        self.assertNotIn(SECRET, raw)


if __name__ == '__main__':
    unittest.main()
