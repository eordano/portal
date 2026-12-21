"""Web tools: the proxy-gated web_search/fetch_url pair.

Every assertion about egress runs against a real HTTP forward proxy on
loopback. The target hosts are fabricated names (web.test, kagi.test) that
no resolver answers, so an implementation that dialed a target directly
would fail DNS instead of silently passing; WebCase fakes their resolution
to a public address so they still pass the SSRF gate's hostname check.
"""

import http.server
import ipaddress
import json
import socket
import threading
import time
import types
import unittest
from unittest import mock
from urllib.parse import quote

from fakes import kinds, tool_stream
from fakes import tool_results
from fakes import PortalServer, chat_turn, final, open_chat, recv_json, text_stream

import server

from test_meta import MetaCase

class FakeProxy:
    """urllib sends a plain-http request to a forward proxy as an
    absolute-URI GET, so the recorded request line itself proves the
    transit. Routes map that absolute URI to (status, content_type, body,
    extra_headers) or to a callable(handler)."""

    def __init__(self):
        self.routes = {}
        self.requests = []

    def __enter__(self):
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def do_GET(self):
                outer.requests.append({'path': self.path,
                                       'headers': dict(self.headers)})
                route = outer.routes.get(self.path)
                if route is None:
                    self.reply(404, 'text/plain', b'no route')
                elif callable(route):
                    route(self)
                else:
                    self.reply(*route)

            def reply(self, status, ctype, body, extra=()):
                try:
                    self.send_response(status)
                    for k, v in extra:
                        self.send_header(k, v)
                    self.send_header('Content-Type', ctype)
                    self.send_header('Content-Length', str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                except (BrokenPipeError, ConnectionResetError):
                    pass

            def log_message(self, *args):
                pass

        self.httpd = http.server.ThreadingHTTPServer(('127.0.0.1', 0),
                                                     Handler)
        self.httpd.daemon_threads = True
        self.url = 'http://127.0.0.1:%d' % self.httpd.server_address[1]
        threading.Thread(target=self.httpd.serve_forever,
                         daemon=True).start()
        return self

    def __exit__(self, *exc):
        self.httpd.shutdown()
        self.httpd.server_close()

def tool_content(room, cid):
    """The full result the model saw, straight from the room history: the
    tool_result frame only carries a 160-char preview."""
    for m in server.ROOMS[room].history:
        if m.get('role') == 'tool' and m.get('tool_call_id') == cid:
            return m['content']
    raise AssertionError('no tool result for %s' % cid)

class GatingTest(unittest.TestCase):
    """No proxy, no tool -- and no key, no web_search."""

    def test_no_proxy_means_no_web_tools(self):
        with mock.patch.multiple(server, FETCH_PROXY='', KAGI_KEY='k'):
            self.assertEqual(server.web_tools(), [])

    def test_proxy_without_a_key_offers_fetch_url_only(self):
        with mock.patch.multiple(server, FETCH_PROXY='http://p:1',
                                 KAGI_KEY=''):
            self.assertEqual([t['name'] for t in server.web_tools()],
                             ['fetch_url'])

    def test_proxy_and_key_offer_both(self):
        with mock.patch.multiple(server, FETCH_PROXY='http://p:1',
                                 KAGI_KEY='k'):
            self.assertEqual([t['name'] for t in server.web_tools()],
                             ['web_search', 'fetch_url'])

    def test_room_must_enable_web_even_when_proxy_is_configured(self):
        room = server.Room('web-off')
        room.audio = object()
        with mock.patch.multiple(server, FETCH_PROXY='http://p:1', KAGI_KEY='k'):
            self.assertFalse(server.set_room_prompt(room, {'web': False})['web'])
            self.assertFalse(any(t['name'] in ('fetch_url', 'web_search')
                                 for t in server.offered_tools(room)))
            self.assertTrue(server.set_room_prompt(room, {'web': True})['web'])
            self.assertEqual([t['name'] for t in server.offered_tools(room)
                              if t['name'] in ('fetch_url', 'web_search')],
                             ['web_search', 'fetch_url'])
            self.assertFalse(server.set_room_prompt(room, {'web': False})['web'])
            self.assertNotIn('fetch_url', server.system_for(room))
        with mock.patch.object(server, 'FETCH_PROXY', ''):
            self.assertFalse(server.set_room_prompt(room, {'web': True})['web'])

    def test_the_brief_matches_what_is_offered(self):
        room = types.SimpleNamespace(bridge=None, tools=[], audio=object(), web=True)
        with mock.patch.object(server, 'META_ON', True):
            with mock.patch.multiple(server, FETCH_PROXY='', KAGI_KEY=''):
                bare = server.system_for(room)
            with mock.patch.multiple(server, FETCH_PROXY='http://p:1',
                                     KAGI_KEY=''):
                proxied = server.system_for(room)
            with mock.patch.multiple(server, FETCH_PROXY='http://p:1',
                                     KAGI_KEY='k'):
                keyed = server.system_for(room)
        self.assertNotIn('fetch_url', bare)
        self.assertNotIn('web_search', bare)
        self.assertIn('fetch_url', proxied)
        self.assertNotIn('web_search', proxied)
        self.assertIn('fetch_url', keyed)
        self.assertIn('web_search', keyed)

    def test_a_typed_room_gets_the_tools_without_the_voice_words(self):
        typed = types.SimpleNamespace(bridge=None, tools=[], audio=None,
                                      web=True, code=True)
        voiced = types.SimpleNamespace(bridge=None, tools=[], audio=object(),
                                       web=True, code=True)
        with mock.patch.multiple(server, META_ON=True, KAGI_KEY='',
                                 FETCH_PROXY='http://p:1'):
            t, v = server.system_for(typed), server.system_for(voiced)
            offered = {x['name'] for x in server.offered_tools(typed)}
        self.assertTrue({'fetch_url', 'code_search', 'spawn_agents'} <= offered)
        self.assertFalse({x['name'] for x in server.META_TOOLS} & offered,
                         'say, end_turn and the voice knobs need a voice lane')
        self.assertNotIn(server.META_BRIEF, t)
        self.assertIn(server.META_BRIEF, v)
        for brief in (server.WEB_BRIEFS['fetch_url'], server.CODE_BRIEF):
            self.assertIn(brief, t)
            self.assertIn(brief, v)
        self.assertIn(server.SPAWN_TYPED_BRIEF, t)
        self.assertNotIn(server.SPAWN_BRIEF, t)
        self.assertIn(server.SPAWN_BRIEF, v)
        self.assertNotIn(server.CODE_META_TAIL, t)
        self.assertIn(server.CODE_META_TAIL, v)

class CheckUrlTest(unittest.TestCase):
    def test_public_hosts_and_addresses_pass(self):
        for url in ('http://example.org/a', 'https://kagi.com/x',
                    'http://8.8.8.8/'):
            self.assertIsNone(server.check_url(url), url)

    def test_non_global_literals_and_odd_schemes_are_refused(self):
        for url in ('http://127.0.0.1/x', 'http://10.0.0.1/x',
                    'http://192.168.1.7/x', 'http://169.254.9.9/x',
                    'http://100.100.100.100/x', 'http://[::1]/x',
                    'http://[fe80::1]/x', 'file:///etc/passwd',
                    'ftp://example.org/x', 'gopher://example.org/x',
                    'http:///nohost'):
            self.assertIsNotNone(server.check_url(url), url)

class CheckUrlResolvedTest(unittest.TestCase):
    """The hostname half of the SSRF gate, resolver faked per test."""

    def gai(self, addrs):
        return mock.patch('socket.getaddrinfo', lambda *a, **kw: [
            (socket.AF_INET6 if ':' in ip else socket.AF_INET,
             socket.SOCK_STREAM, socket.IPPROTO_TCP, '', (ip, 0))
            for ip in addrs])

    def test_a_public_resolving_name_passes(self):
        with self.gai(['93.184.216.34',
                       '2606:2800:220:1:248:1893:25c8:1946']):
            self.assertIsNone(server.check_url_resolved('http://ok.test/x'))

    def test_an_internal_resolving_name_is_refused(self):
        with self.gai(['127.0.0.1']):
            self.assertIn('not a public address',
                          server.check_url_resolved('http://evil.test/x'))

    def test_one_private_address_among_public_ones_refuses_the_name(self):
        for bad in ('10.0.0.5', '169.254.169.254', 'fd00::1'):
            with self.gai(['93.184.216.34', bad]):
                self.assertIn('not a public address',
                              server.check_url_resolved('http://mixed.test/x'),
                              bad)

    def test_an_unresolvable_name_is_refused(self):
        def boom(*a, **kw):
            raise socket.gaierror(8, 'nodename nor servname provided')
        with mock.patch('socket.getaddrinfo', boom):
            self.assertIn('did not resolve',
                          server.check_url_resolved('http://gone.test/x'))

    def test_literals_short_circuit_without_resolving(self):
        def never(*a, **kw):
            raise AssertionError('a literal must never hit the resolver')
        with mock.patch('socket.getaddrinfo', never):
            self.assertIsNone(server.check_url_resolved('http://8.8.8.8/x'))
            self.assertIn('not a public address',
                          server.check_url_resolved('http://127.0.0.1/x'))

class WebCase(MetaCase):
    WEB = True
    """A full meta turn against the fake proxy: dispatch, executor,
    emit_tool_result, and the is_error path all exercised end to end."""

    async def asyncSetUp(self):
        await super().asyncSetUp()
        self.resolves = {}
        real_gai = socket.getaddrinfo

        def gai(host, *args, **kw):
            if isinstance(host, str):
                try:
                    ipaddress.ip_address(host)
                except ValueError:
                    addr = self.resolves.get(host, '93.184.216.34')
                    return [(socket.AF_INET, socket.SOCK_STREAM,
                             socket.IPPROTO_TCP, '', (addr, 0))]
            return real_gai(host, *args, **kw)

        gai_patch = mock.patch('socket.getaddrinfo', gai)
        gai_patch.start()
        self.addCleanup(gai_patch.stop)

    async def web_turn(self, room, calls, proxy, key=''):
        for call in calls:
            self.fake.push_sse(tool_stream([call]))
        self.fake.push_sse(tool_stream([("csay", "say", {"text": "Done."}),
                                        ("cend", "end_turn", {})]))
        with mock.patch.multiple(server, FETCH_PROXY=proxy.url,
                                 KAGI_KEY=key):
            frames, _ = await self.run_turn(room)
        self.assertNotIn('chat_err', kinds(frames),
                         'a web tool failure must never be turn-fatal')
        return frames

class OfferTest(WebCase):
    async def test_configured_web_tools_ride_after_the_meta_tools(self):
        with FakeProxy() as proxy:
            await self.web_turn('wo1', [], proxy, key='k')
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertEqual(offered,
                         [t['name'] for t in server.META_TOOLS]
                         + ['web_search', 'fetch_url', 'spawn_agents'],
                         'web tools are something to delegate, so '
                         'spawn_agents rides behind them')
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertIn('web_search', system)
        self.assertIn('fetch_url', system)

    async def test_unconfigured_turns_offer_no_web_tools(self):
        self.fake.push_sse(tool_stream([("cends", "say", {"text": "Done."}), ("cend", "end_turn", {})]))
        with mock.patch.multiple(server, FETCH_PROXY='', KAGI_KEY='k'):
            frames, _ = await self.run_turn('wo2')
        self.assertNotIn('chat_err', kinds(frames))
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertEqual(offered, [t['name'] for t in server.META_TOOLS])
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertNotIn('web_search', system)
        self.assertNotIn('fetch_url', system)

class TypedWebTest(WebCase):
    """A typed room, no audio lane, runs the plain loop with the same web
    tools: Explore the web works without voice."""

    async def test_a_typed_room_fetches_without_a_voice_lane(self):
        self.fake.push_sse(tool_stream(
            [("t1", "fetch_url", {"url": "http://web.test/page"})]))
        self.fake.push_sse(text_stream(["Hello world."]))
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/page'] = (200, 'text/html', PAGE)
            with mock.patch.multiple(server, FETCH_PROXY=proxy.url,
                                     KAGI_KEY='k'):
                async with PortalServer() as portal:
                    chat = await open_chat(portal, 'tw1')
                    await chat.send(json.dumps({"t": "prompt", "text": "",
                                                "web": True}))
                    ok = await recv_json(chat)
                    while ok.get('t') != 'prompt_ok':
                        ok = await recv_json(chat)
                    self.assertTrue(ok.get('web'))
                    frames = await chat_turn(self, chat, 'look it up')
                    await chat.close()
        offered = [t['function']['name']
                   for t in self.fake.requests[0]['payload']['tools']]
        self.assertEqual(offered, ['web_search', 'fetch_url', 'spawn_agents'],
                         'the web tools without say or end_turn')
        system = self.fake.requests[0]['payload']['messages'][0]['content']
        self.assertIn('fetch_url', system)
        self.assertNotIn(server.META_BRIEF, system)
        self.assertTrue(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertEqual(tool_content('tw1', 't1'),
                         'The & Title\n\nHello world & more.')
        self.assertEqual(final(frames), 'Hello world.')

PAGE = (b'<html><head><title>The &amp; Title</title>'
        b'<script>var x = "<b>never this</b>";</script>'
        b'<style>body { color: red; }</style></head>'
        b'<body><p>Hello   <b>world</b> &amp; more.</p></body></html>')

class FetchUrlTest(WebCase):
    async def test_fetch_goes_through_the_proxy_and_strips_the_page(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/page'] = (200, 'text/html', PAGE)
            frames = await self.web_turn(
                'wf1', [("c1", "fetch_url", {"url": "http://web.test/page"})],
                proxy)
        self.assertEqual(proxy.requests[0]['path'], 'http://web.test/page',
                         'the absolute URI on the proxy is the request: '
                         'nothing dialed web.test itself')
        res = tool_results(frames, 'fetch_url')[0]
        self.assertTrue(res['ok'])
        self.assertEqual(tool_content('wf1', 'c1'),
                         'The & Title\n\nHello world & more.')

    async def test_a_private_address_never_reaches_the_proxy(self):
        with FakeProxy() as proxy:
            frames = await self.web_turn(
                'wf2', [("c1", "fetch_url",
                         {"url": "http://192.168.1.7/router"})], proxy)
            self.assertEqual(proxy.requests, [])
        res = tool_results(frames, 'fetch_url')[0]
        self.assertFalse(res['ok'])
        self.assertIn('not a public address', tool_content('wf2', 'c1'))

    async def test_a_non_http_scheme_is_refused(self):
        with FakeProxy() as proxy:
            frames = await self.web_turn(
                'wf3', [("c1", "fetch_url", {"url": "file:///etc/passwd"})],
                proxy)
            self.assertEqual(proxy.requests, [])
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('only http(s)', tool_content('wf3', 'c1'))

    async def test_a_redirect_is_followed_and_revalidated_per_hop(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/a'] = (
                302, 'text/plain', b'', [('Location', 'http://web.test/b')])
            proxy.routes['http://web.test/b'] = (200, 'text/plain', b'made it')
            frames = await self.web_turn(
                'wf4', [("c1", "fetch_url", {"url": "http://web.test/a"})],
                proxy)
            self.assertEqual([r['path'] for r in proxy.requests],
                             ['http://web.test/a', 'http://web.test/b'])
        self.assertTrue(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertEqual(tool_content('wf4', 'c1'), 'made it')

    async def test_a_redirect_to_a_private_address_stops_cold(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/hop'] = (
                302, 'text/plain', b'', [('Location', 'http://10.0.0.5/s')])
            frames = await self.web_turn(
                'wf5', [("c1", "fetch_url", {"url": "http://web.test/hop"})],
                proxy)
            self.assertEqual(len(proxy.requests), 1,
                             'the private hop must never leave the server')
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('not a public address', tool_content('wf5', 'c1'))

    async def test_a_redirect_loop_gives_up_at_the_cap(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/loop'] = (
                302, 'text/plain', b'',
                [('Location', 'http://web.test/loop')])
            frames = await self.web_turn(
                'wf6', [("c1", "fetch_url", {"url": "http://web.test/loop"})],
                proxy)
            self.assertEqual(len(proxy.requests),
                             server.WEB_MAX_REDIRECTS + 1)
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('redirects', tool_content('wf6', 'c1'))

    async def test_an_upstream_500_is_an_is_error_result(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/dead'] = (500, 'text/plain', b'boom')
            frames = await self.web_turn(
                'wf7', [("c1", "fetch_url", {"url": "http://web.test/dead"})],
                proxy)
        res = tool_results(frames, 'fetch_url')[0]
        self.assertFalse(res['ok'])
        content = tool_content('wf7', 'c1')
        self.assertIn('500', content)
        self.assertIn('boom', content)
        self.assertEqual(kinds(frames)[-1], 'chat_final')

    async def test_a_non_text_answer_is_refused_not_decoded(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/img'] = (
                200, 'image/png', b'\x89PNG....')
            frames = await self.web_turn(
                'wf8', [("c1", "fetch_url", {"url": "http://web.test/img"})],
                proxy)
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('image/png is not text', tool_content('wf8', 'c1'))

    async def test_the_body_read_is_size_capped_with_a_note(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/big'] = (
                200, 'text/plain', b'word ' * 100)
            with mock.patch.object(server, 'WEB_MAX_BYTES', 64):
                frames = await self.web_turn(
                    'wf9', [("c1", "fetch_url",
                             {"url": "http://web.test/big"})], proxy)
        self.assertTrue(tool_results(frames, 'fetch_url')[0]['ok'])
        content = tool_content('wf9', 'c1')
        self.assertTrue(content.startswith('word word'))
        self.assertIn('[truncated', content)
        self.assertLess(len(content), 64 + 60)

    async def test_a_stalled_page_times_out_as_a_tool_error(self):
        def stall(handler):
            time.sleep(1.5)
            handler.reply(200, 'text/plain', b'late')

        with FakeProxy() as proxy:
            proxy.routes['http://web.test/slow'] = stall
            with mock.patch.object(server, 'WEB_TIMEOUT', 0.4):
                frames = await self.web_turn(
                    'wf10', [("c1", "fetch_url",
                              {"url": "http://web.test/slow"})], proxy)
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('timed out', tool_content('wf10', 'c1').lower())

    async def test_a_missing_url_is_an_argument_error(self):
        with FakeProxy() as proxy:
            frames = await self.web_turn(
                'wf11', [("c1", "fetch_url", {})], proxy)
            self.assertEqual(proxy.requests, [])
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertEqual(tool_content('wf11', 'c1'), 'url is required')

class ResolveGuardTest(WebCase):
    """The gate resolves hostnames too, end to end through a turn."""

    async def test_an_internal_resolving_hostname_never_reaches_the_proxy(self):
        self.resolves['intranet.test'] = '127.0.0.1'
        with FakeProxy() as proxy:
            frames = await self.web_turn(
                'rg1', [("c1", "fetch_url",
                         {"url": "http://intranet.test/admin"})], proxy)
            self.assertEqual(proxy.requests, [],
                             'the refused fetch must produce zero proxy '
                             'traffic')
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('not a public address', tool_content('rg1', 'c1'))

    async def test_a_public_resolving_hostname_passes(self):
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/ok'] = (200, 'text/plain', b'fine')
            frames = await self.web_turn(
                'rg2', [("c1", "fetch_url", {"url": "http://web.test/ok"})],
                proxy)
        self.assertTrue(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertEqual(tool_content('rg2', 'c1'), 'fine')

    async def test_a_redirect_to_an_internal_resolving_name_stops_mid_chain(self):
        self.resolves['intranet.test'] = '10.0.0.5'
        with FakeProxy() as proxy:
            proxy.routes['http://web.test/hop'] = (
                302, 'text/plain', b'',
                [('Location', 'http://intranet.test/s')])
            frames = await self.web_turn(
                'rg3', [("c1", "fetch_url", {"url": "http://web.test/hop"})],
                proxy)
            self.assertEqual(len(proxy.requests), 1,
                             'only the public first hop may transit')
        self.assertFalse(tool_results(frames, 'fetch_url')[0]['ok'])
        self.assertIn('not a public address', tool_content('rg3', 'c1'))

KAGI_DOC = {"data":
            [{"t": 0, "title": "Result %d" % i,
              "url": "http://r%d.test/" % i,
              "snippet": "About <b>thing</b> %d" % i}
             for i in range(8)]
            + [{"t": 1, "list": ["related", "searches"]}]}

class WebSearchTest(WebCase):
    KAGI_TEST_URL = 'http://kagi.test/api/v0/search?q='

    async def search_turn(self, room, query, proxy):
        with mock.patch.object(server, 'KAGI_URL', self.KAGI_TEST_URL):
            return await self.web_turn(
                room, [("c1", "web_search", {"query": query})], proxy,
                key='sekret')

    async def test_search_goes_through_the_proxy_with_the_bot_key(self):
        asked = self.KAGI_TEST_URL + quote('rust web servers')
        with FakeProxy() as proxy:
            proxy.routes[asked] = (200, 'application/json',
                                   json.dumps(KAGI_DOC).encode())
            frames = await self.search_turn('ws1', 'rust web servers', proxy)
            self.assertEqual(proxy.requests[0]['path'], asked)
            self.assertEqual(proxy.requests[0]['headers']['Authorization'],
                             'Bot sekret')
        res = tool_results(frames, 'web_search')[0]
        self.assertTrue(res['ok'])
        lines = tool_content('ws1', 'c1').split('\n')
        self.assertEqual(len(lines), server.WEB_RESULTS,
                         'top results only, related-search entries skipped')
        self.assertEqual(lines[0],
                         'Result 0 -- http://r0.test/ -- About thing 0')
        self.assertEqual(lines[-1],
                         'Result 5 -- http://r5.test/ -- About thing 5')

    async def test_a_kagi_500_is_an_is_error_result(self):
        asked = self.KAGI_TEST_URL + quote('x')
        with FakeProxy() as proxy:
            proxy.routes[asked] = (500, 'application/json', b'{"err": 1}')
            frames = await self.search_turn('ws2', 'x', proxy)
        self.assertFalse(tool_results(frames, 'web_search')[0]['ok'])
        self.assertIn('kagi 500', tool_content('ws2', 'c1'))

    async def test_an_empty_query_is_an_argument_error(self):
        with FakeProxy() as proxy:
            frames = await self.search_turn('ws3', '  ', proxy)
            self.assertEqual(proxy.requests, [])
        self.assertFalse(tool_results(frames, 'web_search')[0]['ok'])
        self.assertEqual(tool_content('ws3', 'c1'), 'query is required')

    async def test_without_a_key_web_search_stays_a_bridge_unknown(self):
        """The half-configured case behaves exactly as before the feature:
        the name is not offered and a call to it anyway falls through to the
        bridge path."""
        self.fake.push_sse(tool_stream([("c1", "web_search", {"query": "q"})]))
        self.fake.push_sse(tool_stream([("cends", "say", {"text": "Done."}), ("cend", "end_turn", {})]))
        with FakeProxy() as proxy:
            with mock.patch.multiple(server, FETCH_PROXY=proxy.url,
                                     KAGI_KEY=''):
                frames, _ = await self.run_turn('ws4')
            self.assertEqual(proxy.requests, [])
        self.assertNotIn('chat_err', kinds(frames))
        res = tool_results(frames, 'web_search')[0]
        self.assertFalse(res['ok'])
        self.assertIn('web_search is not a tool offered', tool_content('ws4', 'c1'),
                      'an unoffered tool is refused before the bridge, with the reason')

if __name__ == '__main__':
    unittest.main()
