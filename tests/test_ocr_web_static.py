"""The /ocr-web offline lane: the service worker ships with the scope grant
it needs to control /ocr-full-wgpu from under /ocr-web/, wasm bytes go out
as application/wasm so WebAssembly.instantiateStreaming accepts them, and
the /ocr-full-wgpu alias resolves to the page."""

import asyncio
import http.client
import re
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import fakes
from fakes import PortalServer

import server

from test_ocr_model_route import http_get_headers


class OcrWebStaticTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        static_dir = Path(tempfile.mkdtemp())
        (static_dir / 'ocr-web').mkdir()
        for name, data in [
            ('ocr-full-wgpu.html', b'<!doctype html>the wgpu page'),
            ('ocr-history.js', b'export const MAX_PAGES = 24;'),
            ('ocr-web/sw.js', b'// offline worker'),
            ('ocr-web/glue.js', b'export const STUB = false;'),
            ('ocr-web/nv_ocr_web_bg.wasm', b'\x00asm\x01\x00\x00\x00'),
        ]:
            (static_dir / name).write_bytes(data)
        self.static_dir = static_dir
        self.env = mock.patch.multiple(server, STATIC_DIR=static_dir)
        self.env.start()
        self.addCleanup(self.env.stop)

    async def test_service_worker_gets_root_scope_grant(self):
        async with PortalServer() as portal:
            status, headers, body = await http_get_headers(
                portal.port, '/ocr-web/sw.js')
        self.assertEqual(status, 200)
        self.assertEqual(headers.get('Service-Worker-Allowed'), '/')
        self.assertEqual(body, b'// offline worker')

    async def test_scope_grant_is_only_for_the_worker(self):
        async with PortalServer() as portal:
            status, headers, _ = await http_get_headers(
                portal.port, '/ocr-web/glue.js')
        self.assertEqual(status, 200)
        self.assertNotIn('Service-Worker-Allowed', headers)

    async def test_wasm_content_type(self):
        async with PortalServer() as portal:
            status, headers, body = await http_get_headers(
                portal.port, '/ocr-web/nv_ocr_web_bg.wasm')
        self.assertEqual(status, 200)
        self.assertEqual(headers.get('Content-Type'), 'application/wasm')
        self.assertEqual(body, b'\x00asm\x01\x00\x00\x00')

    async def test_page_alias_resolves(self):
        async with PortalServer() as portal:
            status, headers, body = await http_get_headers(
                portal.port, '/ocr-full-wgpu')
        self.assertEqual(status, 200)
        self.assertIn(b'the wgpu page', body)

    async def test_a_held_etag_answers_304_until_the_file_changes(self):
        def get(port, path, headers):
            conn = http.client.HTTPConnection('127.0.0.1', port, timeout=5)
            try:
                conn.request('GET', path, headers=headers)
                r = conn.getresponse()
                return r.status, dict(r.getheaders()), r.read()
            finally:
                conn.close()

        wasm = '/ocr-web/nv_ocr_web_bg.wasm'
        async with PortalServer() as portal:
            status, headers, body = await asyncio.to_thread(get, portal.port, wasm, {})
            self.assertEqual(status, 200)
            etag = headers['ETag']
            self.assertTrue(etag.startswith('"') and etag.endswith('"'))
            status, headers, body = await asyncio.to_thread(
                get, portal.port, wasm, {'If-None-Match': etag})
            self.assertEqual((status, body, headers['ETag']), (304, b'', etag))
            status, headers, body = await asyncio.to_thread(
                get, portal.port, wasm, {'If-None-Match': '"stale", ' + etag})
            self.assertEqual(status, 304)
            (self.static_dir / 'ocr-web' / 'nv_ocr_web_bg.wasm').write_bytes(b'\x00asm\x02\x00\x00\x00\x00')
            status, headers, body = await asyncio.to_thread(
                get, portal.port, wasm, {'If-None-Match': etag})
            self.assertEqual((status, body), (200, b'\x00asm\x02\x00\x00\x00\x00'))
            self.assertNotEqual(headers['ETag'], etag)


class SwPrecacheCoherenceTest(unittest.TestCase):
    def test_precache_names_only_served_paths(self):
        """Every path sw.js precaches must be resolvable against the real
        static tree, or the atomic install fails and offline never engages.
        The two bindgen artifacts are build outputs (scripts/build-ocr-web.sh)
        and are checked only when present so a fresh clone stays green."""
        static = Path(server.__file__).parent / 'static'
        sw = (static / 'ocr-web' / 'sw.js').read_text()
        paths = re.findall(r"'(/[^']+)'", sw.split('PRECACHE = [')[1].split('];')[0])
        self.assertIn('/ocr-full-wgpu', paths)
        self.assertIn('/ocr-web/nv_ocr_web_bg.wasm', paths)
        built = {'/ocr-web/nv_ocr_web.js', '/ocr-web/nv_ocr_web_bg.wasm'}
        for p in paths:
            rel = 'ocr-full-wgpu.html' if p == '/ocr-full-wgpu' else p.lstrip('/')
            if p in built and not (static / rel).exists():
                continue
            self.assertTrue((static / rel).is_file(), f'{p} precached but not servable')


if __name__ == '__main__':
    unittest.main()
