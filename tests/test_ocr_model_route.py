"""The /ocr-model delivery lane: a read-only mirror of the W4 snapshot dir
(PORTAL_OCR_MODEL_DIR) as a sha256 manifest plus per-file byte streams, for
the in-browser wgpu engine to land in OPFS."""

import asyncio
import hashlib
import json
import os
import tempfile
import unittest
import urllib.request
from unittest import mock

import fakes
from fakes import PortalServer

import server

from test_toolstream import http_get

WEIGHTS = b'\x00\x01\x02fake-safetensors-bytes' * 977
CONFIG = b'{"model_type": "dots_ocr"}'


async def http_get_headers(port, path):
    def get():
        with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}') as r:
            return r.status, dict(r.headers), r.read()
    return await asyncio.to_thread(get)


class OcrModelRouteTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.model_dir = tempfile.mkdtemp()
        with open(os.path.join(self.model_dir, 'model.safetensors'), 'wb') as f:
            f.write(WEIGHTS)
        with open(os.path.join(self.model_dir, 'config.json'), 'wb') as f:
            f.write(CONFIG)
        os.mkdir(os.path.join(self.model_dir, 'not-a-file'))
        self.env = mock.patch.multiple(server, OCR_MODEL_DIR=self.model_dir)
        self.env.start()
        self.addCleanup(self.env.stop)

    async def test_manifest_names_sizes_and_shas(self):
        async with PortalServer() as portal:
            status, headers, body = await http_get_headers(
                portal.port, '/ocr-model/index')
        self.assertEqual(status, 200)
        idx = json.loads(body)
        self.assertTrue(idx['available'])
        self.assertEqual(
            [f['name'] for f in idx['files']],
            ['config.json', 'model.safetensors'])
        by_name = {f['name']: f for f in idx['files']}
        self.assertEqual(by_name['config.json']['size'], len(CONFIG))
        self.assertEqual(by_name['model.safetensors']['size'], len(WEIGHTS))
        self.assertEqual(by_name['config.json']['sha256'],
                         hashlib.sha256(CONFIG).hexdigest())
        self.assertEqual(by_name['model.safetensors']['sha256'],
                         hashlib.sha256(WEIGHTS).hexdigest())

    async def test_file_round_trip_with_length_and_long_cache(self):
        async with PortalServer() as portal:
            status, headers, body = await http_get_headers(
                portal.port, '/ocr-model/file/model.safetensors')
        self.assertEqual(status, 200)
        self.assertEqual(body, WEIGHTS)
        self.assertEqual(headers['Content-Length'], str(len(WEIGHTS)))
        self.assertEqual(headers['Content-Type'], 'application/octet-stream')
        self.assertIn('max-age=604800', headers['Cache-Control'])

    async def test_traversal_and_unknown_names_are_refused(self):
        secret = os.path.join(os.path.dirname(self.model_dir), 'secret.txt')
        with open(secret, 'w') as f:
            f.write('leak')
        self.addCleanup(os.remove, secret)
        async with PortalServer() as portal:
            for path in ('/ocr-model/file/../secret.txt',
                         '/ocr-model/file/..%2fsecret.txt',
                         '/ocr-model/file/%2e%2e/secret.txt',
                         '/ocr-model/file/not-a-file',
                         '/ocr-model/file/nope.safetensors',
                         '/ocr-model/nonsense'):
                status, body = await http_get(portal.port, path)
                self.assertEqual(status, 404, path)
                self.assertNotIn(b'leak', body, path)

    async def test_unset_env_degrades_naming_the_var(self):
        with mock.patch.multiple(server, OCR_MODEL_DIR=''):
            async with PortalServer() as portal:
                status, body = await http_get(portal.port, '/ocr-model/index')
                self.assertEqual(status, 200)
                idx = json.loads(body)
                self.assertEqual(idx, {'available': False,
                                       'missing': ['PORTAL_OCR_MODEL_DIR']})
                status, body = await http_get(
                    portal.port, '/ocr-model/file/model.safetensors')
                self.assertEqual(status, 404)

    async def test_family_param_selects_its_own_dir_and_leaves_the_bare_route_alone(self):
        fam_dir = tempfile.mkdtemp()
        fam_bytes = b'q38-trunk-shard-bytes' * 1201
        with open(os.path.join(fam_dir, 'q38full-00001-of-00001.safetensors'),
                  'wb') as f:
            f.write(fam_bytes)
        with mock.patch.multiple(
                server, OCR_MODEL_FAMILY_DIRS={'q38': fam_dir}):
            async with PortalServer() as portal:
                status, body = await http_get(
                    portal.port, '/ocr-model/index?family=q38')
                self.assertEqual(status, 200)
                idx = json.loads(body)
                self.assertTrue(idx['available'])
                self.assertEqual(
                    [f['name'] for f in idx['files']],
                    ['q38full-00001-of-00001.safetensors'])
                self.assertEqual(idx['files'][0]['sha256'],
                                 hashlib.sha256(fam_bytes).hexdigest())
                status, _, body = await http_get_headers(
                    portal.port,
                    '/ocr-model/file/q38full-00001-of-00001.safetensors'
                    '?family=q38')
                self.assertEqual(status, 200)
                self.assertEqual(body, fam_bytes)
                status, body = await http_get(portal.port, '/ocr-model/index')
                self.assertEqual(status, 200)
                bare = json.loads(body)
                self.assertEqual(
                    [f['name'] for f in bare['files']],
                    ['config.json', 'model.safetensors'],
                    'the bare dots route must not see family files')
                status, body = await http_get(
                    portal.port, '/ocr-model/index?family=nope')
                self.assertEqual(status, 200)
                self.assertEqual(
                    json.loads(body),
                    {'available': False,
                     'missing': ['PORTAL_MODEL_FAMILY_DIRS[nope]']})
                status, body = await http_get(
                    portal.port,
                    '/ocr-model/file/model.safetensors?family=nope')
                self.assertEqual(status, 404)


if __name__ == '__main__':
    unittest.main()
