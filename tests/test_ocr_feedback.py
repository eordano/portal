"""The /ocr-read correction lane: {t:'correct'} after a run appends one
human-corrected region to DATA_DIR/ocr-feedback and stores the page bytes
once per sha, so the fine-tuning dataset builder can crop the exact image
the model text came from."""

import hashlib
import json
import os
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import fakes
from fakes import PortalServer, recv_json

import server

PAGE = b'\x89PNG\r\n\x1a\nnot-really-a-png-but-bytes-are-bytes'


def fake_stream_events(body, content_type):
    yield {'type': '_serving_host', 'host': 'ocr.test:443'}
    yield {'type': 'done', 'text': 'hello world', 'elements': [],
           'elapsed_ms': 1}


async def run_page(ws, mode='layout'):
    await ws.send(json.dumps({'t': 'begin', 'media_type': 'image/png'}))
    await ws.send(PAGE)
    await ws.send(json.dumps({'t': 'go', 'mode': mode, 'backend': 'dots'}))
    while True:
        msg = await recv_json(ws)
        if msg['t'] in ('ocr_done', 'ocr_err'):
            return msg


class OcrCorrectionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.data_dir = tempfile.mkdtemp()
        self.env = mock.patch.multiple(
            server, DATA_DIR=self.data_dir, UPSTREAM_HOSTS=['ocr.test'])
        self.env.start()
        self.addCleanup(self.env.stop)
        self.stream = mock.patch.object(
            server, 'ocr_stream_events', fake_stream_events)
        self.stream.start()
        self.addCleanup(self.stream.stop)

    async def test_a_correction_lands_in_the_store_with_page_and_basis(self):
        async with PortalServer() as portal:
            async with portal.connect('ocr', 'r') as ws:
                done = await run_page(ws)
                self.assertEqual(done['t'], 'ocr_done')
                await ws.send(json.dumps({
                    't': 'correct', 'bbox': [1, 2, 3, 4],
                    'category': 'Text',
                    'model_text': 'hallo world',
                    'corrected_text': 'hello world'}))
                ok = await recv_json(ws)
        sha = hashlib.sha256(PAGE).hexdigest()
        self.assertEqual(ok, {'t': 'ocr_correct_ok', 'page_sha': sha})
        page = os.path.join(self.data_dir, 'ocr-feedback', 'pages', sha + '.png')
        with open(page, 'rb') as f:
            self.assertEqual(f.read(), PAGE)
        with open(os.path.join(self.data_dir, 'ocr-feedback',
                               'feedback.jsonl')) as f:
            rows = [json.loads(l) for l in f]
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertEqual(row['page_sha'], sha)
        self.assertEqual(row['bbox'], [1, 2, 3, 4])
        self.assertEqual(row['model_text'], 'hallo world')
        self.assertEqual(row['corrected_text'], 'hello world')
        self.assertEqual(row['basis'],
                         {'mode': 'layout', 'backend': 'dots',
                          'upstream': 'ocr.test:443'})

    async def test_a_correction_before_any_page_is_refused(self):
        async with PortalServer() as portal:
            async with portal.connect('ocr', 'r') as ws:
                await ws.send(json.dumps({
                    't': 'correct', 'corrected_text': 'x'}))
                err = await recv_json(ws)
        self.assertEqual(err['t'], 'ocr_err')
        self.assertIn('no page', err['e'])

    async def test_without_a_data_dir_the_lane_is_off(self):
        with mock.patch.object(server, 'DATA_DIR', ''):
            async with PortalServer() as portal:
                async with portal.connect('ocr', 'r') as ws:
                    await run_page(ws)
                    await ws.send(json.dumps({
                        't': 'correct', 'corrected_text': 'x'}))
                    err = await recv_json(ws)
        self.assertEqual(err['t'], 'ocr_err')
        self.assertIn('PORTAL_DATA_DIR', err['e'])

    async def test_an_empty_correction_is_refused(self):
        async with PortalServer() as portal:
            async with portal.connect('ocr', 'r') as ws:
                await run_page(ws)
                await ws.send(json.dumps({
                    't': 'correct', 'corrected_text': '   '}))
                err = await recv_json(ws)
        self.assertEqual(err['t'], 'ocr_err')

    async def test_a_malformed_bbox_is_refused(self):
        async with PortalServer() as portal:
            async with portal.connect('ocr', 'r') as ws:
                await run_page(ws)
                await ws.send(json.dumps({
                    't': 'correct', 'bbox': [1, 2], 'corrected_text': 'x'}))
                err = await recv_json(ws)
        self.assertEqual(err['t'], 'ocr_err')
        self.assertIn('bbox', err['e'])

    async def test_the_converter_prefers_corrections_and_keeps_the_newest(self):
        async with PortalServer() as portal:
            async with portal.connect('ocr', 'r') as ws:
                await run_page(ws)
                for text in ('first fix', 'second fix'):
                    await ws.send(json.dumps({
                        't': 'correct', 'bbox': [1, 2, 3, 4],
                        'model_text': 'model', 'corrected_text': text}))
                    await recv_json(ws)
                await ws.send(json.dumps({
                    't': 'correct', 'bbox': [5, 6, 7, 8],
                    'model_text': 'same', 'corrected_text': 'same'}))
                await recv_json(ws)
        fb_dir = os.path.join(self.data_dir, 'ocr-feedback')
        out = os.path.join(self.data_dir, 'out.jsonl')
        conv = os.path.join(os.path.dirname(server.__file__), '..',
                            'speaches-plus', 'scripts',
                            'ocr_feedback_to_dump.py')
        if not os.path.exists(conv):
            self.skipTest('speaches-plus converter is outside the standalone Portal tree')
        subprocess.run([sys.executable, conv, fb_dir, '--out', out,
                        '--only-corrected'], check=True)
        with open(out) as f:
            rows = [json.loads(l) for l in f]
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]['text'], 'second fix')
        self.assertEqual(rows[0]['bbox'], [1, 2, 3, 4])
        self.assertTrue(os.path.exists(rows[0]['image']))


if __name__ == '__main__':
    unittest.main()


class OcrDocumentStoreTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.data_dir = tempfile.mkdtemp()
        self.env = mock.patch.multiple(
            server, DATA_DIR=self.data_dir, UPSTREAM_HOSTS=["ocr.test"])
        self.env.start()
        self.addCleanup(self.env.stop)
        self.stream = mock.patch.object(
            server, "ocr_stream_events", fake_stream_events_with_elements)
        self.stream.start()
        self.addCleanup(self.stream.stop)

    async def test_done_carries_the_page_sha_and_correct_stores_region_source_and_elements(self):
        async with PortalServer() as portal:
            async with portal.connect("ocr", "r") as ws:
                done = await run_page(ws)
                self.assertEqual(done["page_sha"], hashlib.sha256(PAGE).hexdigest())
                await ws.send(json.dumps({
                    "t": "correct", "region": 2, "bbox": [1, 2, 3, 4],
                    "model_text": "helo", "corrected_text": "hello",
                    "source": "voice"}))
                ok = await recv_json(ws)
        sha = ok["page_sha"]
        with open(os.path.join(self.data_dir, "ocr-feedback", "feedback.jsonl")) as f:
            row = json.loads(f.read().strip())
        self.assertEqual(row["region"], 2)
        self.assertEqual(row["source"], "voice")
        el_path = os.path.join(
            self.data_dir, "ocr-feedback", "pages", sha + ".elements.json")
        with open(el_path) as f:
            side = json.load(f)
        self.assertEqual(len(side["elements"]), 2)
        self.assertEqual(side["basis"]["upstream"], "ocr.test:443")

    async def test_attach_binds_a_stored_page_so_a_fresh_session_can_correct(self):
        async with PortalServer() as portal:
            async with portal.connect("ocr", "r") as ws:
                await run_page(ws)
                await ws.send(json.dumps({
                    "t": "correct", "region": 1, "bbox": [1, 2, 3, 4],
                    "model_text": "a", "corrected_text": "b"}))
                ok = await recv_json(ws)
            sha = ok["page_sha"]
            async with portal.connect("ocr", "r") as ws2:
                await ws2.send(json.dumps({"t": "attach", "sha": sha}))
                att = await recv_json(ws2)
                self.assertEqual(att, {"t": "ocr_attach_ok", "page_sha": sha})
                await ws2.send(json.dumps({
                    "t": "correct", "region": 1, "bbox": [1, 2, 3, 4],
                    "model_text": "a", "corrected_text": "c"}))
                ok2 = await recv_json(ws2)
                self.assertEqual(ok2["t"], "ocr_correct_ok")
        with open(os.path.join(self.data_dir, "ocr-feedback", "feedback.jsonl")) as f:
            rows = [json.loads(l) for l in f]
        self.assertEqual([r["corrected_text"] for r in rows], ["b", "c"])

    async def test_the_http_store_serves_index_page_and_doc(self):
        import urllib.request
        async with PortalServer() as portal:
            async with portal.connect("ocr", "r") as ws:
                await run_page(ws)
                await ws.send(json.dumps({
                    "t": "correct", "region": 1, "bbox": [1, 2, 3, 4],
                    "model_text": "a", "corrected_text": "b"}))
                ok = await recv_json(ws)
            sha = ok["page_sha"]
            base = "http://127.0.0.1:%d" % portal.port
            loop = __import__("asyncio").get_running_loop()
            def get(path):
                with urllib.request.urlopen(base + path) as r:
                    return r.headers.get_content_type(), r.read()
            ct, body = await loop.run_in_executor(None, get, "/ocr-feedback/index")
            idx = json.loads(body)
            self.assertEqual(len(idx["docs"]), 1)
            self.assertEqual(idx["docs"][0]["sha"], sha)
            self.assertEqual(idx["docs"][0]["corrected"], 1)
            self.assertEqual(idx["docs"][0]["regions"], 2)
            ct, body = await loop.run_in_executor(
                None, get, "/ocr-feedback/page/" + sha)
            self.assertEqual(ct, "image/png")
            self.assertEqual(body, PAGE)
            ct, body = await loop.run_in_executor(
                None, get, "/ocr-feedback/doc/" + sha)
            doc = json.loads(body)
            self.assertEqual(len(doc["elements"]), 2)
            self.assertEqual(len(doc["corrections"]), 1)
            self.assertEqual(doc["corrections"][0]["corrected_text"], "b")


def fake_stream_events_with_elements(body, content_type):
    yield {"type": "_serving_host", "host": "ocr.test:443"}
    yield {"type": "region", "order": 1, "bbox": [1, 2, 3, 4],
           "category": "Text", "text": "hello"}
    yield {"type": "region", "order": 2, "bbox": [5, 6, 7, 8],
           "category": "Text", "text": "world"}
    yield {"type": "done", "text": "hello world", "elements": 2,
           "elapsed_ms": 1}
