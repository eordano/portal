"""The /ocr-read training loop: corrections -> converter -> vision dump ->
engine fine-tuning job -> named adapter, driven over the ocr ws lane with
progress streamed as ocr_train frames and adapters hot-loaded on the engine.
The converter and dump tool are stub scripts; the engine is a fake
upstream()."""
import asyncio
import json
import os
import sys
import tempfile
import unittest
from unittest import mock

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import server
import fakes
from fakes import PortalServer, recv_json

SHA_A = 'a' * 64
SHA_B = 'b' * 64


async def http_get_json(port, path):
    import urllib.request

    def get():
        with urllib.request.urlopen(f'http://127.0.0.1:{port}{path}') as r:
            return json.loads(r.read())
    return await asyncio.to_thread(get)

CONVERT_STUB = '''\
import argparse, json, os
ap = argparse.ArgumentParser()
ap.add_argument('feedback_dir')
ap.add_argument('--out', required=True)
ap.add_argument('--only-corrected', action='store_true')
a = ap.parse_args()
rows = []
with open(os.path.join(a.feedback_dir, 'feedback.jsonl')) as f:
    for line in f:
        r = json.loads(line)
        rows.append({'image': os.path.join(a.feedback_dir, 'pages',
                                           r['page_sha'] + '.png'),
                     'text': r['corrected_text'], 'bbox': r['bbox']})
with open(a.out, 'w') as f:
    for r in rows:
        f.write(json.dumps(r) + '\\n')
'''

DUMP_STUB = '''\
import argparse, json, os
ap = argparse.ArgumentParser()
ap.add_argument('--dots-dir')
ap.add_argument('--data', required=True)
ap.add_argument('--out', required=True)
a = ap.parse_args()
os.makedirs(a.out, exist_ok=True)
with open(a.data) as f, open(os.path.join(a.out, 'index.jsonl'), 'w') as out:
    for line in f:
        out.write(line)
'''


class FakeEngine:
    def __init__(self, poll_statuses=('running', 'succeeded')):
        self.calls = []
        self.polls = list(poll_statuses)
        self.metrics = {'trainer': 'dots_qlora_windowed',
                        'eval_ce_base': 1.5, 'eval_ce_adapter': 0.8,
                        'loss_first': 0.21, 'loss_last': 0.0017,
                        'serving_route': 'ocr'}

    def __call__(self, method, path, body=None, headers=None, retries=1):
        self.calls.append((method, path, body))
        if path == '/v1/models':
            return 200, json.dumps({'data': [{'id': 'dots-ocr'}]}).encode(), {}
        if method == 'POST' and path == '/v1/fine_tuning/jobs':
            req = json.loads(body)
            return 200, json.dumps({'id': 'ftjob-test', 'status': 'queued',
                                    'model': req['model']}).encode(), {}
        if method == 'GET' and path == '/v1/fine_tuning/jobs/ftjob-test':
            status = self.polls.pop(0) if len(self.polls) > 1 else self.polls[0]
            job = {'id': 'ftjob-test', 'status': status}
            if status == 'succeeded':
                job['metrics'] = self.metrics
                job['result_files'] = ['/tmp/x']
            if status == 'failed':
                job['error'] = {'code': 'training_failed',
                                'message': 'grad exploded'}
            return 200, json.dumps(job).encode(), {}
        if path in ('/v1/ocr/load_lora_adapter', '/v1/ocr/unload_lora_adapter'):
            return 200, json.dumps({'loaded': path.endswith('load_lora_adapter')}).encode(), {}
        return 404, b'unknown', {}


class OcrTrainTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        fakes.reset_rooms()
        self.data_dir = tempfile.mkdtemp()
        self.tools = tempfile.mkdtemp()
        convert_py = os.path.join(self.tools, 'convert.py')
        dump_py = os.path.join(self.tools, 'dump.py')
        with open(convert_py, 'w') as f:
            f.write(CONVERT_STUB)
        with open(dump_py, 'w') as f:
            f.write(DUMP_STUB)
        self.engine = FakeEngine()
        server.OCR_TRAIN.update(run=None, task=None, loaded=None)
        server._OCR_MODELS_CACHE.update(at=0.0, ids=None)
        self.env = mock.patch.multiple(
            server, DATA_DIR=self.data_dir, UPSTREAM_HOSTS=['engine.test'],
            OCR_TRAIN_CONVERT=f'{sys.executable} {convert_py}',
            OCR_TRAIN_DUMP=f'{sys.executable} {dump_py} --dots-dir /fake',
            OCR_TRAIN_BASE='/models/dots.ocr-4bit',
            OCR_TRAIN_POLL_SECONDS=0.01,
            upstream=self.engine)
        self.env.start()
        self.addCleanup(self.env.stop)

    def seed_feedback(self, counts):
        fb = os.path.join(self.data_dir, 'ocr-feedback')
        pages = os.path.join(fb, 'pages')
        os.makedirs(pages, exist_ok=True)
        with open(os.path.join(fb, 'feedback.jsonl'), 'w') as f:
            for sha, n in counts.items():
                with open(os.path.join(pages, sha + '.png'), 'wb') as p:
                    p.write(b'png')
                for i in range(n):
                    f.write(json.dumps({
                        'page_sha': sha, 'region': i + 1,
                        'bbox': [1, 2, 3, 4],
                        'corrected_text': f'row {sha[:2]} {i}'}) + '\n')

    async def run_train(self, ws, pages=None):
        msg = {'t': 'train'}
        if pages is not None:
            msg['pages'] = pages
        await ws.send(json.dumps(msg))
        frames = []
        while True:
            fr = await recv_json(ws, timeout=10)
            frames.append(fr)
            run = fr.get('run')
            if fr.get('t') == 'ocr_train' and run and run.get('stage') in ('done', 'error'):
                return frames

    async def test_unconfigured_training_is_refused_with_the_missing_names(self):
        with mock.patch.multiple(server, OCR_TRAIN_CONVERT='', OCR_TRAIN_BASE=''):
            async with PortalServer() as srv:
                body = await http_get_json(srv.port, '/ocr-train/status')
                self.assertFalse(body['available'])
                self.assertIn('PORTAL_OCR_TRAIN_CONVERT', body['missing'])
                self.assertIn('PORTAL_OCR_TRAIN_BASE', body['missing'])
                async with srv.connect('ocr', 'default') as ws:
                    await ws.send(json.dumps({'t': 'train'}))
                    err = await recv_json(ws)
                    self.assertEqual(err['t'], 'ocr_err')
                    self.assertIn('PORTAL_OCR_TRAIN_CONVERT', err['e'])

    async def test_a_full_run_streams_stages_and_lands_a_named_adapter(self):
        self.seed_feedback({SHA_A: 4, SHA_B: 2})
        async with PortalServer() as srv:
            async with srv.connect('ocr', 'default') as ws:
                frames = await self.run_train(ws)
        names = [f['t'] for f in frames]
        self.assertIn('ocr_train_ok', names)
        stages = [f['run']['stage'] for f in frames
                  if f.get('t') == 'ocr_train' and f.get('run')]
        for stage in ('convert', 'dump', 'train', 'done'):
            self.assertIn(stage, stages, stages)
        run = frames[-1]['run']
        self.assertRegex(
            run['name'], r'^\d{4}-\d{2}-\d{2}-\d{2}-\d{2}-with-2-pages$')
        self.assertEqual(run['rows_train'], 5)
        self.assertEqual(run['rows_eval'], 1)
        self.assertEqual(run['metrics']['eval_ce_adapter'], 0.8)

        create = next(json.loads(b) for m, p, b in self.engine.calls
                      if m == 'POST' and p == '/v1/fine_tuning/jobs')
        self.assertEqual(create['model'], '/models/dots.ocr-4bit')
        self.assertTrue(create['training_file'].endswith('dump-train'))
        self.assertTrue(create['validation_file'].endswith('dump-eval'))
        adapter_dir = os.path.join(self.data_dir, 'ocr-train', 'adapters',
                                   run['name'])
        self.assertEqual(create['output_dir'], adapter_dir)
        with open(os.path.join(adapter_dir, 'run.json')) as f:
            rec = json.load(f)
        self.assertEqual(rec['pages'], 2)
        self.assertEqual(sorted(rec['page_shas']), [SHA_A, SHA_B])

    async def test_page_selection_filters_rows_and_names_the_adapter(self):
        self.seed_feedback({SHA_A: 4, SHA_B: 2})
        async with PortalServer() as srv:
            async with srv.connect('ocr', 'default') as ws:
                frames = await self.run_train(ws, pages=[SHA_B])
        run = frames[-1]['run']
        self.assertRegex(run['name'], r'-with-1-pages$')
        self.assertEqual(run['rows_train'], 2)
        self.assertEqual(run['rows_eval'], 0)
        train_jsonl = os.path.join(self.data_dir, 'ocr-train', 'runs',
                                   run['name'], 'train.jsonl')
        with open(train_jsonl) as f:
            rows = [json.loads(l) for l in f]
        self.assertEqual(len(rows), 2)
        for r in rows:
            self.assertIn(SHA_B, r['image'])
        create = next(json.loads(b) for m, p, b in self.engine.calls
                      if m == 'POST' and p == '/v1/fine_tuning/jobs')
        self.assertNotIn('validation_file', create)

    async def test_a_failed_job_surfaces_the_engine_error(self):
        self.engine.polls = ['failed']
        self.seed_feedback({SHA_A: 2})
        async with PortalServer() as srv:
            async with srv.connect('ocr', 'default') as ws:
                frames = await self.run_train(ws)
        run = frames[-1]['run']
        self.assertEqual(run['stage'], 'error')
        self.assertIn('grad exploded', run['error'])

    async def test_adapter_load_and_unload_round_trip_through_the_engine(self):
        name = '2026-08-31-08-38-with-23-pages'
        adir = os.path.join(self.data_dir, 'ocr-train', 'adapters', name)
        os.makedirs(adir)
        with open(os.path.join(adir, 'adapter_model.safetensors'), 'wb') as f:
            f.write(b'st')
        with open(os.path.join(adir, 'run.json'), 'w') as f:
            json.dump({'pages': 23, 'rows_train': 100, 'rows_eval': 11,
                       'metrics': {'eval_ce_base': 1.0,
                                   'eval_ce_adapter': 0.5}}, f)
        async with PortalServer() as srv:
            async with srv.connect('ocr', 'default') as ws:
                await ws.send(json.dumps({'t': 'adapter', 'op': 'load',
                                          'name': name}))
                ok = await recv_json(ws)
                self.assertEqual(ok, {'t': 'ocr_adapter', 'loaded': name})
                load = next(json.loads(b) for m, p, b in self.engine.calls
                            if p == '/v1/ocr/load_lora_adapter')
                self.assertEqual(load['lora_path'], adir)
                body = await http_get_json(srv.port, '/ocr-train/status')
                self.assertEqual(body['loaded'], name)
                entry = body['adapters'][0]
                self.assertEqual(entry['name'], name)
                self.assertTrue(entry['loaded'])
                self.assertEqual(entry['eval_ce_adapter'], 0.5)
                self.assertEqual(body['models'], ['dots-ocr'])
                await ws.send(json.dumps({'t': 'adapter', 'op': 'unload'}))
                ok = await recv_json(ws)
                self.assertEqual(ok, {'t': 'ocr_adapter', 'loaded': None})

    async def test_loading_an_unknown_adapter_is_refused(self):
        async with PortalServer() as srv:
            async with srv.connect('ocr', 'default') as ws:
                await ws.send(json.dumps({'t': 'adapter', 'op': 'load',
                                          'name': 'nope'}))
                err = await recv_json(ws)
                self.assertEqual(err['t'], 'ocr_err')
                self.assertIn('no such adapter', err['e'])

    async def test_a_second_train_while_one_is_active_is_refused(self):
        self.seed_feedback({SHA_A: 2})
        gate = asyncio.Event()

        async def parked():
            await gate.wait()

        server.OCR_TRAIN['task'] = asyncio.ensure_future(parked())
        try:
            async with PortalServer() as srv:
                async with srv.connect('ocr', 'default') as ws:
                    await ws.send(json.dumps({'t': 'train'}))
                    err = await recv_json(ws)
                    self.assertEqual(err['t'], 'ocr_err')
                    self.assertIn('already active', err['e'])
        finally:
            gate.set()


if __name__ == '__main__':
    unittest.main()
