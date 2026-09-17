// The pure logic inside static/ocr-web/glue.js: which OPFS names are staged
// into wasm memory, how region frames assemble into the done payload, and the
// adapter-name gate that keeps OPFS directory names traversal-free. The wasm
// module itself is imported lazily by the glue, so this loads without the
// build artifacts present.
import test from 'node:test';
import assert from 'node:assert/strict';
import { STUB, modelFileWanted, assembleDone, adapterNameOk } from '../static/ocr-web/glue.js';

test('the stub era is over', () => {
  assert.equal(STUB, false);
});

test('modelFileWanted stages exactly what the engine splits by name', () => {
  assert.ok(modelFileWanted('config.json'));
  assert.ok(modelFileWanted('tokenizer.json'));
  assert.ok(modelFileWanted('model.safetensors'));
  assert.ok(modelFileWanted('model-00001-of-00002.safetensors'));
  assert.ok(!modelFileWanted('tokenizer_config.json'));
  assert.ok(!modelFileWanted('model.safetensors.index.json'));
  assert.ok(!modelFileWanted('README.md'));
  assert.ok(!modelFileWanted('vocab.json'));
});

test('assembleDone joins region texts in order and keeps the report', () => {
  const regions = [
    { type: 'region', order: 0, bbox: [0, 0, 1, 1], category: 'Title', text: 'A title' },
    { type: 'region', order: 1, bbox: null, category: 'Picture', text: '' },
    { type: 'region', order: 2, bbox: [0, 2, 1, 3], category: 'Text', text: 'Body text' },
  ];
  const report = { regions: 3, prompt_tokens: 10, generated_tokens: 42, looped: false, hit_eos: true };
  const done = assembleDone(regions, report, 1234.56);
  assert.equal(done.type, 'done');
  assert.equal(done.text, 'A title\nBody text');
  assert.equal(done.elements.length, 3);
  assert.equal(done.report.generated_tokens, 42);
  assert.equal(done.elapsed_ms, 1235);
});

test('adapterNameOk admits plain names and refuses path games', () => {
  assert.ok(adapterNameOk('trained-2026-09-03'));
  assert.ok(adapterNameOk('labnotes_r16.v2'));
  assert.ok(!adapterNameOk(''));
  assert.ok(!adapterNameOk('.'));
  assert.ok(!adapterNameOk('..'));
  assert.ok(!adapterNameOk('a/b'));
  assert.ok(!adapterNameOk('..\\up'));
  assert.ok(!adapterNameOk('x'.repeat(65)));
  assert.ok(!adapterNameOk(null));
});
