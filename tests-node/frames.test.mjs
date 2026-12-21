import { test } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const here = dirname(fileURLToPath(import.meta.url));
const outbound = JSON.parse(
  readFileSync(join(here, '..', 'wire', 'frames.json'), 'utf8'),
).outbound;

const WEB_CLIENTS = [
  'index.html', 'dictate.html', 'voice-agent.html', 'talk.html',
  'ocr-read.html', 'connect.mjs',
];
const readsBy = new Map(
  WEB_CLIENTS.map((f) => {
    const src = readFileSync(join(here, '..', 'static', f), 'utf8');
    return [
      f,
      new Set(
        [...src.matchAll(/\b(?:m|msg)\.t [!=]== '([a-z_]+)'/g)]
          .map((m) => m[1]),
      ),
    ];
  }),
);
const reads = new Set([...readsBy.values()].flatMap((s) => [...s]));
const readers = (t) =>
  WEB_CLIENTS.filter((f) => readsBy.get(f).has(t)).join(', ');

test('the m.t branch extraction still finds the dispatch chains', () => {
  assert.ok(
    reads.size >= 30,
    `only ${reads.size} distinct m.t/msg.t branches found -- if a web ` +
      'client changed dispatch style, update this extractor',
  );
  for (const [f, set] of readsBy) {
    assert.ok(
      set.size >= 1,
      `no frame branches found in ${f} -- if it stopped reading frames, ` +
        'drop it from WEB_CLIENTS',
    );
  }
});

test('every frame a web client reads is declared outbound', () => {
  for (const t of reads) {
    assert.ok(
      Object.hasOwn(outbound, t),
      `${readers(t)} reads t='${t}' but wire/frames.json does not ` +
        'declare it',
    );
  }
});

test('the web annotation matches what the web clients actually read', () => {
  for (const [t, spec] of Object.entries(outbound)) {
    if (reads.has(t)) {
      assert.equal(
        spec.web,
        'read',
        `${readers(t)} reads '${t}' but it is declared web:${spec.web}`,
      );
    } else {
      assert.equal(
        spec.web,
        'ignored',
        `'${t}' is declared web:${spec.web} but no web client reads it ` +
          '-- read it or mark it web:ignored',
      );
    }
  }
});
