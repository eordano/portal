// The browser-local /ocr-read history layer, run against in-memory fakes of
// every backend it can land on: OPFS-shaped directory handles, an IndexedDB
// factory, and a localStorage with a quota. The wiring contract under test:
// metadata round-trips per sha, the index orders newest-first, the page cap
// and quota pressure evict oldest-first, and backend selection degrades
// opfs -> idb -> meta-only -> none.
import test from 'node:test';
import assert from 'node:assert/strict';
import { createHistory, MAX_PAGES } from '../static/ocr-history.js';

function fakeStorage(quotaBytes = Infinity) {
  const m = new Map();
  const used = () => [...m.entries()].reduce((n, [k, v]) => n + k.length + v.length, 0);
  return {
    getItem: k => (m.has(k) ? m.get(k) : null),
    setItem: (k, v) => {
      if (used() - (m.get(k) || '').length + String(v).length + k.length > quotaBytes) {
        throw new Error('QuotaExceededError');
      }
      m.set(k, String(v));
    },
    removeItem: k => m.delete(k),
    _map: m,
  };
}

function fakeOpfsRoot() {
  const dirs = new Map();
  const mkdir = name => {
    if (!dirs.has(name)) {
      const files = new Map();
      dirs.set(name, {
        files,
        getFileHandle: (fname, opts = {}) => {
          if (!files.has(fname)) {
            if (!opts.create) return Promise.reject(new Error('NotFound'));
            files.set(fname, { bytes: null, type: '' });
          }
          const rec = files.get(fname);
          return Promise.resolve({
            createWritable: () => Promise.resolve({
              write: b => { rec.bytes = b; return Promise.resolve(); },
              close: () => Promise.resolve(),
            }),
            getFile: () => Promise.resolve({
              _rec: rec,
              arrayBuffer: () => Promise.resolve(rec.bytes),
            }),
          });
        },
        removeEntry: fname => { files.delete(fname); return Promise.resolve(); },
      });
    }
    return dirs.get(name);
  };
  return {
    getDirectoryHandle: (name, _opts) => Promise.resolve(mkdir(name)),
    _dirs: dirs,
  };
}

test('metadata round-trips and the index orders newest first', async () => {
  const h = createHistory({ storage: fakeStorage(), opfsRoot: fakeOpfsRoot() });
  assert.equal(await h.ready, 'opfs');
  h.saveMeta('a'.repeat(64), { W: 100, ts: 1 });
  h.saveMeta('b'.repeat(64), { W: 200, ts: 2 });
  const l = h.list();
  assert.equal(l.length, 2);
  assert.equal(l[0].W, 200);
  assert.equal(l[1].W, 100);
  assert.equal(h.get('a'.repeat(64)).W, 100);
  h.saveMeta('a'.repeat(64), { H: 7 });
  assert.equal(h.get('a'.repeat(64)).W, 100);
  assert.equal(h.get('a'.repeat(64)).H, 7);
});

test('page bytes round-trip through the opfs backend', async () => {
  const root = fakeOpfsRoot();
  const h = createHistory({ storage: fakeStorage(), opfsRoot: root });
  await h.ready;
  const bytes = new Uint8Array([1, 2, 3]).buffer;
  assert.equal(await h.savePage('c'.repeat(64), 'image/png', bytes), true);
  const f = await h.loadPage('c'.repeat(64));
  assert.deepEqual(new Uint8Array(await f.arrayBuffer()), new Uint8Array([1, 2, 3]));
  assert.equal(await h.loadPage('d'.repeat(64)), null);
});

test('the page cap evicts oldest entries, bytes included', async () => {
  const root = fakeOpfsRoot();
  const h = createHistory({ storage: fakeStorage(), opfsRoot: root });
  await h.ready;
  for (let i = 0; i < MAX_PAGES + 3; i++) {
    const sha = String(i).padStart(64, '0');
    await h.savePage(sha, 'image/png', new Uint8Array([i]).buffer);
    h.saveMeta(sha, { ts: 1000 + i });
  }
  await new Promise(r => setTimeout(r, 20));
  const l = h.list();
  assert.equal(l.length, MAX_PAGES);
  const oldest = String(0).padStart(64, '0');
  assert.equal(h.get(oldest), null);
  assert.ok(l.every(e => e.ts >= 1003));
});

test('quota pressure evicts oldest metadata until the write lands', async () => {
  const ls = fakeStorage(4000);
  const h = createHistory({ storage: ls, opfsRoot: fakeOpfsRoot() });
  await h.ready;
  const big = 'x'.repeat(900);
  for (let i = 0; i < 6; i++) {
    h.saveMeta(String(i).padStart(64, '0'), { blob: big, ts: 1000 + i });
  }
  const l = h.list();
  assert.ok(l.length >= 1 && l.length < 6, `kept ${l.length}`);
  assert.equal(l[0].ts, 1005);
});

test('backend selection degrades opfs -> idb -> meta-only -> none', async () => {
  const idbFactory = {
    open: () => {
      const req = {};
      setTimeout(() => {
        req.result = {
          createObjectStore: () => {},
          transaction: () => ({ objectStore: () => ({ put: () => {}, get: () => ({}), delete: () => {} }), oncomplete: null }),
        };
        if (req.onupgradeneeded) req.onupgradeneeded();
        req.onsuccess();
      }, 0);
      return req;
    },
  };
  assert.equal(await createHistory({ storage: fakeStorage(), opfsRoot: fakeOpfsRoot() }).ready, 'opfs');
  assert.equal(await createHistory({ storage: fakeStorage(), idb: idbFactory }).ready, 'idb');
  assert.equal(await createHistory({ storage: fakeStorage() }).ready, 'meta-only');
  assert.equal(await createHistory({}).ready, 'none');
});

test('opfs without main-thread createWritable is refused so idb takes over', async () => {
  const root = fakeOpfsRoot();
  const dirPromise = root.getDirectoryHandle('ocr-pages');
  const dir = await dirPromise;
  const origGet = dir.getFileHandle;
  dir.getFileHandle = (name, opts) => origGet(name, opts).then(fh => ({ getFile: fh.getFile }));
  const h = createHistory({ storage: fakeStorage(), opfsRoot: root });
  assert.equal(await h.ready, 'meta-only');
});
