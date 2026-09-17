// Browser-local history for /ocr-read: page bytes land in OPFS when the
// browser offers it, IndexedDB otherwise; per-page metadata (regions, texts,
// drafts) lands in localStorage under one key per page plus an index key, so
// an uploaded page survives reload even before its first correction reaches
// the server store. Every backend is injectable so the module runs under
// node tests with in-memory fakes.

const INDEX_KEY = 'ocr-hist-index-v1';
const META_PREFIX = 'ocr-hist-v1:';
const PAGES_DIR = 'ocr-pages';
const IDB_NAME = 'ocr-history';
const IDB_STORE = 'pages';
export const MAX_PAGES = 24;

export function createHistory(opts = {}) {
  const ls = opts.storage
    || (typeof localStorage !== 'undefined' ? localStorage : null);
  let backendName = 'none';
  let opfsDir = null;
  let idb = null;

  async function openOpfs() {
    const root = opts.opfsRoot
      || (typeof navigator !== 'undefined' && navigator.storage
          && navigator.storage.getDirectory
        ? await navigator.storage.getDirectory() : null);
    if (!root) return null;
    const dir = await root.getDirectoryHandle(PAGES_DIR, { create: true });
    // Safari exposes OPFS without createWritable on the main thread; probe
    // once with a scratch file so the fallback decision is made up front.
    const probe = await dir.getFileHandle('.probe', { create: true });
    if (typeof probe.createWritable !== 'function') return null;
    const w = await probe.createWritable();
    await w.close();
    return dir;
  }

  function openIdb() {
    const factory = opts.idb
      || (typeof indexedDB !== 'undefined' ? indexedDB : null);
    if (!factory) return Promise.resolve(null);
    return new Promise(resolve => {
      const req = factory.open(IDB_NAME, 1);
      req.onupgradeneeded = () => req.result.createObjectStore(IDB_STORE);
      req.onsuccess = () => resolve(req.result);
      req.onerror = () => resolve(null);
      req.onblocked = () => resolve(null);
    });
  }

  const ready = (async () => {
    try { opfsDir = await openOpfs(); } catch (_) { opfsDir = null; }
    if (opfsDir) { backendName = 'opfs'; return backendName; }
    try { idb = await openIdb(); } catch (_) { idb = null; }
    if (idb) { backendName = 'idb'; return backendName; }
    backendName = ls ? 'meta-only' : 'none';
    return backendName;
  })();

  function readIndex() {
    if (!ls) return [];
    try {
      const idx = JSON.parse(ls.getItem(INDEX_KEY) || '[]');
      return Array.isArray(idx) ? idx : [];
    } catch (_) { return []; }
  }

  function writeIndex(idx) {
    if (!ls) return;
    try { ls.setItem(INDEX_KEY, JSON.stringify(idx)); } catch (_) {}
  }

  function get(sha) {
    if (!ls) return null;
    try {
      const raw = ls.getItem(META_PREFIX + sha);
      return raw ? JSON.parse(raw) : null;
    } catch (_) { return null; }
  }

  function list() {
    return readIndex()
      .slice()
      .sort((a, b) => b.ts - a.ts)
      .map(e => get(e.sha))
      .filter(Boolean);
  }

  async function removeBytes(sha) {
    try {
      if (opfsDir) await opfsDir.removeEntry(sha);
    } catch (_) {}
    if (idb) {
      try {
        await new Promise((resolve, reject) => {
          const tx = idb.transaction(IDB_STORE, 'readwrite');
          tx.objectStore(IDB_STORE).delete(sha);
          tx.oncomplete = resolve;
          tx.onerror = reject;
        });
      } catch (_) {}
    }
  }

  async function remove(sha) {
    if (ls) { try { ls.removeItem(META_PREFIX + sha); } catch (_) {} }
    writeIndex(readIndex().filter(e => e.sha !== sha));
    await removeBytes(sha);
  }

  async function evictOverCap() {
    const idx = readIndex().sort((a, b) => b.ts - a.ts);
    for (const e of idx.slice(MAX_PAGES)) await remove(e.sha);
  }

  function saveMeta(sha, patch) {
    if (!ls || !sha) return;
    const entry = Object.assign({ sha, ts: Date.now() }, get(sha) || {}, patch);
    entry.sha = sha;
    const idx = readIndex().filter(e => e.sha !== sha);
    idx.push({ sha, ts: entry.ts });
    // A full localStorage evicts oldest pages until the write lands: history
    // is a cache, so losing the tail beats losing the entry being written.
    for (;;) {
      try {
        ls.setItem(META_PREFIX + sha, JSON.stringify(entry));
        break;
      } catch (_) {
        const oldest = idx
          .filter(e => e.sha !== sha)
          .sort((a, b) => a.ts - b.ts)[0];
        if (!oldest) return;
        try { ls.removeItem(META_PREFIX + oldest.sha); } catch (_) {}
        idx.splice(idx.findIndex(e => e.sha === oldest.sha), 1);
      }
    }
    writeIndex(idx);
    evictOverCap();
  }

  async function savePage(sha, mediaType, bytes) {
    await ready;
    if (!sha || backendName === 'none') return false;
    try {
      if (opfsDir) {
        const fh = await opfsDir.getFileHandle(sha, { create: true });
        const w = await fh.createWritable();
        await w.write(bytes);
        await w.close();
        return true;
      }
      if (idb) {
        await new Promise((resolve, reject) => {
          const tx = idb.transaction(IDB_STORE, 'readwrite');
          tx.objectStore(IDB_STORE).put({ mediaType, bytes }, sha);
          tx.oncomplete = resolve;
          tx.onerror = reject;
        });
        return true;
      }
    } catch (_) {}
    return false;
  }

  async function loadPage(sha) {
    await ready;
    try {
      if (opfsDir) {
        const fh = await opfsDir.getFileHandle(sha);
        return await fh.getFile();
      }
      if (idb) {
        const rec = await new Promise((resolve, reject) => {
          const tx = idb.transaction(IDB_STORE, 'readonly');
          const req = tx.objectStore(IDB_STORE).get(sha);
          req.onsuccess = () => resolve(req.result);
          req.onerror = reject;
        });
        if (rec && rec.bytes) {
          return new Blob([rec.bytes], { type: rec.mediaType || 'image/png' });
        }
      }
    } catch (_) {}
    return null;
  }

  return {
    ready,
    backend: () => backendName,
    list,
    get,
    saveMeta,
    savePage,
    loadPage,
    remove,
  };
}
