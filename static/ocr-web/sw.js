// Service worker for /ocr-full-wgpu: precaches the page and the wasm engine
// so the tab keeps working with the network cable pulled. Weights and
// adapters are NOT cached here -- OPFS is their cache (the page lands them
// once via /ocr-model, which this worker deliberately never intercepts).
// Served with Service-Worker-Allowed: / so the registration scope covers the
// page despite living under /ocr-web/.

const VERSION = 'ocr-web-v1';

const PRECACHE = [
  '/ocr-full-wgpu',
  '/ocr-web/glue.js',
  '/ocr-web/nv_ocr_web.js',
  '/ocr-web/nv_ocr_web_bg.wasm',
  '/ocr-history.js',
];

self.addEventListener('install', (ev) => {
  ev.waitUntil((async () => {
    const cache = await caches.open(VERSION);
    // addAll is atomic: a missing artifact (e.g. wasm not yet built) fails
    // the install and leaves the previous worker serving.
    await cache.addAll(PRECACHE);
    await self.skipWaiting();
  })());
});

self.addEventListener('activate', (ev) => {
  ev.waitUntil((async () => {
    for (const key of await caches.keys()) {
      if (key !== VERSION) await caches.delete(key);
    }
    await self.clients.claim();
  })());
});

// Stale-while-revalidate over the precache set only: cached copy answers
// immediately (offline included), a background fetch refreshes it for next
// load. Everything else -- /ocr-model bytes especially -- goes straight to
// the network untouched.
self.addEventListener('fetch', (ev) => {
  const url = new URL(ev.request.url);
  if (ev.request.method !== 'GET' || url.origin !== self.location.origin) return;
  if (!PRECACHE.includes(url.pathname)) return;
  ev.respondWith((async () => {
    const cache = await caches.open(VERSION);
    const cached = await cache.match(url.pathname);
    const refresh = fetch(ev.request).then(async (resp) => {
      if (resp && resp.ok) await cache.put(url.pathname, resp.clone());
      return resp;
    }).catch(() => null);
    if (cached) {
      ev.waitUntil(refresh);
      return cached;
    }
    const fresh = await refresh;
    if (fresh) return fresh;
    return new Response('offline and not yet cached', { status: 503 });
  })());
});
