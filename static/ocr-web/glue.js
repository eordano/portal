// Real glue over the nv-ocr-web wasm module (built by
// speaches-plus/rust/scripts/build-ocr-web.sh into this directory as
// nv_ocr_web.js + nv_ocr_web_bg.wasm). The module is imported lazily so this
// file stays loadable (and its pure helpers testable) without the build
// artifacts present. Surface: initFromOpfs, ocrPage, trainStart, plus the
// OPFS adapter management the train/adapter cards drive.

export const STUB = false;

export const MODEL_DIR = 'ocr-model';
export const ADAPTERS_DIR = 'ocr-adapters';
export const ADAPTER_CONFIG = 'adapter_config.json';
export const ADAPTER_WEIGHTS = 'adapter_model.safetensors';

// The engine splits the staged byte set by exactly these names
// (nv-ocr-web init_with_options): config.json, tokenizer.json, *.safetensors.
// Everything else in the OPFS mirror (index jsons, licenses) stays out of
// wasm memory.
export function modelFileWanted(name) {
  return name === 'config.json' || name === 'tokenizer.json' || name.endsWith('.safetensors');
}

// The engine emits whole regions (the W4 graph decodes a full LayoutAll pass;
// there is no token-level delta stream on this path). done.text is the
// region texts joined in read order.
export function assembleDone(regions, report, elapsedMs) {
  const text = regions.map(r => r.text || '').filter(Boolean).join('\n');
  return { type: 'done', text, elements: regions, report, elapsed_ms: Math.round(elapsedMs) };
}

export function adapterNameOk(name) {
  return typeof name === 'string' && /^[A-Za-z0-9._-]{1,64}$/.test(name) && name !== '.' && name !== '..';
}

let enginePromise = null;
async function engine() {
  if (!enginePromise) {
    enginePromise = (async () => {
      const mod = await import('./nv_ocr_web.js');
      await mod.default();
      return mod;
    })();
  }
  return enginePromise;
}

async function opfsDir(name, create = false) {
  const root = await navigator.storage.getDirectory();
  return root.getDirectoryHandle(name, { create });
}

async function stageWeights(eng, progress) {
  const emit = f => { if (progress) progress(f); };
  const dir = await opfsDir(MODEL_DIR);
  eng.weights_clear();
  const files = [];
  for await (const [name, handle] of dir.entries()) {
    if (handle.kind !== 'file' || !modelFileWanted(name)) continue;
    const f = await handle.getFile();
    files.push({ name, size: f.size });
    emit({ type: 'open', name, size: f.size });
    const reader = f.stream().getReader();
    let got = 0;
    for (;;) {
      const { done, value } = await reader.read();
      if (done) break;
      eng.weights_push(name, value);
      got += value.byteLength;
      emit({ type: 'load', name, size: f.size, got });
    }
  }
  return files;
}

async function readAdapter(name) {
  if (!adapterNameOk(name)) throw new Error(`bad adapter name: ${name}`);
  const root = await opfsDir(ADAPTERS_DIR);
  const dir = await root.getDirectoryHandle(name);
  const cfg = await (await (await dir.getFileHandle(ADAPTER_CONFIG)).getFile()).text();
  const st = new Uint8Array(
    await (await (await dir.getFileHandle(ADAPTER_WEIGHTS)).getFile()).arrayBuffer());
  return { configJson: cfg, safetensors: st };
}

// initFromOpfs(progress, opts): streams the OPFS model mirror into wasm
// memory chunk by chunk, stages opts.adapter (an ocr-adapters/ name) when
// given, and builds the W4 serving pipeline (wgpu vision tower + graph
// decoder). opts.kvSpan overrides the engine's 4096 default.
export async function initFromOpfs(progress, opts = {}) {
  let eng;
  try {
    eng = await engine();
  } catch (e) {
    return { ok: false, error: `wasm module failed to load: ${e}`, files: [] };
  }
  let files;
  try {
    files = await stageWeights(eng, progress);
  } catch (e) {
    return { ok: false, error: `OPFS ${MODEL_DIR}/ not readable: ${e}`, files: [] };
  }
  if (!files.length) {
    return { ok: false, error: 'no model files in OPFS -- download first', files };
  }
  try {
    if (opts.adapter) {
      const ad = await readAdapter(opts.adapter);
      eng.adapter_stage(ad.configJson, ad.safetensors);
    } else {
      eng.adapter_clear();
    }
    const info = JSON.parse(await eng.engine_init(JSON.stringify({ kv_span: opts.kvSpan })));
    return { ok: true, files, info, adapter: opts.adapter || null };
  } catch (e) {
    eng.weights_clear();
    return { ok: false, error: String(e), files };
  }
}

// ocrPage(bytes, cb): frames follow the serving lane's vocabulary
// ({type: phase|region|done|error}); resolves with the done payload.
export async function ocrPage(bytes, cb) {
  const emit = f => { if (cb) cb(f); };
  const t0 = performance.now();
  const eng = await engine();
  if (!eng.engine_ready()) {
    const err = { type: 'error', error: 'engine not initialized -- init from OPFS first' };
    emit(err);
    return err;
  }
  emit({ type: 'phase', phase: 'recognize' });
  const regions = [];
  let report;
  try {
    report = JSON.parse(await eng.engine_ocr_page(
      bytes instanceof Uint8Array ? bytes : new Uint8Array(bytes),
      f => {
        if (f && f.type === 'region') {
          const r = { ...f, order: regions.length };
          regions.push(r);
          emit(r);
        }
      }));
  } catch (e) {
    const err = { type: 'error', error: String(e) };
    emit(err);
    return err;
  }
  const done = assembleDone(regions, report, performance.now() - t0);
  emit(done);
  return done;
}

// trainStart(rows, cb): drives the wasm QLoRA entry point. Today the engine
// refuses before its first dispatch (the async readback pump is not landed;
// the refusal text names it) and that refusal streams back as a train_error
// frame -- the wiring is what will carry real step frames when it lands.
export async function trainStart(rows, cb) {
  const emit = f => { if (cb) cb(f); };
  let eng;
  try {
    eng = await engine();
  } catch (e) {
    const err = { type: 'train_error', error: `wasm module failed to load: ${e}` };
    emit(err);
    return err;
  }
  emit({ type: 'train_begin', rows: rows?.length ?? 0 });
  try {
    const rep = JSON.parse(await eng.engine_train(
      JSON.stringify({ rows: rows?.length ?? 0 }),
      f => emit(f)));
    const done = { type: 'train_done', ...rep };
    emit(done);
    return done;
  } catch (e) {
    const err = { type: 'train_error', error: String(e) };
    emit(err);
    return err;
  }
}

// ---- OPFS adapter store
export async function adapterList() {
  let root;
  try { root = await opfsDir(ADAPTERS_DIR); } catch { return []; }
  const out = [];
  for await (const [name, handle] of root.entries()) {
    if (handle.kind !== 'directory') continue;
    let size = 0, complete = false;
    try {
      size = (await (await handle.getFileHandle(ADAPTER_WEIGHTS)).getFile()).size;
      await handle.getFileHandle(ADAPTER_CONFIG);
      complete = true;
    } catch { /* partial import */ }
    out.push({ name, size, complete });
  }
  out.sort((a, b) => a.name.localeCompare(b.name));
  return out;
}

export async function adapterImport(name, configJson, safetensorsBytes) {
  if (!adapterNameOk(name)) throw new Error(`bad adapter name: ${name}`);
  JSON.parse(configJson);
  const root = await opfsDir(ADAPTERS_DIR, true);
  const dir = await root.getDirectoryHandle(name, { create: true });
  for (const [fname, data] of [[ADAPTER_CONFIG, configJson], [ADAPTER_WEIGHTS, safetensorsBytes]]) {
    const fh = await dir.getFileHandle(fname, { create: true });
    const w = await fh.createWritable();
    await w.write(data);
    await w.close();
  }
  return { name };
}

export async function adapterDelete(name) {
  if (!adapterNameOk(name)) throw new Error(`bad adapter name: ${name}`);
  const root = await opfsDir(ADAPTERS_DIR);
  await root.removeEntry(name, { recursive: true });
}
