/* portal-dictation.js — drop-in live-dictation widget (single file).
 *
 * Attaches a mic button to any <input>, <textarea>, or [contenteditable] and
 * streams live transcription from a speaches server (OpenAI-Realtime-compatible
 * /v1/realtime?intent=transcription WebSocket). No build, no deps, no backend.
 *
 *   import { attachDictation } from './portal-dictation.js';
 *   attachDictation(document.querySelector('textarea'), {
 *     url: 'wss://speaches.local/v1/realtime?intent=transcription',
 *   });
 *
 * # API
 *   attachDictation(target, options) -> controller   // button + toast + text writes
 *   createDictation(options)         -> controller   // headless; pure audio+WS+callbacks
 *
 *   target: HTMLInputElement | HTMLTextAreaElement | [contenteditable].
 *           Caret/selection honored — text inserted at caret.
 *
 *   options (only `url` is required):
 *     url, apiKey, model, language      — speaches connection
 *     turnDetection                     — { threshold, silence_duration_ms, prefix_padding_ms }
 *     retries (1), retryDelay (400)     — auto-retry on busy/transient mic errors
 *     recordAudio (false)               — retain int16 PCM @ 24k (~2.9MB/min)
 *     wordTimestamps (false)            — post-hoc rescore each utterance for
 *                                         {word,start,end} (needs recordAudio;
 *                                         doubles Whisper cost)
 *     transcriptionUrl                  — batch endpoint; else derived from url
 *     mobile                            — see BACKGROUNDING; `false` disables
 *     hotkey                            — 'Alt+D', 'Space', 'Ctrl+Shift+M', …
 *     anchor                            — 'top-right'(default) | 'top-left' |
 *                                         'bottom-right' | 'bottom-left' |
 *                                         'inside-right' | 'inside-left' | 'none'
 *     button (true|HTMLElement|false)   — auto-render | reuse yours | headless
 *     toast (true|false)                — built-in error/info toast
 *     injectStyles (true)               — bundled CSS
 *     messages                          — copy overrides, e.g. { denied: '…' }
 *     onState, onPartial, onFinal(text, audio?), onWords(words, audio),
 *     onError({code,message,retryable,error}), onPermissionChange(state)
 *
 *   controller:
 *     start(), stop(), toggle(), detach(), state, permission, audioContext
 *     getSessionPcm/Wav(), getLastUtterancePcm/Wav/Words/Segments(),
 *     clearRecording()
 *     attachDictation also: showToast(kind,text,action?), hideToast()
 *
 *   state: idle | connecting | listening | speaking | committing |
 *          paused-no-audio | paused-muted | error
 *
 * # CSS (all CSS custom properties, defaults baked in)
 * Override on any ancestor of .pd-mic; use :root for global scope (the default
 * button lives at document.body level).
 *
 *   --pd-size (36px)   --pd-radius (50%)   --pd-bg (#1f2937)   --pd-fg (#e5e7eb)
 *   --pd-border        --pd-shadow         --pd-accent (#60a5fa)
 *   --pd-recording-bg (#dc2626)   --pd-recording-fg (#fff)
 *   --pd-pulse (1 — set 0 to disable)   --pd-offset (8px)   --pd-z (9999)
 *   --pd-transition    --pd-pending-bg   --pd-pending-color
 *   --pd-toast-* (bg, fg, border, radius, shadow, padding, max-width, font)
 *
 * Target: `.pd-mic[data-state=…][data-recording=true|false]`,
 *         `.pd-pending` (live partial span in contenteditable),
 *         `.pd-toast[data-kind=info|error]`.
 *
 * Recipes:
 *   :root { --pd-accent: #10b981; --pd-recording-bg: #ef4444; }     // brand
 *   :root { --pd-size: 44px; --pd-radius: 8px; --pd-pulse: 0; }      // bigger/quiet
 *   attachDictation(el, { url, anchor: 'inside-right' });            // floating in
 *       textarea { padding-right: 52px; }                             // avoid overlap
 *   attachDictation(el, { url, anchor: 'none' });                    // toolbar-inline
 *       .pd-mic { position: static; } myToolbar.appendChild(.pd-mic);
 *   attachDictation(el, { url, button: myButton });                  // reuse button
 *   attachDictation(el, { url, button: false });                     // headless UI
 *   attachDictation(el, { url, injectStyles: false });               // ship your CSS
 *   @media (max-width:600px) { :root { --pd-size: 48px; } }           // touch
 *
 * # Backgrounding (mobile + desktop)
 * Browser behavior diverges: Firefox keeps recording in background; Chrome
 * Android / iOS Safari suspend the audio graph. The widget never proactively
 * stops on visibility=hidden (would break Firefox). A heartbeat watchdog
 * detects when audio frames stall (>1.5s) and flips to 'paused-no-audio';
 * next incoming frame (or AudioContext.resume() on return) flips back.
 *
 *   mobile: { keepAwake: true, mediaSession: true,
 *             mediaTitle: 'Dictating', mediaArtist: undefined }
 *
 * # Performance
 *   - AudioWorklet off main thread → transferable Int16 ArrayBuffers (zero copy)
 *   - Native rate → 24kHz via stride decimation inside the worklet
 *   - Base64 in 8KB slices (avoids btoa stack overflow)
 *   - Backpressure: drop chunks when ws.bufferedAmount > 64KB
 *   - DOM writes coalesced via rAF; CSS `contain: layout`, compositor-only anim
 *   - detach() removes every listener (SPA-safe)
 *
 * Browsers: Chromium 79+, Firefox 76+, Safari 14.1+. Secure context required.
 */

const CLASS_ROOT     = 'pd-root';
const CLASS_MIC      = 'pd-mic';
const CLASS_PENDING  = 'pd-pending';
const CLASS_TOAST    = 'pd-toast';
const STYLE_ID       = 'pd-styles';

// Default user-facing messages. Override any subset via opts.messages.
const DEFAULT_MESSAGES = {
  denied:    'Microphone access is blocked. Click the lock icon in the address bar to allow.',
  dismissed: 'Microphone prompt dismissed. Click the mic again to retry.',
  notfound:  'No microphone detected. Connect one and try again.',
  busy:      'Microphone is in use by another app. Retrying…',
  transient: 'Microphone startup failed. Retrying…',
  insecure:  'Microphone requires a secure (https://) context.',
  network:   'Connection failed. Retrying…',
  unknown:   'Could not start dictation.',
  // Mobile / backgrounding copy.
  pausedNoAudio: 'Audio paused — return to this tab to resume.',
  pausedMuted:   'Microphone was taken by another app.',
  resumed:       'Resumed.',
};

// Default Silero turn-detection. Conservative — favors stability over speed.
const DEFAULT_TURN = { threshold: 0.6, silence_duration_ms: 350, prefix_padding_ms: 300 };

// Target 24kHz PCM16 for speaches. Default flush: 100ms @ 24k = 2400 samples.
// Override per-instance via opts.flushSamples. Practical range: 2400-12000.
// Bigger = fewer WS frames (less JSON/base64 overhead) but higher first-partial
// latency. Speaches re-transcribes partials every ~500ms; staying under 12000
// (500ms) keeps our chunking below the server's partial cadence.
const TARGET_SR      = 24000;
const DEFAULT_FLUSH_SAMPLES = 2400;
// Drop new audio chunks if the socket is this far behind — see PERFORMANCE NOTES.
const BP_THRESHOLD   = 64 * 1024;
// States where a session is underway: toggle() stops, the button shows red.
const ACTIVE_STATES = new Set([
  'connecting', 'listening', 'speaking', 'committing', 'paused-no-audio', 'paused-muted',
]);

// Stylesheet (idempotent). Defaults baked into var(--x, default) fallbacks
// so the widget renders with zero consumer CSS; any ancestor of .pd-mic can
// override by declaring the variable there (use :root for global scope).
const CSS = `
.${CLASS_ROOT} { display: contents; /* scope marker, doesn't perturb layout */ }

.${CLASS_MIC} {
  position: absolute;
  box-sizing: border-box;
  width:  var(--pd-size, 36px);
  height: var(--pd-size, 36px);
  border-radius: var(--pd-radius, 50%);
  background:    var(--pd-bg, #1f2937);
  color:         var(--pd-fg, #e5e7eb);
  border:        var(--pd-border, 1px solid rgba(255,255,255,.08));
  box-shadow:    var(--pd-shadow, 0 2px 8px rgba(0,0,0,.25));
  cursor: pointer;
  display: inline-flex;
  align-items: center;
  justify-content: center;
  padding: 0;
  z-index:     var(--pd-z, 9999);
  /* No CSS transitions here: the button is fixed-positioned and we reposition
     it on scroll/resize, so any transition turns the reposition into a slide. */
  contain: layout style;
  -webkit-user-select: none;
  user-select: none;
}
.${CLASS_MIC}:hover {
  outline: 2px solid var(--pd-accent, #60a5fa);
  outline-offset: 2px;
}
.${CLASS_MIC}:focus-visible {
  outline: 2px solid var(--pd-accent, #60a5fa);
  outline-offset: 2px;
}
.${CLASS_MIC}[data-recording="true"] {
  background: var(--pd-recording-bg, #dc2626);
  color:      var(--pd-recording-fg, #fff);
  animation: pd-pulse calc(1200ms / var(--pd-pulse, 1)) ease-in-out infinite;
}
.${CLASS_MIC}[data-state="error"] {
  background: #7f1d1d;
  color: #fee2e2;
}
.${CLASS_MIC} svg {
  width: 55%;
  height: 55%;
  display: block;
  pointer-events: none;
}
@keyframes pd-pulse {
  0%, 100% { transform: scale(1); }
  50%      { transform: scale(1.08); }
}
@media (prefers-reduced-motion: reduce) {
  .${CLASS_MIC}[data-recording="true"] { animation: none; }
}

.${CLASS_PENDING} {
  background: var(--pd-pending-bg, rgba(96,165,250,.15));
  color:      var(--pd-pending-color, inherit);
  border-radius: 2px;
}

/* Toast: actionable message next to the button (mic denied, busy, etc.). */
.${CLASS_TOAST} {
  position: fixed;
  max-width:  var(--pd-toast-max-width, 300px);
  padding:    var(--pd-toast-padding, 10px 12px);
  background: var(--pd-toast-bg, #1f2937);
  color:      var(--pd-toast-fg, #f3f4f6);
  border:     var(--pd-toast-border, 1px solid rgba(255,255,255,.08));
  border-radius: var(--pd-toast-radius, 8px);
  box-shadow:    var(--pd-toast-shadow, 0 8px 24px rgba(0,0,0,.4));
  font:       var(--pd-toast-font, 13px/1.4 -apple-system, system-ui, sans-serif);
  z-index:    var(--pd-z, 9999);
  opacity: 0;
  transform: translateY(-4px);
  transition: opacity .18s ease, transform .18s ease;
  pointer-events: auto;
}
.${CLASS_TOAST}[data-visible="true"] { opacity: 1; transform: translateY(0); }
.${CLASS_TOAST}[data-kind="error"]   { border-color: var(--pd-toast-error-border, #b91c1c); }
.${CLASS_TOAST}[data-kind="info"]    { border-color: var(--pd-accent, #60a5fa); }
.${CLASS_TOAST}-action {
  display: inline-block;
  margin-left: 8px;
  color: var(--pd-accent, #60a5fa);
  text-decoration: underline;
  cursor: pointer;
  background: none;
  border: none;
  padding: 0;
  font: inherit;
}
.${CLASS_TOAST}-close {
  position: absolute;
  top: 4px; right: 6px;
  color: var(--pd-toast-fg, #f3f4f6);
  opacity: 0.5;
  background: none; border: none;
  cursor: pointer;
  font-size: 14px; line-height: 1;
  padding: 2px 4px;
}
.${CLASS_TOAST}-close:hover { opacity: 1; }
`;

function injectStyles() {
  if (document.getElementById(STYLE_ID)) return;
  const style = document.createElement('style');
  style.id = STYLE_ID;
  style.textContent = CSS;
  document.head.appendChild(style);
}

// AudioWorklet, shipped inline as a string loaded via Blob URL so this stays
// a single file. Decimates native rate -> TARGET_SR via stride, converts to
// Int16, transfers the buffer (zero copy).
const WORKLET_SRC = `
class PDProcessor extends AudioWorkletProcessor {
  constructor(options) {
    super();
    const o = (options && options.processorOptions) || {};
    this._flushSamples = o.flushSamples || ${DEFAULT_FLUSH_SAMPLES};
    this._targetSR = o.targetSR || ${TARGET_SR};
    this._stride = sampleRate / this._targetSR;
    this._phase = 0;
    this._out = new Int16Array(this._flushSamples);
    this._n = 0;
  }
  process(inputs) {
    const ch = inputs[0] && inputs[0][0];
    if (!ch) return true;
    const out = this._out;
    let n = this._n;
    const flush = this._flushSamples;
    const stride = this._stride;
    let phase = this._phase;
    for (let i = 0; i < ch.length; i++, phase++) {
      if (phase >= stride) {
        phase -= stride;
        // Clamp + scale float [-1,1] to int16.
        let s = ch[i];
        if (s > 1) s = 1; else if (s < -1) s = -1;
        out[n++] = s < 0 ? (s * 0x8000) | 0 : (s * 0x7fff) | 0;
        if (n === flush) {
          // Transfer the filled buffer and swap in a fresh one.
          this.port.postMessage(out.buffer, [out.buffer]);
          this._out = new Int16Array(flush);
          n = 0;
        }
      }
    }
    this._phase = phase;
    this._n = n;
    return true;
  }
}
registerProcessor('pd-processor', PDProcessor);
`;

let _workletURL = null;
function workletURL() {
  // One Blob URL cached page-wide.
  if (_workletURL) return _workletURL;
  _workletURL = URL.createObjectURL(new Blob([WORKLET_SRC], { type: 'application/javascript' }));
  return _workletURL;
}

// WAV encoder: 44-byte RIFF header + raw PCM @ TARGET_SR, mono, signed 16-bit.
function encodeWav(pcmBytes, sampleRate = TARGET_SR) {
  const n = pcmBytes.byteLength;
  const header = new ArrayBuffer(44);
  const v = new DataView(header);
  writeAscii(v,  0, 'RIFF'); v.setUint32(4, 36 + n, true); writeAscii(v, 8, 'WAVE');
  writeAscii(v, 12, 'fmt '); v.setUint32(16, 16, true);
  v.setUint16(20, 1, true); v.setUint16(22, 1, true);
  v.setUint32(24, sampleRate, true); v.setUint32(28, sampleRate * 2, true);
  v.setUint16(32, 2, true); v.setUint16(34, 16, true);
  writeAscii(v, 36, 'data'); v.setUint32(40, n, true);
  return new Blob([header, pcmBytes], { type: 'audio/wav' });
}
function writeAscii(view, offset, s) {
  for (let i = 0; i < s.length; i++) view.setUint8(offset + i, s.charCodeAt(i));
}

// Concatenate an array of Uint8Array chunks into one Uint8Array.
function concatBytes(chunks) {
  let total = 0;
  for (const c of chunks) total += c.byteLength;
  const out = new Uint8Array(total);
  let off = 0;
  for (const c of chunks) { out.set(c, off); off += c.byteLength; }
  return out;
}

// Base64 in 8KB slices (btoa of huge strings overflows the call stack).
function bufToBase64(buf) {
  const bytes = new Uint8Array(buf);
  let s = '';
  const CHUNK = 0x8000;
  for (let i = 0; i < bytes.length; i += CHUNK) {
    s += String.fromCharCode.apply(null, bytes.subarray(i, i + CHUNK));
  }
  return btoa(s);
}

// Text-target adapter for <input>, <textarea>, contenteditable. Tracks a
// pending range; replaces on each partial; commits on final. On first
// partial of a new utterance, prepends a separator (default ' ') if the
// preceding char isn't already whitespace — so "Hello" + "world" come out
// as "Hello world" rather than "Helloworld".
function makeTextTarget(el, opts = {}) {
  const isFormControl = (el.tagName === 'TEXTAREA' || el.tagName === 'INPUT');
  const isEditable = el.isContentEditable;
  const SEP = opts.separator ?? ' ';
  if (!isFormControl && !isEditable) {
    throw new Error('[portal-dictation] target must be <input>, <textarea>, or [contenteditable]');
  }

  if (isFormControl) {
    // State: anchor = where the current utterance's partial range starts.
    // length = how many characters are currently pending (will be replaced).
    let anchor = null;
    let pendingLen = 0;

    // Anchor the new utterance at the caret (or end of value), inserting
    // SEP first if the preceding char isn't whitespace.
    function setAnchor() {
      anchor = el.selectionStart ?? el.value.length;
      if (SEP && anchor > 0 && !/\s/.test(el.value[anchor - 1])) {
        el.value = el.value.slice(0, anchor) + SEP + el.value.slice(anchor);
        anchor += SEP.length;
      }
    }

    function writePartial(text) {
      if (anchor === null) setAnchor();
      const before = el.value.slice(0, anchor);
      const after = el.value.slice(anchor + pendingLen);
      el.value = before + text + after;
      pendingLen = text.length;
      const caret = anchor + pendingLen;
      // Preserve caret at end of pending text (common case: user wants to
      // keep dictating). If they moved the cursor, respect that.
      try { el.setSelectionRange(caret, caret); } catch {}
      el.dispatchEvent(new Event('input', { bubbles: true }));
    }

    function commit(finalText) {
      // Already present in the buffer from the last partial — just advance
      // the anchor past it and reset length.
      if (anchor === null) {
        setAnchor();
        const before = el.value.slice(0, anchor);
        const after = el.value.slice(anchor);
        el.value = before + finalText + after;
        el.dispatchEvent(new Event('input', { bubbles: true }));
      } else if (finalText !== el.value.slice(anchor, anchor + pendingLen)) {
        // Final text differs from last partial — rewrite the range.
        const before = el.value.slice(0, anchor);
        const after = el.value.slice(anchor + pendingLen);
        el.value = before + finalText + after;
        el.dispatchEvent(new Event('input', { bubbles: true }));
      }
      const caret = anchor + finalText.length;
      try { el.setSelectionRange(caret, caret); } catch {}
      anchor = null;
      pendingLen = 0;
    }

    function abort() {
      if (anchor === null) return;
      const before = el.value.slice(0, anchor);
      const after = el.value.slice(anchor + pendingLen);
      el.value = before + after;
      try { el.setSelectionRange(anchor, anchor); } catch {}
      el.dispatchEvent(new Event('input', { bubbles: true }));
      anchor = null;
      pendingLen = 0;
    }

    return { writePartial, commit, abort };
  }

  // contenteditable path. Track a single <span.pd-pending> that we keep
  // rewriting. On commit we unwrap it (replace span with its text node).
  let span = null;

  function ensureSpan() {
    if (span && span.isConnected) return;
    span = document.createElement('span');
    span.className = CLASS_PENDING;
    const sel = window.getSelection();
    if (sel && sel.rangeCount && el.contains(sel.anchorNode)) {
      const range = sel.getRangeAt(0);
      range.deleteContents();
      // Prepend SEP if content preceding the caret doesn't end in whitespace.
      if (SEP) {
        const before = range.cloneRange();
        before.selectNodeContents(el);
        before.setEnd(range.startContainer, range.startOffset);
        const prefix = before.toString();
        if (prefix && !/\s$/.test(prefix)) {
          range.insertNode(document.createTextNode(SEP));
          range.collapse(false);
        }
      }
      range.insertNode(span);
      range.setStartAfter(span);
      range.setEndAfter(span);
    } else {
      if (SEP && el.textContent && !/\s$/.test(el.textContent)) {
        el.appendChild(document.createTextNode(SEP));
      }
      el.appendChild(span);
    }
  }
  function writePartial(text) {
    ensureSpan();
    span.textContent = text;
    // Keep caret just after span so the user's next keystroke lands sensibly.
    const sel = window.getSelection();
    if (sel) {
      const range = document.createRange();
      range.setStartAfter(span);
      range.setEndAfter(span);
      sel.removeAllRanges();
      sel.addRange(range);
    }
    el.dispatchEvent(new InputEvent('input', { bubbles: true, inputType: 'insertText', data: text }));
  }
  function commit(finalText) {
    if (!span) {
      ensureSpan();
      span.textContent = finalText;
    } else if (span.textContent !== finalText) {
      span.textContent = finalText;
    }
    // Unwrap: replace span with its child text node.
    const parent = span.parentNode;
    const text = document.createTextNode(span.textContent || '');
    parent.replaceChild(text, span);
    // Restore caret at end of inserted text.
    const sel = window.getSelection();
    if (sel) {
      const range = document.createRange();
      range.setStartAfter(text);
      range.setEndAfter(text);
      sel.removeAllRanges();
      sel.addRange(range);
    }
    span = null;
    el.dispatchEvent(new InputEvent('input', { bubbles: true, inputType: 'insertText', data: finalText }));
  }
  function abort() {
    if (span && span.parentNode) span.parentNode.removeChild(span);
    span = null;
  }
  return { writePartial, commit, abort };
}

// Default mic button with inline SVG. Kept separate so callers can replace.

const MIC_ICON = `<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round"><rect x="9" y="3" width="6" height="12" rx="3"/><path d="M5 11a7 7 0 0 0 14 0"/><path d="M12 18v3"/></svg>`;

function makeButton() {
  const b = document.createElement('button');
  b.type = 'button';
  b.className = CLASS_MIC;
  b.setAttribute('aria-label', 'Toggle dictation');
  b.setAttribute('data-state', 'idle');
  b.setAttribute('data-recording', 'false');
  b.innerHTML = MIC_ICON;
  return b;
}

function positionButton(btn, target, anchor) {
  // All positioning is via absolute coords on a wrapper anchored to the
  // target's offsetParent. The user can override by setting position: static
  // on .pd-mic (see CSS-CUSTOMIZATION / full custom positioning).
  if (anchor === 'none') { btn.style.position = 'static'; return; }
  const t = target.getBoundingClientRect();
  // We place the button relative to the page (fixed positioning) so it stays
  // glued to the target regardless of the target's containing block. For
  // scroll-tracking we re-measure on scroll/resize.
  btn.style.position = 'fixed';
  const offset = parseFloat(getComputedStyle(btn).getPropertyValue('--pd-offset')) || 8;
  const size   = parseFloat(getComputedStyle(btn).getPropertyValue('--pd-size'))   || 36;
  const pad    = 6; // small inset for 'inside-*' anchors
  let top, left;
  switch (anchor) {
    case 'top-left':     top = t.top - size - offset; left = t.left; break;
    case 'bottom-right': top = t.bottom + offset;     left = t.right - size; break;
    case 'bottom-left':  top = t.bottom + offset;     left = t.left; break;
    case 'inside-right': top = t.top + pad;           left = t.right - size - pad; break;
    case 'inside-left':  top = t.top + pad;           left = t.left + pad; break;
    case 'top-right':
    default:             top = t.top - size - offset; left = t.right - size; break;
  }
  btn.style.top  = `${Math.round(top)}px`;
  btn.style.left = `${Math.round(left)}px`;
}

// Hotkey matching — "Alt+D", "Space", "Ctrl+Shift+M", etc.

function matchHotkey(e, spec) {
  if (!spec) return false;
  const parts = spec.split('+').map(s => s.trim().toLowerCase());
  const key = parts.pop();
  const needs = { alt: false, ctrl: false, shift: false, meta: false };
  for (const p of parts) if (p in needs) needs[p] = true;
  if (needs.alt   !== e.altKey)   return false;
  if (needs.ctrl  !== e.ctrlKey)  return false;
  if (needs.shift !== e.shiftKey) return false;
  if (needs.meta  !== e.metaKey)  return false;
  const k = e.key.toLowerCase();
  if (key === 'space') return k === ' ' || k === 'space' || k === 'spacebar';
  return k === key;
}

// getUserMedia DOMException -> { code, message, retryable, error }.
// NotAllowedError is ambiguous (denied vs dismissed) — resolved later via the
// Permissions API re-query in openMicWithRetry().
function classifyError(err) {
  if (!err) return { code: 'unknown', message: 'Unknown error', retryable: false, error: null };
  const name = err.name || '';
  const msg  = err.message || String(err);
  if (name === 'NotAllowedError')   return { code: 'denied',    message: msg, retryable: false, error: err };
  if (name === 'NotFoundError')     return { code: 'notfound',  message: msg, retryable: false, error: err };
  if (name === 'OverconstrainedError') return { code: 'notfound', message: msg, retryable: false, error: err };
  if (name === 'NotReadableError')  return { code: 'busy',      message: msg, retryable: true,  error: err };
  if (name === 'TrackStartError')   return { code: 'busy',      message: msg, retryable: true,  error: err };
  if (name === 'AbortError')        return { code: 'transient', message: msg, retryable: true,  error: err };
  if (name === 'SecurityError')     return { code: 'insecure',  message: msg, retryable: false, error: err };
  // WS / network errors reach here with arbitrary shapes.
  if (err.__pdWS) return { code: 'network', message: msg, retryable: true, error: err };
  return { code: 'unknown', message: msg, retryable: false, error: err };
}

// Headless core — `createDictation`. Pure audio + WS + callbacks, no DOM
// beyond AudioContext internals. See the top-of-file comment for full option
// docs; onFinal(text, audio?) fires once per utterance with a {pcm,wav,
// sampleRate} audio arg when recordAudio is true.
export function createDictation(opts = {}) {
  if (!opts.url) throw new Error('[portal-dictation] opts.url is required');

  const retries = opts.retries ?? 1;
  const retryDelay = opts.retryDelay ?? 400;
  // mobile: false disables; {...} merges into defaults.
  const mobileCfg = opts.mobile === false ? null : {
    keepAwake: true, resumeOnVisible: true, mediaSession: true,
    mediaTitle: 'Dictating', mediaArtist: undefined,
    ...(opts.mobile || {}),
  };

  let state = 'idle';
  let ws = null, ac = null, stream = null, workletNode = null, micSource = null;
  let permStatus = null, permissionState = 'unknown';

  let wakeLock = null, visibilityHandler = null, trackMuteHandler = null, trackUnmuteHandler = null;
  let rtcClose = null; // set when useWebRTC:true; called on stop().

  // sessionChunks: whole session; utteranceChunks: speech_started..completed.
  // Uint8Array slices of transferred worklet buffers (int16 @ TARGET_SR).
  // Gated on opts.recordAudio so memory stays bounded by default.
  const sessionChunks = [];
  let utteranceChunks = [];
  let lastUtterance = null;

  const setState = (s) => { state = s; opts.onState && opts.onState(s); };
  const emitError = (info) => { opts.onError && opts.onError(info); };

  // Mobile helpers: wake lock, visibility, track mute/unmute, media session.
  // See top-of-file BACKGROUNDING section for rationale.
  async function acquireWakeLock() {
    if (!mobileCfg?.keepAwake || !('wakeLock' in navigator)) return;
    try {
      wakeLock = await navigator.wakeLock.request('screen');
      wakeLock.addEventListener?.('release', () => { wakeLock = null; });
    } catch { /* non-fatal: screen may sleep, recording continues */ }
  }
  function releaseWakeLock() {
    if (wakeLock) { try { wakeLock.release(); } catch {} wakeLock = null; }
  }

  // Do NOT stop on visibility=hidden (breaks Firefox). On visible, try to
  // resume the AudioContext — required on iOS after its auto-suspend.
  function installVisibilityListener() {
    if (visibilityHandler) return;
    visibilityHandler = async () => {
      if (document.visibilityState !== 'visible') return;
      if (state !== 'idle' && state !== 'error' && !wakeLock) acquireWakeLock();
      if (ac && ac.state === 'suspended') { try { await ac.resume(); } catch {} }
    };
    document.addEventListener('visibilitychange', visibilityHandler);
  }
  function removeVisibilityListener() {
    if (visibilityHandler) document.removeEventListener('visibilitychange', visibilityHandler);
    visibilityHandler = null;
  }

  // Heartbeat watchdog: worklet posts ~10 msgs/s. No msg for STALL_MS ->
  // state flips to 'paused-no-audio'. Next msg auto-clears back to listening.
  const STALL_MS = 1500;
  const CHECK_MS = 500;
  let lastAudioAt = 0;
  let watchdogTimer = null;
  function startWatchdog() {
    stopWatchdog();
    lastAudioAt = performance.now();
    watchdogTimer = setInterval(() => {
      if (!isRecordingState(state)) return;
      const dt = performance.now() - lastAudioAt;
      if (dt > STALL_MS && state !== 'paused-no-audio' && state !== 'paused-muted') {
        setState('paused-no-audio');
      }
    }, CHECK_MS);
  }
  function stopWatchdog() {
    if (watchdogTimer) { clearInterval(watchdogTimer); watchdogTimer = null; }
  }
  function noteAudioActivity() {
    lastAudioAt = performance.now();
    if (state === 'paused-no-audio') setState('listening');
  }
  function isRecordingState(s) {
    return s === 'listening' || s === 'speaking' || s === 'committing' || s === 'paused-no-audio';
  }

  // Track mute/unmute: OS mic interruptions (headset unplug, another app).
  function installTrackListeners(track) {
    trackMuteHandler   = () => { if (state !== 'idle') setState('paused-muted'); };
    trackUnmuteHandler = () => { if (state === 'paused-muted') setState('listening'); };
    track.addEventListener('mute',   trackMuteHandler);
    track.addEventListener('unmute', trackUnmuteHandler);
  }

  // MediaSession: lock-screen metadata + hint to OS that we're doing media.
  function installMediaSession() {
    if (!mobileCfg?.mediaSession || !('mediaSession' in navigator)) return;
    try {
      if (window.MediaMetadata) {
        navigator.mediaSession.metadata = new MediaMetadata({
          title:  mobileCfg.mediaTitle  || 'Dictating',
          artist: mobileCfg.mediaArtist || '',
        });
      }
      navigator.mediaSession.setActionHandler('pause', () => stop());
      navigator.mediaSession.setActionHandler('play',  () => start());
      navigator.mediaSession.setActionHandler('stop',  () => stop());
      navigator.mediaSession.playbackState = 'playing';
    } catch {}
  }
  function clearMediaSession() {
    if (!('mediaSession' in navigator)) return;
    try {
      navigator.mediaSession.playbackState = 'none';
      navigator.mediaSession.setActionHandler('pause', null);
      navigator.mediaSession.setActionHandler('play',  null);
      navigator.mediaSession.setActionHandler('stop',  null);
    } catch {}
  }

  // ---- Word timestamps (batch-endpoint rescoring) -----------------------
  //
  // Speaches' realtime WS drops timestamp data before emitting events, so
  // there's no way to get word-level timing from the live stream. If the
  // caller wants timestamps, we re-upload the just-captured utterance WAV
  // to /v1/audio/transcriptions with `timestamp_granularities[]=word`.
  // One extra Whisper pass per utterance, but it produces the full OpenAI
  // verbose_json shape: { text, words:[{word,start,end}], segments:[...] }.
  function deriveTranscriptionUrl() {
    if (opts.transcriptionUrl) return opts.transcriptionUrl;
    try {
      const u = new URL(opts.url);
      u.protocol = u.protocol === 'wss:' ? 'https:' : 'http:';
      u.pathname = '/v1/audio/transcriptions';
      u.search = ''; u.hash = '';
      return u.toString();
    } catch { return null; }
  }
  async function fetchWordTimestamps(wavBlob) {
    const ep = deriveTranscriptionUrl();
    if (!ep) return null;
    const form = new FormData();
    form.append('file', wavBlob, 'utterance.wav');
    form.append('response_format', 'verbose_json');
    form.append('timestamp_granularities[]', 'word');
    if (opts.model) form.append('model', opts.model);
    if (opts.language) form.append('language', opts.language);
    const headers = opts.apiKey ? { 'Authorization': 'Bearer ' + opts.apiKey } : {};
    const res = await fetch(ep, { method: 'POST', body: form, headers });
    if (!res.ok) throw new Error('HTTP ' + res.status);
    return res.json();
  }

  // Shared server-event handler for both transports (WS message and RTC
  // DataChannel). The event schema is identical; only the transport differs.
  function handleServerEvent(msg) {
    switch (msg.type) {
      case 'input_audio_buffer.speech_started':
        // Fresh utterance buffer. Prefix_padding_ms is server-side; for
        // pre-speech audio use the whole-session recording instead.
        utteranceChunks = [];
        setState('speaking');
        break;
      case 'input_audio_buffer.speech_stopped':
        setState('committing');
        break;
      case 'input_audio_buffer.partial_transcription':
        opts.onPartial && opts.onPartial(msg.transcript || msg.text || '');
        break;
      case 'conversation.item.input_audio_transcription.completed': {
        const t = msg.transcript || '';
        let audio = null;
        if (opts.recordAudio && utteranceChunks.length) {
          const pcm = concatBytes(utteranceChunks);
          const wav = encodeWav(pcm, TARGET_SR);
          audio = { pcm, wav, sampleRate: TARGET_SR, words: null, segments: null };
          lastUtterance = audio;
        }
        // onFinal fires once per utterance; word timestamps arrive via
        // separate onWords callback so onFinal signature stays stable.
        opts.onFinal && opts.onFinal(t, audio);
        utteranceChunks = [];
        setState('listening');
        if (audio && opts.wordTimestamps) {
          fetchWordTimestamps(audio.wav).then((enrichment) => {
            if (!enrichment) return;
            audio.words    = enrichment.words    || null;
            audio.segments = enrichment.segments || null;
            opts.onWords && opts.onWords(enrichment.words || [], audio);
          }).catch((e) => {
            emitError({ code: 'network', message: 'word-timestamp fetch failed: ' + e.message, retryable: false, error: e });
          });
        }
        break;
      }
      case 'error': {
        // A server `error` frame is only fatal if it tears down the socket —
        // the `close` handler covers that. Some realtime servers emit
        // non-fatal protocol warnings (e.g. rejecting an unknown session.update
        // field, or an intent-mode notice) mid-stream while transcripts keep
        // flowing; flipping to 'error' here would discard a perfectly good
        // utterance. So report it, but only surface the error state before we
        // ever started transcribing (i.e. still connecting/listening with no
        // audio yet). Once speech is flowing, stay live.
        const msgText = msg.error?.message || 'realtime error';
        emitError({ code: 'network', message: msgText, retryable: false, error: null });
        if (state === 'connecting') setState('error');
        break;
      }
    }
  }

  async function preflightPermission() {
    if (!navigator.permissions?.query) return;
    try {
      permStatus = await navigator.permissions.query({ name: 'microphone' });
      permissionState = permStatus.state;
      permStatus.onchange = () => {
        permissionState = permStatus.state;
        opts.onPermissionChange && opts.onPermissionChange(permissionState);
      };
    } catch { /* Firefox historically rejected 'microphone'; fine to no-op */ }
  }


  async function openSocket() {
    return new Promise((resolve, reject) => {
      const protocols = opts.apiKey
        ? ['openai-beta.realtime-v1', `openai-insecure-api-key.${opts.apiKey}`]
        : undefined;
      // Speaches' /v1/realtime WS endpoint requires ?model=... at connect
      // time even in transcription-only mode (FastAPI declared param).
      // Append if the caller didn't already include it.
      let url = opts.url;
      if (opts.model && !/[?&]model=/.test(url)) {
        url += (url.includes('?') ? '&' : '?') + 'model=' + encodeURIComponent(opts.model);
      }
      const s = new WebSocket(url, protocols);
      // The realtime protocol is JSON-over-text, but some servers deliver each
      // event as a *binary* frame instead of a text frame. Ask for binary as
      // ArrayBuffer so we can decode it synchronously (a Blob would force an
      // async .text() and reorder events); the message handler below decodes
      // both. Without this, binary frames arrive as Blobs, JSON.parse throws,
      // and every transcription event is silently dropped.
      s.binaryType = 'arraybuffer';
      s.addEventListener('open', () => {
        s.send(JSON.stringify({
          type: 'session.update',
          session: {
            input_audio_format: 'pcm16',
            turn_detection: { ...DEFAULT_TURN, ...(opts.turnDetection || {}), create_response: false },
            ...(opts.model ? { input_audio_transcription: { model: opts.model, ...(opts.language ? { language: opts.language } : {}) } } : {}),
          },
        }));
        resolve(s);
      });
      s.addEventListener('error', (e) => {
        const err = new Error('WebSocket error'); err.__pdWS = true; reject(err);
      });
      s.addEventListener('close', () => {
        // Don't overwrite intentional paused-* states or a surfaced error.
        const keep = (state === 'idle' || state === 'error' ||
                      state === 'paused-no-audio' || state === 'paused-muted');
        if (!keep) setState('idle');
      });
      s.addEventListener('message', (ev) => {
        const raw = (ev.data instanceof ArrayBuffer)
          ? new TextDecoder().decode(ev.data) : ev.data;
        if (typeof raw !== 'string') return;
        let msg; try { msg = JSON.parse(raw); } catch { return; }
        handleServerEvent(msg);
      });
    });
  }

  // ---- Mic: one attempt + retry loop ------------------------------------
  async function openMicOnce() {
    stream = await navigator.mediaDevices.getUserMedia({
      audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true },
      video: false,
    });
    ac = new (window.AudioContext || window.webkitAudioContext)();
    await ac.audioWorklet.addModule(workletURL());
    micSource = ac.createMediaStreamSource(stream);
    workletNode = new AudioWorkletNode(ac, 'pd-processor', {
      numberOfInputs: 1, numberOfOutputs: 0, channelCount: 1,
      processorOptions: { flushSamples: opts.flushSamples || DEFAULT_FLUSH_SAMPLES, targetSR: TARGET_SR },
    });
    workletNode.port.onmessage = (ev) => {
      noteAudioActivity();
      if (opts.recordAudio) {
        // Clone so we retain bytes after the transfer returns.
        const bytes = new Uint8Array(ev.data.slice(0));
        sessionChunks.push(bytes);
        if (state === 'speaking') utteranceChunks.push(bytes);
      }
      if (!ws || ws.readyState !== WebSocket.OPEN) return;
      if (ws.bufferedAmount > BP_THRESHOLD) return; // backpressure: drop
      ws.send(JSON.stringify({ type: 'input_audio_buffer.append', audio: bufToBase64(ev.data) }));
    };
    micSource.connect(workletNode);
  }
  async function openMicWithRetry() {
    let lastInfo = null;
    for (let attempt = 0; attempt <= retries; attempt++) {
      try { await openMicOnce(); return; }
      catch (e) {
        const info = classifyError(e);
        // Disambiguate NotAllowedError: 'prompt' = user dismissed, 'denied' = hard block.
        if (info.code === 'denied' && navigator.permissions?.query) {
          try {
            const s = await navigator.permissions.query({ name: 'microphone' });
            if (s.state === 'prompt') info.code = 'dismissed';
            permissionState = s.state;
          } catch {}
        }
        lastInfo = info;
        if (!info.retryable || attempt >= retries) throw info;
        emitError({ ...info, attempt, retrying: true });
        await new Promise(r => setTimeout(r, retryDelay * (attempt + 1)));
      }
    }
    throw lastInfo;
  }

  async function start() {
    if (state !== 'idle' && state !== 'error') return;
    sessionChunks.length = 0;
    utteranceChunks = [];
    lastUtterance = null;
    setState('connecting');
    try {
      await preflightPermission();
      if (permissionState === 'denied') {
        emitError({ code: 'denied', message: 'Microphone access is blocked', retryable: false, error: null });
        setState('error');
        return;
      }
      if (opts.useWebRTC) {
        // WebRTC transport: browser does Opus + congestion control, DataChannel
        // carries the same OpenAI-Realtime event schema. See "WebRTC transport"
        // section for the full setup. recordAudio and watchdog are no-ops in
        // this mode — audio leaves via the peer connection, not the worklet.
        rtcClose = await openWebRTCTransport(opts, {
          dispatch: (msg) => handleServerEvent(msg),
          onError: (info) => { emitError(info); setState('error'); },
        });
      } else {
        ws = await openSocket();
        await openMicWithRetry();
        const track = stream?.getAudioTracks?.()[0];
        if (track) installTrackListeners(track);
      }
      await acquireWakeLock();
      installMediaSession();
      installVisibilityListener();
      if (!opts.useWebRTC) startWatchdog();
      setState('listening');
    } catch (info) {
      emitError(info && info.code ? info : classifyError(info));
      // Tear down without stop(): stop() would flip state to 'idle' and
      // erase the 'error' the UI needs to show.
      stopWatchdog();
      await stopInternal();
      removeVisibilityListener();
      setState('error');
    }
  }

  // Teardown that doesn't touch state (used by stop(), which sets 'idle' itself).
  async function stopInternal() {
    if (rtcClose) { try { await rtcClose(); } catch {} rtcClose = null; }
    try { workletNode && workletNode.disconnect(); } catch {}
    try { micSource   && micSource.disconnect();   } catch {}
    if (stream) {
      const track = stream.getAudioTracks?.()[0];
      if (track) {
        try { track.removeEventListener('mute',   trackMuteHandler);   } catch {}
        try { track.removeEventListener('unmute', trackUnmuteHandler); } catch {}
      }
      for (const t of stream.getTracks()) t.stop();
      stream = null;
    }
    if (ac && ac.state !== 'closed') { try { await ac.close(); } catch {} }
    ac = null; workletNode = null; micSource = null;
    if (ws && ws.readyState <= 1) { try { ws.close(); } catch {} }
    ws = null;
    releaseWakeLock();
    clearMediaSession();
  }

  async function stop() {
    stopWatchdog();
    await stopInternal();
    removeVisibilityListener();
    setState('idle');
  }

  function toggle() {
    return ACTIVE_STATES.has(state) ? stop() : start();
  }

  function detach() {
    stop();
    if (permStatus) { try { permStatus.onchange = null; } catch {} permStatus = null; }
  }

  function getSessionPcm() {
    return sessionChunks.length ? concatBytes(sessionChunks) : null;
  }
  function getSessionWav() {
    const pcm = getSessionPcm();
    return pcm ? encodeWav(pcm, TARGET_SR) : null;
  }
  function getLastUtterancePcm() { return lastUtterance?.pcm ?? null; }
  function getLastUtteranceWav() { return lastUtterance?.wav ?? null; }
  function getLastUtteranceWords()    { return lastUtterance?.words    ?? null; }
  function getLastUtteranceSegments() { return lastUtterance?.segments ?? null; }
  function clearRecording() {
    sessionChunks.length = 0;
    utteranceChunks = [];
    lastUtterance = null;
  }

  return {
    start, stop, toggle, detach,
    get state() { return state; },
    get permission() { return permissionState; },
    // Escape hatch for advanced use (and for tests that need to simulate
    // suspension). Null until start() has run; becomes null again after stop().
    get audioContext() { return ac; },
    getSessionPcm, getSessionWav,
    getLastUtterancePcm, getLastUtteranceWav,
    getLastUtteranceWords, getLastUtteranceSegments,
    clearRecording,
  };
}

// UI wrapper: createDictation + mic button + toast + text-target + hotkey.
export function attachDictation(target, opts = {}) {
  if (!target) throw new Error('[portal-dictation] target is required');
  if (opts.injectStyles !== false) injectStyles();

  const textTarget = makeTextTarget(target, { separator: opts.separator });
  const anchor = opts.anchor || 'top-right';
  const showToasts = opts.toast !== false;
  const messages = { ...DEFAULT_MESSAGES, ...(opts.messages || {}) };

  // Button: auto-render (default), reuse user-supplied, or false for headless.
  let btn = null, ownsButton = false;
  if (opts.button === false) {
    btn = null;
  } else if (opts.button instanceof HTMLElement) {
    btn = opts.button;
    if (!btn.classList.contains(CLASS_MIC)) btn.classList.add(CLASS_MIC);
    btn.setAttribute('data-state', 'idle');
    btn.setAttribute('data-recording', 'false');
  } else {
    btn = makeButton();
    document.body.appendChild(btn);
    ownsButton = true;
  }

  // Toast: created lazily on first error; `data-visible` drives the fade.
  let toastEl = null, toastTimer = null;
  function ensureToast() {
    if (toastEl) return toastEl;
    toastEl = document.createElement('div');
    toastEl.className = CLASS_TOAST;
    toastEl.setAttribute('role', 'status');
    toastEl.setAttribute('data-visible', 'false');
    toastEl.setAttribute('data-kind', 'info');
    document.body.appendChild(toastEl);
    return toastEl;
  }
  function showToast(kind, text, action) {
    if (!showToasts) return;
    const t = ensureToast();
    t.setAttribute('data-kind', kind);
    // XSS-safe: avoid innerHTML for arbitrary messages.
    t.textContent = '';
    const body = document.createElement('span');
    body.textContent = text;
    t.appendChild(body);
    if (action) {
      const b = document.createElement('button');
      b.type = 'button';
      b.className = CLASS_TOAST + '-action';
      b.textContent = action.label;
      b.addEventListener('click', (e) => { e.preventDefault(); action.onClick(); });
      t.appendChild(b);
    }
    const x = document.createElement('button');
    x.type = 'button';
    x.className = CLASS_TOAST + '-close';
    x.textContent = '×';
    x.setAttribute('aria-label', 'Dismiss');
    x.addEventListener('click', hideToast);
    t.appendChild(x);
    positionToast();
    // Double-rAF so the CSS transition actually plays (not a 0→1 jump).
    requestAnimationFrame(() => requestAnimationFrame(() => {
      if (toastEl) toastEl.setAttribute('data-visible', 'true');
    }));
    clearTimeout(toastTimer);
    if (kind === 'info') toastTimer = setTimeout(hideToast, 4000);
  }
  function hideToast() {
    if (!toastEl) return;
    toastEl.setAttribute('data-visible', 'false');
  }
  function positionToast() {
    if (!toastEl || !btn) return;
    const r = btn.getBoundingClientRect();
    const tw = toastEl.offsetWidth || 300;
    toastEl.style.position = 'fixed';
    // Anchored below the button, right-aligned, clamped to viewport.
    const top = Math.min(window.innerHeight - 80, r.bottom + 8);
    const left = Math.max(8, Math.min(window.innerWidth - tw - 8, r.right - tw));
    toastEl.style.top  = `${Math.round(top)}px`;
    toastEl.style.left = `${Math.round(left)}px`;
  }

  // rAF-coalesced partial writes so we never touch DOM faster than 60fps.
  let rafId = 0, lastPartial = '';
  function schedulePartial(text) {
    lastPartial = text;
    if (rafId) return;
    rafId = requestAnimationFrame(() => { rafId = 0; textTarget.writePartial(lastPartial); });
  }
  function cancelPartial() {
    if (rafId) { cancelAnimationFrame(rafId); rafId = 0; }
  }

  const ERROR_KINDS = new Set(['denied', 'notfound', 'insecure']);
  const core = createDictation({
    ...opts,
    onState: (s) => {
      if (btn) {
        btn.setAttribute('data-state', s);
        btn.setAttribute('data-recording', ACTIVE_STATES.has(s) ? 'true' : 'false');
      }
      if (s === 'idle' || s === 'error') { cancelPartial(); textTarget.abort(); }
      if (s === 'listening') hideToast();
      if (s === 'paused-no-audio') showToast('info', messages.pausedNoAudio || DEFAULT_MESSAGES.pausedNoAudio);
      if (s === 'paused-muted')    showToast('info', messages.pausedMuted    || DEFAULT_MESSAGES.pausedMuted);
      opts.onState && opts.onState(s);
    },
    onPartial: (t) => { schedulePartial(t); opts.onPartial && opts.onPartial(t); },
    onFinal:   (t, audio) => {
      cancelPartial(); // a queued partial must not resurrect pending text after commit
      textTarget.commit(t);
      opts.onFinal && opts.onFinal(t, audio);
    },
    onError: (info) => {
      const text = messages[info.code] || info.message || messages.unknown;
      const action = (info.code === 'denied' && opts.onDeniedAction)
        ? { label: opts.onDeniedAction.label, onClick: opts.onDeniedAction.onClick } : null;
      showToast(ERROR_KINDS.has(info.code) ? 'error' : 'info', text, action);
      opts.onError && opts.onError(info);
    },
    onPermissionChange: (s) => {
      if (s === 'granted') hideToast();
      opts.onPermissionChange && opts.onPermissionChange(s);
    },
  });

  const detachers = [];
  if (opts.hotkey) {
    const handler = (e) => {
      if (!matchHotkey(e, opts.hotkey)) return;
      const active = document.activeElement;
      if (active && active !== target && /^(input|textarea|select)$/i.test(active.tagName)) return;
      e.preventDefault();
      core.toggle();
    };
    window.addEventListener('keydown', handler);
    detachers.push(() => window.removeEventListener('keydown', handler));
  }

  if (btn) {
    const onClick = (e) => { e.preventDefault(); core.toggle(); };
    btn.addEventListener('click', onClick);
    detachers.push(() => btn.removeEventListener('click', onClick));
    let scrollPending = false;
    const reposition = () => {
      if (scrollPending) return;
      scrollPending = true;
      requestAnimationFrame(() => { scrollPending = false; positionButton(btn, target, anchor); positionToast(); });
    };
    positionButton(btn, target, anchor);
    window.addEventListener('scroll', reposition, { passive: true, capture: true });
    window.addEventListener('resize', reposition);
    const ro = ('ResizeObserver' in window) ? new ResizeObserver(reposition) : null;
    if (ro) ro.observe(target);
    detachers.push(() => {
      window.removeEventListener('scroll', reposition, { capture: true });
      window.removeEventListener('resize', reposition);
      if (ro) ro.disconnect();
    });
  }

  function detach() {
    core.detach();
    for (const fn of detachers) { try { fn(); } catch {} }
    if (ownsButton && btn && btn.parentNode) btn.parentNode.removeChild(btn);
    if (toastEl && toastEl.parentNode) toastEl.parentNode.removeChild(toastEl);
    toastEl = null;
  }

  return {
    start: core.start, stop: core.stop, toggle: core.toggle,
    detach,
    get state() { return core.state; },
    get permission() { return core.permission; },
    get audioContext() { return core.audioContext; },
    getSessionPcm: core.getSessionPcm,
    getSessionWav: core.getSessionWav,
    getLastUtterancePcm: core.getLastUtterancePcm,
    getLastUtteranceWav: core.getLastUtteranceWav,
    getLastUtteranceWords: core.getLastUtteranceWords,
    getLastUtteranceSegments: core.getLastUtteranceSegments,
    clearRecording: core.clearRecording,
    showToast,   // exposed so callers can reuse the toast for their own messages
    hideToast,
  };
}

export default attachDictation;

// WebRTC transport. Returns an async close() that tears down the peer
// connection, data channel, and mic. Events flow in via handlers.dispatch(msg).
async function openWebRTCTransport(opts, handlers) {
  const mic = await navigator.mediaDevices.getUserMedia({
    audio: { channelCount: 1, echoCancellation: true, noiseSuppression: true, autoGainControl: true },
    video: false,
  });
  const pc = new RTCPeerConnection({ iceServers: [] });
  for (const t of mic.getAudioTracks()) pc.addTrack(t, mic);

  // Client-initiated DataChannel carries JSON events, mirroring the WS path.
  const dc = pc.createDataChannel('events');
  dc.binaryType = 'arraybuffer'; // decode binary event frames synchronously (see WS path)
  dc.onopen = () => {
    // Speaches hardcodes conversation mode for RTC; override via session.update.
    const session = {
      input_audio_format: 'pcm16',
      turn_detection: { ...DEFAULT_TURN, ...(opts.turnDetection || {}), create_response: false },
      modalities: ['text'],
      ...(opts.model ? { input_audio_transcription: { model: opts.model, ...(opts.language ? { language: opts.language } : {}) } } : {}),
    };
    dc.send(JSON.stringify({ type: 'session.update', session }));
  };
  dc.onmessage = (ev) => {
    const raw = (ev.data instanceof ArrayBuffer)
      ? new TextDecoder().decode(ev.data) : ev.data;
    if (typeof raw !== 'string') return;
    let msg; try { msg = JSON.parse(raw); } catch { return; }
    handlers.dispatch(msg);
  };
  pc.onconnectionstatechange = () => {
    if (pc.connectionState === 'failed') {
      handlers.onError({ code: 'network', message: 'RTC connection failed', retryable: false, error: null });
    }
  };

  // SDP offer → POST to HTTP variant of url → apply answer.
  const offer = await pc.createOffer();
  await pc.setLocalDescription(offer);
  // Wait for ICE gather (trickle not supported by speaches' offer/answer path).
  await new Promise((resolve) => {
    if (pc.iceGatheringState === 'complete') return resolve();
    pc.onicegatheringstatechange = () => pc.iceGatheringState === 'complete' && resolve();
    setTimeout(resolve, 2000); // fallback if 'complete' never fires
  });

  const httpUrl = deriveHttpRealtimeUrl(opts.url, opts.model);
  const headers = { 'Content-Type': 'application/sdp' };
  if (opts.apiKey) headers['Authorization'] = 'Bearer ' + opts.apiKey;
  const res = await fetch(httpUrl, { method: 'POST', headers, body: pc.localDescription.sdp });
  if (!res.ok) {
    try { pc.close(); } catch {}
    for (const t of mic.getTracks()) t.stop();
    throw new Error('POST /v1/realtime -> ' + res.status);
  }
  const answerSdp = await res.text();
  await pc.setRemoteDescription({ type: 'answer', sdp: answerSdp });

  return async function close() {
    try { dc.close(); } catch {}
    try { pc.close(); } catch {}
    for (const t of mic.getTracks()) t.stop();
  };
}

// Derive the SDP POST URL from the WS url. wss://host/v1/realtime?intent=... ->
// https://host/v1/realtime?model=<model>.
function deriveHttpRealtimeUrl(wsUrl, model) {
  const u = new URL(wsUrl);
  u.protocol = u.protocol === 'wss:' ? 'https:' : 'http:';
  u.pathname = '/v1/realtime';
  u.search = '';
  if (model) u.searchParams.set('model', model);
  return u.toString();
}
