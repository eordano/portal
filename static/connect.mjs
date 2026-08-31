#!/usr/bin/env node
// Engine boundary, implemented in bridge-engine.mjs and consumed by tui.mjs
// (keep the three files in sync):
//   engine.caps           -> string[] like ['fs','write','tmux','shell','claude','agent']
//   engine.on(fn)         -> subscribe; events are {t:'activity',rec},
//                            {t:'ask',ask}, {t:'settled',id}, {t:'policy'},
//                            {t:'status',line}
//   engine.status(line)   -> emit a status line through the event stream
//   engine.pending()      -> open asks oldest first: {id,tool,target,label,deadline}
//   engine.decide(id, v)  -> v: 'allow'|'always-allow'|'allow-pattern'|'deny'|'always-deny'
//   engine.policy()       -> {tools:{name:mode}, allow_patterns:[], deny_patterns:[]}
//   engine.modeFor(t, k)  -> effective mode 'ask'|'allow'|'deny' for tool t,
//                            pattern key k; omit k for the tool's base mode
//                            with patterns ignored
//   engine.setMode(t, m)  -> m: 'ask'|'allow'|'deny', persisted
//   engine.dropPattern(list, i) -> remove entry i of 'allow_patterns'|'deny_patterns'
//   engine.toolNames()    -> names of the tools this bridge advertises
//   engine.activity()     -> newest-first in-memory feed of audit records
//   engine.audit(limit)   -> newest-first records from the audit JSONL
//   engine.gate(t, key, label) -> Promise<{allow, why}>; blocks up to 60s on
//                            'ask' (interactive) or denies it at once
//                            (interactive: false); label is what the TUI
//                            shows the human
//   engine.record(rec)    -> append rec to the audit JSONL and the feed
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import process from 'node:process';

if (typeof WebSocket === 'undefined') {
  console.error('portal bridge needs the global WebSocket client (node >= 22)');
  process.exit(1);
}

function arg(name, fallback) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
}
const SERVER = arg('server', process.env.PORTAL_SERVER || 'ws://127.0.0.1:8080');
const ROOM = arg('room', process.env.PORTAL_ROOM || 'default');
const ROOT = fs.realpathSync(path.resolve(arg('root', '.')));
if (process.argv.includes('--allow-write')) {
  console.error('portal bridge: --allow-write is no longer supported; write access is --write');
  process.exit(2);
}
const WRITE = process.argv.includes('--write');
const TMUX = process.argv.includes('--tmux');
const SHELL = process.argv.includes('--shell');
const CLAUDE = process.argv.includes('--claude');
// --daemon (auto-engaged when stdout is not a TTY) puts the engine in
// non-interactive mode: gate() resolves every call from policy alone -- see
// the daemon note at the top of bridge-engine.mjs for the intent.
const DAEMON = process.argv.includes('--daemon') || !process.stdout.isTTY;
const AGENTS_PATH = arg('agents', '');
const CONF_DIR = path.join(os.homedir(), '.config', 'portal-bridge');
const POLICY_FILE = path.resolve(arg('policy', path.join(CONF_DIR, 'policy.json')));
const AUDIT_FILE = path.resolve(arg('audit', path.join(CONF_DIR, 'audit.jsonl')));

import { LIMITS, DESCRIPTORS, hello, listing, truncated, grepCap, grepResult,
         writeCap, editApply, bytesCap, bytesPayload }
  from './bridge-tools.mjs';
import { makeConfine } from './bridge-confine.mjs';
import { buildAgents, makeExecTools, makeEngine, patternKey, describe,
         decisionName }
  from './bridge-engine.mjs';
import { createTui } from './tui.mjs';

const { MAX_READ, MAX_GREP_HITS } = LIMITS;
const SKIP_DIRS = new Set(LIMITS.SKIP_DIRS);

const AGENTS = {};
if (AGENTS_PATH) {
  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(AGENTS_PATH, 'utf8'));
  } catch (e) {
    console.error(`portal bridge: cannot read --agents ${AGENTS_PATH}: ${e.message}`);
    process.exit(2);
  }
  Object.assign(AGENTS, buildAgents(raw));
  if (!Object.keys(AGENTS).length) {
    console.error(`portal bridge: --agents ${AGENTS_PATH} defines no usable agent`
      + ' (expected {"name": {"argv": ["cmd", "-p", "{prompt}"]}})');
    process.exit(2);
  }
}

const confine = makeConfine(ROOT);

function* walk(dir, depth = LIMITS.MAX_DEPTH) {
  if (depth <= 0) return;
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    if (e.isDirectory()) {
      if (!SKIP_DIRS.has(e.name)) yield* walk(path.join(dir, e.name), depth - 1);
    } else if (e.isFile()) {
      yield path.join(dir, e.name);
    }
  }
}

const TOOLS = {
  list_dir: {
    run({ path: p }) {
      const dir = confine(p);
      return listing(fs.readdirSync(dir, { withFileTypes: true })
        .map((e) => (e.isDirectory() ? e.name + '/' : e.name)));
    },
  },
  read_file: {
    run({ path: p }) {
      const file = confine(p);
      const size = fs.statSync(file).size;
      return truncated(fs.readFileSync(file).subarray(0, MAX_READ).toString('utf8'), size);
    },
  },
  read_bytes: {
    run({ path: p }) {
      const file = confine(p);
      // The stat check runs before the read: the cap must refuse a huge
      // file without first pulling it into memory.
      bytesCap(fs.statSync(file).size, p);
      return bytesPayload(fs.readFileSync(file), path.extname(file).toLowerCase());
    },
  },
  grep: {
    run({ pattern, path: p }) {
      const re = new RegExp(pattern);
      const start = confine(p);
      const source = fs.statSync(start).isDirectory() ? walk(start) : [start];
      const hits = [];
      const started = Date.now();
      let files = 0, bytes = 0, capped = '';
      for (const f of source) {
        capped = grepCap(files, bytes, Date.now() - started);
        if (capped) break;
        let text;
        try {
          const size = fs.statSync(f).size;
          files++;
          bytes += Math.min(size, MAX_READ);
          text = fs.readFileSync(f).subarray(0, MAX_READ).toString('utf8');
        } catch { continue; }
        if (text.includes('\0')) continue;
        const lines = text.split('\n');
        for (let i = 0; i < lines.length && hits.length < MAX_GREP_HITS; i++) {
          // Only the head of a long line is matched: a minified bundle on one
          // 2MB line is where a backtracking pattern turns a search into a
          // hang, and the deadline below can only be checked between lines.
          if (re.test(lines[i].slice(0, LIMITS.MAX_GREP_LINE))) {
            hits.push(`${path.relative(ROOT, f)}:${i + 1}:${lines[i].trim()}`);
          }
          if ((i & 0xff) === 0 && Date.now() - started >= LIMITS.MAX_GREP_MS) {
            capped = `${LIMITS.MAX_GREP_MS / 1000}s`;
            break;
          }
        }
        if (capped) break;
        if (hits.length >= MAX_GREP_HITS) break;
      }
      return grepResult(hits, capped);
    },
  },
};

if (WRITE) {
  TOOLS.write_file = {
    run({ path: p, content }) {
      if (typeof content !== 'string') throw new Error('content must be a string');
      const file = confine(p);
      const bytes = writeCap(Buffer.byteLength(content));
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, content);
      return `wrote ${bytes} bytes to ${p}`;
    },
  };
  TOOLS.edit_file = {
    run({ path: p, old, new: next }) {
      if (typeof old !== 'string' || typeof next !== 'string') {
        throw new Error('old and new must be strings');
      }
      const file = confine(p);
      const out = editApply(fs.readFileSync(file, 'utf8'), old, next);
      writeCap(Buffer.byteLength(out));
      fs.writeFileSync(file, out);
      return `edited ${p}`;
    },
  };
}

Object.assign(TOOLS, makeExecTools({ shell: SHELL, tmux: TMUX, agents: AGENTS,
                                    claude: CLAUDE }));

const CAPS = ['fs'];
if (WRITE) CAPS.push('write');
if (TMUX) CAPS.push('tmux');
if (SHELL) CAPS.push('shell');
if (CLAUDE) CAPS.push('claude');
if (Object.keys(AGENTS).length) CAPS.push('agent');

const engine = makeEngine({
  caps: CAPS,
  toolNames: () => Object.keys(TOOLS),
  policyFile: POLICY_FILE,
  auditFile: AUDIT_FILE,
  interactive: !DAEMON,
});
const TTY = Boolean(process.stdout.isTTY && process.stdin.isTTY);
const tui = !DAEMON && TTY ? createTui(engine, { room: ROOM, root: ROOT }) : null;

function log(line) {
  if (tui) engine.status(line);
  else console.log(line);
}

if (DAEMON) {
  log(`[bridge] daemon mode -- gated calls resolve from ${POLICY_FILE} only`);
} else if (!tui) {
  engine.on((ev) => {
    if (ev.t === 'ask') {
      console.log(`[ask] ${ev.ask.tool}: ${ev.ask.label}`
        + ' -- no TTY attached to approve, auto-deny in 60s');
    }
  });
}

async function handleCall(ws, msg) {
  const tool = TOOLS[msg.name];
  const input = msg.input || {};
  const label = describe(msg.name, input);
  const t0 = Date.now();
  let content, isError = false, decision = 'allow';
  try {
    if (!tool) throw new Error(`unknown tool: ${msg.name}`);
    const g = await engine.gate(msg.name, patternKey(msg.name, input), label);
    decision = decisionName(g);
    if (!g.allow) {
      isError = true;
      content = decision === 'daemon-deny'
        ? `This ${msg.name} call is ${g.why}.`
        : `The human did not approve this ${msg.name} call (${g.why}).`;
    } else {
      content = await tool.run(input);
    }
  } catch (e) {
    content = String(e.message || e);
    isError = true;
  }
  engine.record({
    ts: new Date().toISOString(), tool: msg.name, label, decision,
    ms: Date.now() - t0, ok: !isError,
    ...(isError ? { err: String(content).slice(0, 200) } : {}),
  });
  if (!tui) {
    console.log(`[tool] ${msg.name}(${JSON.stringify(input)}) ${decision}`
      + `${isError ? ' -> error: ' + content : ''}`);
  }
  ws.send(JSON.stringify({ t: 'tool_result', id: msg.id, content, is_error: isError }));
}

const url = `${SERVER.replace(/\/$/, '')}/?intent=bridge&room=${encodeURIComponent(ROOM)}`;

const RETRY_MIN_MS = 1000;
const RETRY_MAX_MS = 30000;
let retryMs = RETRY_MIN_MS;
let openedAt = 0;
let flaps = 0;

function connect() {
  const ws = new WebSocket(url);
  ws.addEventListener('open', () => {
    retryMs = RETRY_MIN_MS;
    openedAt = Date.now();
    log(`[bridge] connected to ${url}`);
    log(`[bridge] serving ${ROOT} (${CAPS.join(', ')})`);
    ws.send(JSON.stringify({
      t: 'hello',
      root: path.basename(ROOT),
      write: WRITE,
      caps: CAPS,
      tools: hello(ROOT, TOOLS),
    }));
  });
  ws.addEventListener('message', (e) => {
    let msg;
    try { msg = JSON.parse(typeof e.data === 'string' ? e.data : Buffer.from(e.data).toString()); } catch { return; }
    if (msg.t !== 'tool_call') return;
    handleCall(ws, msg);
  });
  ws.addEventListener('close', () => {
    const lived = openedAt ? Date.now() - openedAt : 0;
    openedAt = 0;
    if (lived && lived < 4000) flaps++;
    else if (lived) flaps = 0;
    if (flaps >= 3) {
      if (tui) tui.close();
      console.error(`[bridge] giving up: another bridge is using room #${ROOM}`);
      if (tui) process.exit(1);
      return;
    }
    const wait = retryMs + Math.floor(Math.random() * 500);
    retryMs = Math.min(retryMs * 2, RETRY_MAX_MS);
    log(`[bridge] disconnected, retrying in ${(wait / 1000).toFixed(1)}s...`);
    setTimeout(connect, wait);
  });
  ws.addEventListener('error', (e) => {
    log(`[bridge] ${e.message || e.type}`);
  });
}

connect();
