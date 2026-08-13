#!/usr/bin/env node
// Console bridge for the portal agent chat (talk.html).
//
// Run this from a project directory to give the agent read access to its
// files. Tool calls arrive over WebSocket from server.py and execute here --
// the server never sees your filesystem, only tool results.
//
//   node connect.mjs --server ws://localhost:8080 --room default --root .
//   node connect.mjs --allow-write        # also expose write_file
//
// Every path is resolved and confined to --root; symlinks and `..` that
// escape it are rejected. write_file is off unless --allow-write is passed.
import fs from 'node:fs';
import path from 'node:path';
import process from 'node:process';
import WebSocket from 'ws';

function arg(name, fallback) {
  const i = process.argv.indexOf(`--${name}`);
  return i >= 0 && process.argv[i + 1] ? process.argv[i + 1] : fallback;
}
const SERVER = arg('server', 'ws://127.0.0.1:8080');
const ROOM = arg('room', 'default');
const ROOT = fs.realpathSync(path.resolve(arg('root', '.')));
const ALLOW_WRITE = process.argv.includes('--allow-write');

const MAX_READ = 256 * 1024;   // bytes per read_file
const MAX_GREP_HITS = 100;
const MAX_LIST = 500;
const SKIP_DIRS = new Set(['.git', 'node_modules', '__pycache__', '.venv']);

// Resolve a tool-supplied path inside ROOT or throw. realpath the deepest
// existing ancestor so symlink escapes are caught too.
function confine(p) {
  const abs = path.resolve(ROOT, p || '.');
  let probe = abs;
  while (!fs.existsSync(probe)) probe = path.dirname(probe);
  const real = fs.realpathSync(probe) + abs.slice(probe.length);
  if (real !== ROOT && !real.startsWith(ROOT + path.sep)) {
    throw new Error(`path escapes --root: ${p}`);
  }
  return real;
}

function* walk(dir, depth = 12) {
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
    description: 'List files and directories at a path (relative to the connected project root).',
    input_schema: {
      type: 'object',
      properties: { path: { type: 'string', description: 'Directory to list; defaults to the root.' } },
      required: [],
    },
    run({ path: p }) {
      const dir = confine(p);
      const entries = fs.readdirSync(dir, { withFileTypes: true }).slice(0, MAX_LIST)
        .map((e) => (e.isDirectory() ? e.name + '/' : e.name));
      return entries.join('\n') || '(empty)';
    },
  },
  read_file: {
    description: 'Read a text file (up to 256KB). Path is relative to the project root.',
    input_schema: {
      type: 'object',
      properties: { path: { type: 'string' } },
      required: ['path'],
    },
    run({ path: p }) {
      const file = confine(p);
      const size = fs.statSync(file).size;
      const text = fs.readFileSync(file).subarray(0, MAX_READ).toString('utf8');
      return size > MAX_READ ? text + `\n...(truncated, ${size} bytes total)` : text;
    },
  },
  grep: {
    description: 'Search file contents with a JavaScript regular expression. Returns matching lines as path:line:text.',
    input_schema: {
      type: 'object',
      properties: {
        pattern: { type: 'string', description: 'Regular expression to search for.' },
        path: { type: 'string', description: 'File or directory to search; defaults to the root.' },
      },
      required: ['pattern'],
    },
    run({ pattern, path: p }) {
      const re = new RegExp(pattern);
      const start = confine(p);
      const files = fs.statSync(start).isDirectory() ? [...walk(start)] : [start];
      const hits = [];
      for (const f of files) {
        let text;
        try { text = fs.readFileSync(f, 'utf8'); } catch { continue; }
        if (text.includes('\0')) continue; // binary
        const lines = text.split('\n');
        for (let i = 0; i < lines.length && hits.length < MAX_GREP_HITS; i++) {
          if (re.test(lines[i])) hits.push(`${path.relative(ROOT, f)}:${i + 1}:${lines[i].trim()}`);
        }
        if (hits.length >= MAX_GREP_HITS) break;
      }
      return hits.join('\n') || '(no matches)';
    },
  },
  ...(ALLOW_WRITE ? {
    write_file: {
      description: 'Write a text file (create or overwrite). Path is relative to the project root.',
      input_schema: {
        type: 'object',
        properties: { path: { type: 'string' }, content: { type: 'string' } },
        required: ['path', 'content'],
      },
      run({ path: p, content }) {
        const file = confine(p);
        fs.mkdirSync(path.dirname(file), { recursive: true });
        fs.writeFileSync(file, content);
        return `wrote ${Buffer.byteLength(content)} bytes to ${path.relative(ROOT, file)}`;
      },
    },
  } : {}),
};

const url = `${SERVER.replace(/\/$/, '')}/?intent=bridge&room=${encodeURIComponent(ROOM)}`;

function connect() {
  const ws = new WebSocket(url);
  ws.on('open', () => {
    console.log(`[bridge] connected to ${url}`);
    console.log(`[bridge] serving ${ROOT} (${ALLOW_WRITE ? 'read/write' : 'read-only'})`);
    ws.send(JSON.stringify({
      t: 'hello',
      tools: Object.entries(TOOLS).map(([name, t]) => ({
        name, description: t.description, input_schema: t.input_schema,
      })),
    }));
  });
  ws.on('message', (data) => {
    let msg;
    try { msg = JSON.parse(data.toString()); } catch { return; }
    if (msg.t !== 'tool_call') return;
    const tool = TOOLS[msg.name];
    let content, isError = false;
    try {
      if (!tool) throw new Error(`unknown tool: ${msg.name}`);
      content = tool.run(msg.input || {});
    } catch (e) {
      content = String(e.message || e);
      isError = true;
    }
    console.log(`[tool] ${msg.name}(${JSON.stringify(msg.input || {})})${isError ? ' -> error: ' + content : ''}`);
    ws.send(JSON.stringify({ t: 'tool_result', id: msg.id, content, is_error: isError }));
  });
  ws.on('close', () => {
    console.log('[bridge] disconnected, retrying in 2s...');
    setTimeout(connect, 2000);
  });
  ws.on('error', (e) => {
    console.log(`[bridge] ${e.message}`);
  });
}

connect();
