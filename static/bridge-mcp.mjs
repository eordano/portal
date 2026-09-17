// MCP forwarding for the console bridge: `--mcp <spec>` starts (or dials) a
// Model Context Protocol server, lists its tools once, and advertises each
// one to portal as an ask-gated bridge tool named mcp_<server>_<tool>. A call
// is forwarded as tools/call and the content blocks come back as text.
//
// Transports: stdio (a command line, newline-delimited JSON-RPC) and
// streamable HTTP (an http(s) URL; JSON or SSE responses, Mcp-Session-Id
// kept across calls). Spec forms: "cmd args...", "name=cmd args...",
// "https://host/mcp", "name=https://host/mcp", or a JSON object
// {"name", "argv"} / {"name", "url"}.
import { spawn } from 'node:child_process';
import path from 'node:path';

export const MCP_PREFIX = 'mcp_';
export const MCP_PROTOCOL = '2025-06-18';
export const MCP_CALL_MS = 300000;
export const MCP_START_MS = 30000;

export function splitWords(s) {
  const out = [];
  let cur = '', quote = null, any = false;
  for (let i = 0; i < s.length; i++) {
    const c = s[i];
    if (quote) {
      if (c === quote) quote = null;
      else if (c === '\\' && quote === '"' && i + 1 < s.length) cur += s[++i];
      else cur += c;
    } else if (c === '"' || c === "'") { quote = c; any = true; }
    else if (c === '\\' && i + 1 < s.length) { cur += s[++i]; any = true; }
    else if (/\s/.test(c)) { if (cur || any) { out.push(cur); cur = ''; any = false; } }
    else { cur += c; any = true; }
  }
  if (quote) throw new Error('unbalanced quote in --mcp command');
  if (cur || any) out.push(cur);
  return out;
}

const NAME = /^[A-Za-z0-9][A-Za-z0-9_.-]{0,31}$/;

export function parseMcpSpec(spec) {
  const s = String(spec ?? '').trim();
  if (!s) throw new Error('--mcp needs a command line or an http(s) URL');
  if (s.startsWith('{')) {
    const o = JSON.parse(s);
    if (o.url) return { name: checkName(o.name || hostName(o.url)), url: String(o.url) };
    if (Array.isArray(o.argv) && o.argv.length && o.argv.every((a) => typeof a === 'string')) {
      return { name: checkName(o.name || cmdName(o.argv[0])), argv: o.argv };
    }
    throw new Error('--mcp JSON needs "url" or a non-empty string "argv"');
  }
  let name = null, rest = s;
  const m = /^([A-Za-z0-9][A-Za-z0-9_.-]*)=(.+)$/s.exec(s);
  if (m) { name = m[1]; rest = m[2].trim(); }
  if (/^https?:\/\//i.test(rest)) return { name: checkName(name || hostName(rest)), url: rest };
  const argv = splitWords(rest);
  if (!argv.length) throw new Error('--mcp needs a command line or an http(s) URL');
  return { name: checkName(name || cmdName(argv[0])), argv };
}

function hostName(url) {
  try { return new URL(url).hostname.split('.')[0] || 'mcp'; } catch { return 'mcp'; }
}
function cmdName(cmd) {
  return path.basename(cmd).replace(/\.[^.]+$/, '').replace(/-?mcp-?(server)?$/i, '') || 'mcp';
}
function checkName(name) {
  const n = String(name);
  if (!NAME.test(n)) throw new Error(`--mcp server name ${JSON.stringify(n)} must be 1-32 of letters, digits, _ . -`);
  return n;
}

export function toolKey(server, tool) {
  const clean = (x) => String(x).toLowerCase().replace(/[^a-z0-9_]+/g, '_').replace(/^_+|_+$/g, '');
  return `${MCP_PREFIX}${clean(server)}_${clean(tool)}`.slice(0, 64);
}

// Portal validates every call against the advertised schema and treats an
// undeclared key as an error, so a tool that declares no properties is
// marked open rather than made uncallable.
export function normalizeSchema(schema) {
  const s = schema && typeof schema === 'object' ? { ...schema } : {};
  s.type = 'object';
  if (!s.properties || typeof s.properties !== 'object') s.properties = {};
  if (!Object.keys(s.properties).length && s.additionalProperties === undefined) {
    s.additionalProperties = true;
  }
  return s;
}

export function renderContent(result) {
  const parts = [];
  for (const c of (result && result.content) || []) {
    if (!c || typeof c !== 'object') continue;
    if (c.type === 'text') parts.push(String(c.text ?? ''));
    else if (c.type === 'image' || c.type === 'audio') {
      parts.push(`[${c.type} ${c.mimeType || ''} ${Math.round(String(c.data || '').length * 3 / 4)} bytes -- not shown]`);
    } else if (c.type === 'resource') {
      parts.push(c.resource && c.resource.text != null
        ? String(c.resource.text) : `[resource ${(c.resource || {}).uri || ''}]`);
    } else if (c.type === 'resource_link') parts.push(`[resource ${c.uri || ''} ${c.name || ''}]`.trim());
    else parts.push(JSON.stringify(c));
  }
  if (!parts.length && result && result.structuredContent !== undefined) {
    parts.push(JSON.stringify(result.structuredContent));
  }
  return parts.join('\n') || '(empty result)';
}

class StdioTransport {
  constructor(argv, log) {
    this.pending = new Map();
    this.log = log;
    this.child = spawn(argv[0], argv.slice(1), { stdio: ['pipe', 'pipe', 'pipe'] });
    this.exited = null;
    let buf = '';
    this.child.stdout.setEncoding('utf8');
    this.child.stdout.on('data', (chunk) => {
      buf += chunk;
      let nl;
      while ((nl = buf.indexOf('\n')) >= 0) {
        const line = buf.slice(0, nl).trim();
        buf = buf.slice(nl + 1);
        if (!line) continue;
        let msg;
        try { msg = JSON.parse(line); } catch { this.log(`[mcp] non-JSON line: ${line.slice(0, 120)}`); continue; }
        this.deliver(msg);
      }
    });
    this.child.stderr.setEncoding('utf8');
    this.child.stderr.on('data', (t) => { for (const l of String(t).split('\n')) if (l.trim()) this.log(`[mcp:${argv[0]}] ${l}`); });
    this.child.on('error', (e) => this.fail(`cannot start ${argv[0]}: ${e.message}`));
    this.child.on('exit', (code, sig) => this.fail(`${argv[0]} exited (${sig || code})`));
  }
  deliver(msg) {
    if (msg && msg.id !== undefined && this.pending.has(msg.id)) {
      const { resolve, reject, timer } = this.pending.get(msg.id);
      this.pending.delete(msg.id);
      clearTimeout(timer);
      if (msg.error) reject(new Error(`${msg.error.message || 'error'}${msg.error.code != null ? ` (${msg.error.code})` : ''}`));
      else resolve(msg.result);
    }
  }
  fail(why) {
    this.exited = why;
    for (const [id, p] of this.pending) { clearTimeout(p.timer); p.reject(new Error(why)); this.pending.delete(id); }
  }
  request(msg, timeoutMs) {
    if (this.exited) return Promise.reject(new Error(this.exited));
    return new Promise((resolve, reject) => {
      const timer = setTimeout(() => {
        this.pending.delete(msg.id);
        reject(new Error(`${msg.method} timed out after ${Math.round(timeoutMs / 1000)}s`));
      }, timeoutMs);
      this.pending.set(msg.id, { resolve, reject, timer });
      this.child.stdin.write(JSON.stringify(msg) + '\n');
    });
  }
  notify(msg) { if (!this.exited) this.child.stdin.write(JSON.stringify(msg) + '\n'); }
  close() { try { this.child.kill(); } catch { /* already gone */ } }
}

class HttpTransport {
  constructor(url) { this.url = url; this.session = null; }
  headers() {
    const h = { 'content-type': 'application/json', accept: 'application/json, text/event-stream' };
    if (this.session) h['mcp-session-id'] = this.session;
    return h;
  }
  async request(msg, timeoutMs) {
    const res = await fetch(this.url, { method: 'POST', headers: this.headers(),
                                        body: JSON.stringify(msg), signal: AbortSignal.timeout(timeoutMs) });
    const sid = res.headers.get('mcp-session-id');
    if (sid) this.session = sid;
    if (!res.ok) throw new Error(`${this.url}: HTTP ${res.status} ${(await res.text()).slice(0, 200)}`);
    const ct = res.headers.get('content-type') || '';
    let reply;
    if (ct.includes('text/event-stream')) {
      reply = sseReply(await res.text(), msg.id);
      if (!reply) throw new Error(`${msg.method}: the event stream ended without a response`);
    } else {
      reply = await res.json();
    }
    if (reply.error) throw new Error(`${reply.error.message || 'error'}${reply.error.code != null ? ` (${reply.error.code})` : ''}`);
    return reply.result;
  }
  async notify(msg) {
    try {
      await fetch(this.url, { method: 'POST', headers: this.headers(), body: JSON.stringify(msg),
                              signal: AbortSignal.timeout(10000) });
    } catch { /* notifications are best effort */ }
  }
  close() {}
}

export function sseReply(text, id) {
  for (const block of text.split(/\n\n+/)) {
    const data = block.split('\n').filter((l) => l.startsWith('data:')).map((l) => l.slice(5).trim()).join('\n');
    if (!data) continue;
    try {
      const msg = JSON.parse(data);
      if (msg && msg.id === id) return msg;
    } catch { /* keep scanning */ }
  }
  return null;
}

export class McpClient {
  constructor(spec, { log = () => {} } = {}) {
    this.spec = spec;
    this.name = spec.name;
    this.log = log;
    this.seq = 0;
    this.tools = [];
    this.transport = spec.url ? new HttpTransport(spec.url) : new StdioTransport(spec.argv, log);
  }
  rpc(method, params, timeoutMs = MCP_CALL_MS) {
    return this.transport.request({ jsonrpc: '2.0', id: ++this.seq, method, params: params || {} }, timeoutMs);
  }
  async start() {
    const init = await this.rpc('initialize', {
      protocolVersion: MCP_PROTOCOL, capabilities: {},
      clientInfo: { name: 'portal-bridge', version: '1' },
    }, MCP_START_MS);
    this.server = (init && init.serverInfo) || {};
    await this.transport.notify({ jsonrpc: '2.0', method: 'notifications/initialized' });
    this.tools = [];
    let cursor;
    do {
      const page = await this.rpc('tools/list', cursor ? { cursor } : {}, MCP_START_MS);
      for (const t of (page && page.tools) || []) if (t && typeof t.name === 'string') this.tools.push(t);
      cursor = page && page.nextCursor;
    } while (cursor);
    return this;
  }
  async call(name, args, timeoutMs = MCP_CALL_MS) {
    const result = await this.rpc('tools/call', { name, arguments: args || {} }, timeoutMs);
    const text = renderContent(result);
    if (result && result.isError) throw new Error(text);
    return text;
  }
  close() { this.transport.close(); }
}

export async function startMcp(specs, log) {
  const clients = [];
  const seen = new Set();
  try {
    for (const raw of specs) {
      const spec = parseMcpSpec(raw);
      if (seen.has(spec.name)) throw new Error(`--mcp server name ${spec.name} given twice; use name=<spec> to tell them apart`);
      seen.add(spec.name);
      const client = new McpClient(spec, { log });
      clients.push(client);
      try {
        await client.start();
      } catch (e) {
        throw new Error(`--mcp ${spec.name}: ${e.message}`);
      }
      log(`[mcp] ${spec.name}: ${client.tools.length} tool(s)${client.server.name ? ` from ${client.server.name}` : ''}`);
    }
  } catch (e) {
    // One bad spec must not leave the good ones running headless.
    for (const c of clients) c.close();
    throw e;
  }
  return clients;
}

// Bridge tool runners with the descriptor hello() advertises; a name that
// collides after cleaning keeps the first tool and drops the rest, loudly.
export function mcpTools(clients, log = () => {}) {
  const tools = {};
  for (const client of clients) {
    for (const t of client.tools) {
      const key = toolKey(client.name, t.name);
      if (tools[key]) { log(`[mcp] ${client.name}/${t.name} dropped: ${key} is taken`); continue; }
      tools[key] = {
        run(input) { return client.call(t.name, input); },
        descriptor: {
          name: key,
          description: `[${client.name}] ${t.description || t.name}`.slice(0, 2000),
          input_schema: normalizeSchema(t.inputSchema),
        },
      };
    }
  }
  return tools;
}
