// The bridge's MCP forwarding (static/bridge-mcp.mjs) against the fake server
// in fake-mcp.mjs, over stdio and over streamable HTTP:
//
//   node --test projects/portal/tests-node/mcp.test.mjs
import test from 'node:test';
import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import path from 'node:path';
import process from 'node:process';
import { fileURLToPath } from 'node:url';
import {
  MCP_PREFIX, mcpTools, normalizeSchema, parseMcpSpec, renderContent, splitWords,
  sseReply, startMcp, toolKey,
} from '../static/bridge-mcp.mjs';
import { hello } from '../static/bridge-tools.mjs';
import { describe } from '../static/bridge-engine.mjs';

const here = path.dirname(fileURLToPath(import.meta.url));
const FAKE = path.join(here, 'fake-mcp.mjs');
const quiet = () => {};

test('splitWords honours quotes and escapes', () => {
  assert.deepEqual(splitWords(`npx -y "some mcp" it\\'s 'a b'`), ['npx', '-y', 'some mcp', "it's", 'a b']);
  assert.deepEqual(splitWords('  one   two '), ['one', 'two']);
  assert.throws(() => splitWords('"open'), /unbalanced quote/);
});

test('parseMcpSpec derives a name from the command or host, or takes one', () => {
  assert.deepEqual(parseMcpSpec('unity-explorer-mcp --port 3'), { name: 'unity-explorer', argv: ['unity-explorer-mcp', '--port', '3'] });
  assert.deepEqual(parseMcpSpec('https://explorer.local/mcp'), { name: 'explorer', url: 'https://explorer.local/mcp' });
  assert.deepEqual(parseMcpSpec('unity=npx -y some-mcp'), { name: 'unity', argv: ['npx', '-y', 'some-mcp'] });
  assert.deepEqual(parseMcpSpec('{"name":"u","url":"http://h/mcp"}'), { name: 'u', url: 'http://h/mcp' });
  assert.throws(() => parseMcpSpec(''), /needs a command line/);
  assert.throws(() => parseMcpSpec('x'.repeat(40) + '=cmd'), /must be 1-32/);
  assert.deepEqual(parseMcpSpec('bad name!=cmd').argv, ['bad', 'name!=cmd'], 'not a name: a command line');
});

test('toolKey, normalizeSchema and renderContent shape what portal sees', () => {
  assert.equal(toolKey('Unity-Explorer', 'Take Screenshot!'), 'mcp_unity_explorer_take_screenshot');
  assert.equal(normalizeSchema({ type: 'object' }).additionalProperties, true);
  assert.equal(normalizeSchema({ properties: { a: { type: 'string' } } }).additionalProperties, undefined);
  assert.equal(renderContent({ content: [{ type: 'text', text: 'a' }, { type: 'image', data: 'AAAA', mimeType: 'image/png' }] }),
               'a\n[image image/png 3 bytes -- not shown]');
  assert.equal(renderContent({ structuredContent: { x: 1 } }), '{"x":1}');
  assert.equal(renderContent({}), '(empty result)');
  assert.deepEqual(sseReply('event: message\ndata: {"id":2,"result":1}\n\ndata: {"id":3}\n\n', 3), { id: 3 });
});

test('a stdio server is started, listed across pages, forwarded and gated by name', async () => {
  const clients = await startMcp([`fake=${process.execPath} ${FAKE}`], quiet);
  try {
    assert.equal(clients[0].server.name, 'fake-mcp');
    assert.deepEqual(clients[0].tools.map((t) => t.name), ['echo', 'fail', 'Open-Ended']);
    const tools = mcpTools(clients, quiet);
    assert.deepEqual(Object.keys(tools), ['mcp_fake_echo', 'mcp_fake_fail', 'mcp_fake_open_ended']);
    assert.ok(Object.keys(tools).every((k) => k.startsWith(MCP_PREFIX)));
    const advertised = hello('/tmp', { read_file: { run() {} }, ...tools });
    assert.deepEqual(advertised.map((t) => t.name), ['read_file', 'mcp_fake_echo', 'mcp_fake_fail', 'mcp_fake_open_ended']);
    assert.equal(advertised[1].description, '[fake] Echo text back');
    assert.deepEqual(advertised[1].input_schema.required, ['text']);
    assert.equal(advertised[3].input_schema.additionalProperties, true);
    assert.equal(await tools.mcp_fake_echo.run({ text: 'hi' }), 'echo: hi');
    await assert.rejects(tools.mcp_fake_fail.run({}), /boom/);
    assert.match(await tools.mcp_fake_open_ended.run({ any: 1 }), /^\{"any":1\}\n\[image image\/png/);
    assert.equal(describe('mcp_fake_echo', { text: 'hi' }), 'mcp_fake_echo {"text":"hi"}');
  } finally {
    for (const c of clients) c.close();
  }
});

test('two servers cannot share a name; a dead command is a clear error', async () => {
  await assert.rejects(startMcp([`a=${process.execPath} ${FAKE}`, `a=${process.execPath} ${FAKE}`], quiet), /given twice/);
  await assert.rejects(startMcp(['nope=/nonexistent/mcp-server'], quiet), /--mcp nope: cannot start/);
});

async function httpFake(...flags) {
  const child = spawn(process.execPath, [FAKE, '--http', ...flags], { stdio: ['ignore', 'pipe', 'inherit'] });
  const port = await new Promise((resolve, reject) => {
    child.stdout.setEncoding('utf8');
    child.stdout.on('data', (d) => { const m = /PORT (\d+)/.exec(d); if (m) resolve(Number(m[1])); });
    child.on('exit', () => reject(new Error('fake exited')));
  });
  return { child, url: `http://127.0.0.1:${port}/mcp` };
}

for (const flags of [[], ['--sse']]) {
  test(`a streamable-HTTP server${flags.length ? ' answering as SSE' : ''} keeps its session and forwards calls`, async () => {
    const { child, url } = await httpFake(...flags);
    try {
      const clients = await startMcp([`web=${url}`], quiet);
      assert.deepEqual(clients[0].tools.map((t) => t.name), ['echo', 'fail', 'Open-Ended']);
      const tools = mcpTools(clients, quiet);
      assert.equal(await tools.mcp_web_echo.run({ text: 'over http' }), 'echo: over http');
      await assert.rejects(tools.mcp_web_fail.run({}), /boom/);
    } finally {
      child.kill();
    }
  });
}
