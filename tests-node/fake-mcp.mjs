// A tiny MCP server for the bridge tests: three tools over stdio, or over
// streamable HTTP with --http (prints "PORT <n>" once listening; --sse answers
// in event-stream form). Not a fixture of any real server.
import http from 'node:http';
import process from 'node:process';

const TOOLS = [
  { name: 'echo', description: 'Echo text back', inputSchema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'] } },
  { name: 'fail', description: 'Always fails', inputSchema: { type: 'object', properties: {} } },
  { name: 'Open-Ended', description: 'Takes anything', inputSchema: { type: 'object' } },
];

function handle(msg) {
  if (msg.id === undefined) return null; // notification
  const reply = (result) => ({ jsonrpc: '2.0', id: msg.id, result });
  switch (msg.method) {
    case 'initialize':
      return reply({ protocolVersion: msg.params.protocolVersion, capabilities: { tools: {} },
                     serverInfo: { name: 'fake-mcp', version: '0' } });
    case 'tools/list':
      return msg.params && msg.params.cursor
        ? reply({ tools: TOOLS.slice(2) })
        : reply({ tools: TOOLS.slice(0, 2), nextCursor: 'more' });
    case 'tools/call': {
      const { name, arguments: a = {} } = msg.params;
      if (name === 'echo') return reply({ content: [{ type: 'text', text: `echo: ${a.text}` }] });
      if (name === 'fail') return reply({ isError: true, content: [{ type: 'text', text: 'boom' }] });
      if (name === 'Open-Ended') return reply({ content: [{ type: 'text', text: JSON.stringify(a) }, { type: 'image', data: 'AAAA', mimeType: 'image/png' }] });
      return { jsonrpc: '2.0', id: msg.id, error: { code: -32602, message: `unknown tool ${name}` } };
    }
    default:
      return { jsonrpc: '2.0', id: msg.id, error: { code: -32601, message: `no such method ${msg.method}` } };
  }
}

if (process.argv.includes('--http')) {
  const sse = process.argv.includes('--sse');
  const server = http.createServer((req, res) => {
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      let msg;
      try { msg = JSON.parse(body); } catch { res.writeHead(400); res.end(); return; }
      if (msg.method === 'initialize') res.setHeader('mcp-session-id', 'sess-1');
      else if (req.headers['mcp-session-id'] !== 'sess-1') { res.writeHead(404); res.end('no session'); return; }
      const out = handle(msg);
      if (!out) { res.writeHead(202); res.end(); return; }
      if (sse) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.end(`event: message\ndata: ${JSON.stringify(out)}\n\n`);
      } else {
        res.writeHead(200, { 'content-type': 'application/json' });
        res.end(JSON.stringify(out));
      }
    });
  });
  server.listen(0, '127.0.0.1', () => { process.stdout.write(`PORT ${server.address().port}\n`); });
} else {
  let buf = '';
  process.stdin.setEncoding('utf8');
  process.stdin.on('data', (chunk) => {
    buf += chunk;
    let nl;
    while ((nl = buf.indexOf('\n')) >= 0) {
      const line = buf.slice(0, nl); buf = buf.slice(nl + 1);
      if (!line.trim()) continue;
      const out = handle(JSON.parse(line));
      if (out) process.stdout.write(JSON.stringify(out) + '\n');
    }
  });
  process.stdin.on('end', () => process.exit(0));
}
