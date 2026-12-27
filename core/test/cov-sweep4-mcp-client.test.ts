/**
 * McpClient: server instructions over the SSE handshake, a failed keep-alive ping,
 * and a GET stream that fails to open — neither failure may escape as an
 * unhandled rejection or tear the session down.
 */
import { describe, it, after, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as http from 'node:http';
import { McpClient } from '../src/mcp/client';

after(() => { setTimeout(() => process.exit(0), 200); });

const delay = (ms: number) => new Promise((r) => setTimeout(r, ms));
const servers: http.Server[] = [];
const streams: http.ServerResponse[] = [];
let client: McpClient | undefined;

afterEach(async () => {
  for (const s of streams) { try { s.end(); } catch { /* closed */ } }
  streams.length = 0;
  client?.disconnect();
  client = undefined;
  for (const s of servers.splice(0)) await new Promise<void>((r) => s.close(() => r()));
});

async function serve(handler: http.RequestListener): Promise<number> {
  const server = http.createServer(handler);
  servers.push(server);
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
  return (server.address() as { port: number }).port;
}

function jsonRpcServer(onPing: 'error' | 'ok'): http.RequestListener {
  return (req, res) => {
    if (req.method === 'GET') {
      res.writeHead(200, { 'Content-Type': 'text/event-stream' });
      res.flushHeaders();
      streams.push(res);
      return;
    }
    let body = '';
    req.on('data', (c) => { body += c; });
    req.on('end', () => {
      const msg = body ? JSON.parse(body) : {};
      if (msg.method === 'initialize') {
        res.writeHead(200, { 'Content-Type': 'application/json', 'Mcp-Session-Id': 's-1' });
        res.end(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-06-18', serverInfo: { name: 'z', version: '1' }, capabilities: {}, instructions: 'use the tools' } }));
        return;
      }
      if (typeof msg.method === 'string' && msg.method.startsWith('notifications/')) { res.writeHead(202); res.end(); return; }
      res.writeHead(200, { 'Content-Type': 'application/json' });
      if (msg.method === 'ping' && onPing === 'error') {
        res.end(JSON.stringify({ jsonrpc: '2.0', id: msg.id, error: { code: -32603, message: 'ping refused' } }));
      } else {
        res.end(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: {} }));
      }
    });
  };
}

describe('McpClient edge paths', () => {
  it('keeps the instructions a server returns from the SSE handshake', async () => {
    const port = await serve(jsonRpcServer('ok'));
    client = new McpClient({ command: '', requestTimeout: 2000, connectTimeout: 2000 });
    await client.connectSSE(`http://127.0.0.1:${port}/`);
    assert.equal(client.instructions, 'use the tools');
  });

  it('swallows a failed keep-alive ping and stays ready', async () => {
    const port = await serve(jsonRpcServer('error'));
    client = new McpClient({ command: '', requestTimeout: 2000, connectTimeout: 2000, httpStreamLivenessTimeout: 5000, httpStreamKeepaliveInterval: 30 });
    let keepalives = 0;
    client.on('http-stream-keepalive', () => { keepalives++; });
    await client.connectHTTP(`http://127.0.0.1:${port}/`);
    await delay(150);
    assert.ok(keepalives >= 1);
    assert.equal(client.state, 'ready');
  });

  it('swallows a GET stream that fails to open', async () => {
    const port = await serve(jsonRpcServer('ok'));
    client = new McpClient({ command: '', requestTimeout: 2000, connectTimeout: 2000, httpStreamLivenessTimeout: 5000, httpStreamKeepaliveInterval: 60000 });
    const opened = mock.method((client as unknown as { httpGetStream: { open(): Promise<void> } }).httpGetStream, 'open', async () => { throw new Error('stream refused'); });
    await client.connectHTTP(`http://127.0.0.1:${port}/`);
    await delay(20);
    assert.equal(opened.mock.callCount() >= 1, true);
    assert.equal(client.state, 'ready');
  });
});
