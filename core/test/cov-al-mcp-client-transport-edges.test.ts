// McpClient transport edge arms over a fake WebSocket and a hand-made in-process
// transport. No subprocess, no socket.
import { it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { McpClient, MCP_WS_OPEN, type McpWebSocketLike } from '../src/mcp/client';
import type { InProcessTransport } from '../src/mcp/in-process-transport';

const delay = (ms = 5) => new Promise((r) => setTimeout(r, ms));
const INIT_RESULT = { serverInfo: { name: 't', version: '1' }, capabilities: { tools: {} }, protocolVersion: '2025-06-18' };
const live: McpClient[] = [];
afterEach(() => { for (const c of live.splice(0)) { try { c.disconnect(); } catch { /* noop */ } } });

class FakeWs implements McpWebSocketLike {
  readyState = 0;
  sent: string[] = [];
  throwOnClose = false;
  private ls = new Map<string, Set<(ev: unknown) => void>>();
  addEventListener(t: string, l: (ev: unknown) => void): void { if (!this.ls.has(t)) this.ls.set(t, new Set()); this.ls.get(t)!.add(l); }
  removeEventListener(t: string, l: (ev: unknown) => void): void { this.ls.get(t)?.delete(l); }
  fire(t: string, ev?: unknown): void { for (const l of [...(this.ls.get(t) ?? [])]) l(ev); }
  send(d: string): void { this.sent.push(d); }
  close(): void { if (this.throwOnClose) throw new Error('close failed'); this.readyState = 3; }
  initId(): unknown { return this.sent.map((s) => JSON.parse(s)).find((m) => m.method === 'initialize')?.id; }
}

it('ws: an already-open socket, a non-string batch frame, a ping reply, and a close that throws', async () => {
  const fake = new FakeWs();
  fake.readyState = MCP_WS_OPEN;
  const client = new McpClient({ command: '', webSocketFactory: () => fake });
  live.push(client);
  client.on('error', () => {});
  const p = client.connectWebSocket('ws://127.0.0.1:9/mcp');
  await delay();
  const frame = JSON.stringify([{ jsonrpc: '2.0', id: fake.initId(), result: INIT_RESULT }]);
  fake.fire('message', { data: Buffer.from(frame) });
  await p;
  assert.equal(client.state, 'ready');
  fake.fire('message', { data: JSON.stringify({ jsonrpc: '2.0', id: 'srv-1', method: 'ping' }) });
  assert.ok(fake.sent.some((s) => JSON.parse(s).id === 'srv-1'));
  fake.readyState = 0;
  fake.fire('message', { data: JSON.stringify({ jsonrpc: '2.0', id: 'srv-2', method: 'ping' }) });
  assert.ok(!fake.sent.some((s) => JSON.parse(s).id === 'srv-2'));
  fake.throwOnClose = true;
  client.disconnect();
  assert.equal(client.state, 'disconnected');
});

it('ws: a failed initialize puts the client in error', async () => {
  const fake = new FakeWs();
  const client = new McpClient({ command: '', webSocketFactory: () => fake });
  live.push(client);
  client.on('error', () => {});
  const p = client.connectWebSocket('ws://127.0.0.1:9/mcp');
  await delay();
  fake.readyState = MCP_WS_OPEN;
  fake.fire('open');
  await delay();
  fake.fire('message', { data: JSON.stringify({ jsonrpc: '2.0', id: fake.initId(), error: { code: -32603, message: 'nope' } }) });
  await assert.rejects(p, /nope/);
  // The failure tears the socket down (disconnect after marking the error).
  assert.equal(client.state, 'disconnected');
});

it('setHeaders and the HTTP stream buffer seam accept input', () => {
  const client = new McpClient({ command: '' });
  client.setHeaders({ 'X-Test': '1' });
  (client as unknown as { processHttpStreamBuffer(b: string): void }).processHttpStreamBuffer(undefined as unknown as string);
  assert.equal(client.state, 'disconnected');
});

it('in-process: transport errors surface on stderr, a closed transport refuses writes, close is handled once', async () => {
  let closed = false;
  const transport: InProcessTransport = {
    get closed() { return closed; },
    start: async () => {},
    send: async (raw) => {
      const msg = raw as { id?: unknown; method?: string };
      if (msg.method === 'initialize') queueMicrotask(() => transport.onmessage?.({ jsonrpc: '2.0', id: msg.id, result: INIT_RESULT }));
    },
    close: async () => { closed = true; },
  };
  const client = new McpClient({ command: '' });
  live.push(client);
  client.on('error', () => {});
  const stderr: string[] = [];
  client.on('stderr', (s: string) => stderr.push(s));
  let closes = 0;
  client.on('close', () => { closes++; });
  await client.connectInProcess(transport);
  assert.equal(client.state, 'ready');
  await client.connectInProcess(transport);
  transport.onerror?.(new Error('delivery failed'));
  assert.ok(stderr.some((s) => s.includes('delivery failed')));
  closed = true;
  await assert.rejects(client.notify('notifications/x'), /in-process transport is closed/);
  const onclose = transport.onclose!;
  onclose();
  onclose();
  assert.equal(closes, 1);
});

import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
it('stdio: a response split across chunks without a newline is reassembled', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-mcp-stdio-'));
  const script = path.join(dir, 'server.cjs');
  fs.writeFileSync(script, `
let buf = '';
process.stdin.on('data', (c) => {
  buf += c;
  let i;
  while ((i = buf.indexOf('\\n')) >= 0) {
    const line = buf.slice(0, i); buf = buf.slice(i + 1);
    const msg = JSON.parse(line);
    if (msg.method === 'initialize') {
      const out = JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: ${JSON.stringify(INIT_RESULT)} });
      process.stdout.write(out.slice(0, 10));
      setTimeout(() => process.stdout.write(out.slice(10) + '\\n'), 30);
    }
  }
});
`);
  const client = new McpClient({ command: process.execPath, args: [script] });
  live.push(client);
  client.on('error', () => {});
  try {
    await client.connect();
    assert.equal(client.state, 'ready');
  } finally {
    client.disconnect();
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
