/**
 * mcp-client-u041-in-process.test.ts — in-process (linked) MCP transport (U041).
 *
 * Parity with the reference's services/mcp/InProcessTransport.ts + SdkControlTransport.ts:
 * two linked transports let an MCP server and client run in the SAME process with no
 * subprocess/socket. Covers transport registration and a full end-to-end round-trip
 * through a real McpClient.connectInProcess driving an in-process MCP server object
 * over a test-local linked pair.
 *
 * ESM-SAFE: pure in-memory transports + a real McpClient (no spawn, no network, no
 * source-text reads, no namespace monkeypatching).
 */

import { describe, it, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpClient, MCP_TRANSPORTS } from '../src/mcp/client';
import { type InProcessTransport } from '../src/mcp/in-process-transport';

after(() => { setTimeout(() => process.exit(0), 200); });

const liveClients: McpClient[] = [];
afterEach(() => {
  while (liveClients.length) {
    try { liveClients.pop()!.disconnect(); } catch { /* ignore */ }
  }
});
function track(c: McpClient): McpClient { liveClients.push(c); c.on('error', () => {}); return c; }

const nextTick = () => new Promise<void>((r) => setTimeout(r, 0));

/**
 * Test-local linked pair: `send()` on one end delivers to the other's `onmessage`
 * on a microtask, and closing either end closes both exactly once. The host that
 * embeds AMI supplies its own {@link InProcessTransport}; this is the minimal one.
 */
function linkedPair(): [InProcessTransport, InProcessTransport] {
  const make = (): InProcessTransport & { peer?: InProcessTransport & { _closed: boolean }; _closed: boolean } => {
    const t = {
      _closed: false,
      get closed() { return t._closed; },
      async start() {},
      async send(message: unknown) {
        if (t._closed) throw new Error('Transport is closed');
        queueMicrotask(() => { if (!t.peer!._closed) t.peer!.onmessage?.(message); });
      },
      async close() {
        if (t._closed) return;
        t._closed = true;
        t.onclose?.();
        if (!t.peer!._closed) { t.peer!._closed = true; t.peer!.onclose?.(); }
      },
    } as InProcessTransport & { peer?: InProcessTransport & { _closed: boolean }; _closed: boolean };
    return t;
  };
  const a = make();
  const b = make();
  a.peer = b;
  b.peer = a;
  return [a, b];
}

describe('in-process transport registration', () => {
  it("'inprocess' is a registered transport", () => {
    assert.ok((MCP_TRANSPORTS as readonly string[]).includes('inprocess'));
  });
});

/**
 * A minimal in-process MCP server wired to the SERVER end of a linked pair. Answers
 * initialize / tools/list / tools/call over the transport, mirroring a real server's
 * JSON-RPC responses so a McpClient can drive it with zero subprocess/socket.
 */
function startInProcessEchoServer(server: InProcessTransport): void {
  server.onmessage = (raw) => {
    const msg = raw as { id?: number; method?: string; params?: Record<string, unknown> };
    if (msg.method === 'initialize') {
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { protocolVersion: '2025-06-18', serverInfo: { name: 'inproc-echo', version: '1.0.0' }, capabilities: { tools: {} } },
      });
    } else if (msg.method === 'notifications/initialized') {
      // no reply
    } else if (msg.method === 'tools/list') {
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { tools: [{ name: 'echo', description: 'echo back', inputSchema: { type: 'object' } }] },
      });
    } else if (msg.method === 'tools/call') {
      const args = (msg.params?.arguments ?? {}) as { text?: string };
      void server.send({
        jsonrpc: '2.0',
        id: msg.id,
        result: { content: [{ type: 'text', text: `echo: ${args.text ?? ''}` }] },
      });
    }
  };
  void server.start();
}


describe('McpClient.connectInProcess — end-to-end', () => {
  it('connects, lists tools and round-trips a tool call', async () => {
    const [clientEnd, serverEnd] = linkedPair();
    startInProcessEchoServer(serverEnd);
    const client = track(new McpClient({ command: '', args: [] }));
    await client.connectInProcess(clientEnd);
    const tools = await client.listTools();
    assert.deepEqual(tools.map((t: { name: string }) => t.name), ['echo']);
    const result = await client.callTool('echo', { text: 'hi' }) as { content: Array<{ text: string }> };
    assert.equal(result.content[0].text, 'echo: hi');
  });

  it('disconnect() tears down the pair (server end sees onclose)', async () => {
    const [clientEnd, serverEnd] = linkedPair();
    startInProcessEchoServer(serverEnd);
    let serverClosed = 0;
    serverEnd.onclose = () => { serverClosed++; };
    const client = new McpClient({ command: '', args: [] });
    client.on('error', () => {});
    await client.connectInProcess(clientEnd);
    client.disconnect();
    await nextTick();
    assert.equal(serverClosed, 1);
    assert.equal(serverEnd.closed, true);
  });

  it('a peer close surfaces as the client close event', async () => {
    const [clientEnd, serverEnd] = linkedPair();
    startInProcessEchoServer(serverEnd);
    const client = track(new McpClient({ command: '', args: [] }));
    await client.connectInProcess(clientEnd);
    const closed = new Promise<void>((r) => client.once('close', () => r()));
    await serverEnd.close();
    await closed;
  });
});
