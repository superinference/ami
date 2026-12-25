/**
 * McpClient over a hand-built in-process transport: server instructions from
 * initialize, an in-flight server elicitation aborted by disconnect, a reply
 * whose synchronous send throws, and replies after the transport closed.
 *
 * ESM-safe: in-memory transport pair, no spawn or network.
 */
import { describe, it } from 'node:test';
import * as http from 'node:http';
import type { AddressInfo } from 'node:net';
import * as assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';
import type { InProcessTransport } from '../src/mcp/in-process-transport';

type End = InProcessTransport & { peer?: End; _closed: boolean; throwOnSend?: boolean };

function pair(): [End, End] {
  const mk = (): End => ({
    _closed: false,
    get closed() { return this._closed; },
    async start() {},
    send(m: unknown) {
      if (this.throwOnSend) throw new Error('send failed');
      if (this._closed) return Promise.reject(new Error('closed'));
      const p = this.peer!;
      queueMicrotask(() => p.onmessage?.(m));
      return Promise.resolve();
    },
    async close() {
      if (this._closed) return;
      this._closed = true;
      this.onclose?.();
      void this.peer!.close();
    },
  } as End);
  const a = mk();
  const b = mk();
  a.peer = b;
  b.peer = a;
  return [a, b];
}

async function ready(onMsg?: (msg: Record<string, unknown>, srv: End) => void) {
  const [clientEnd, serverEnd] = pair();
  serverEnd.onmessage = (raw) => {
    const msg = raw as Record<string, unknown>;
    if (msg.method === 'initialize') {
      void serverEnd.send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-06-18', serverInfo: { name: 's', version: '1' }, capabilities: {}, instructions: 'use the tools' } });
    }
    onMsg?.(msg, serverEnd);
  };
  const client = new McpClient({ name: 'inproc', command: '' } as never);
  client.on('error', () => {});
  await client.connectInProcess(clientEnd);
  return { client, clientEnd, serverEnd };
}

describe('McpClient in-process gaps', () => {
  it('keeps the server instructions from initialize', async () => {
    const { client } = await ready();
    try {
      assert.equal(client.instructions, 'use the tools');
    } finally { client.disconnect(); }
  });

  it('disconnect aborts an in-flight server elicitation', async () => {
    const { client, serverEnd } = await ready();
    let seenSignal: AbortSignal | undefined;
    let started!: () => void;
    const begun = new Promise<void>((r) => { started = r; });
    client.onElicitation = (req) => { seenSignal = req.signal; started(); return new Promise(() => {}); };
    void serverEnd.send({ jsonrpc: '2.0', id: 77, method: 'elicitation/create', params: { message: 'm', requestedSchema: {} } });
    await begun;
    client.disconnect();
    assert.equal(seenSignal?.aborted, true);
  });

  it('a reply whose send throws synchronously is dropped', async () => {
    const { client, clientEnd } = await ready();
    try {
      clientEnd.throwOnSend = true;
      (client as unknown as { respondToServerRequest: (id: number, p: unknown) => void }).respondToServerRequest(5, { result: {} });
      clientEnd.throwOnSend = false;
      assert.equal(client.state, 'ready');
    } finally { client.disconnect(); }
  });

  it('a reply after the transport closed is a no-op', async () => {
    const { client, clientEnd } = await ready();
    clientEnd._closed = true;
    (client as unknown as { respondToServerRequest: (id: number, p: unknown) => void }).respondToServerRequest(6, { result: {} });
    (client as unknown as { postServerResponse: (id: number, p: unknown) => void }).postServerResponse(6, { result: {} });
    client.disconnect();
    assert.equal(client.state, 'disconnected');
  });
});

describe('McpClient HTTP initialize', () => {
  it('keeps the server instructions from an HTTP initialize', async () => {
    const server = http.createServer((req, res) => {
      if (req.method !== 'POST') { res.writeHead(405); res.end(); return; }
      let body = '';
      req.on('data', (c) => { body += c; });
      req.on('end', () => {
        const msg = JSON.parse(body);
        if (!('id' in msg)) { res.writeHead(202); res.end(); return; }
        res.writeHead(200, { 'Content-Type': 'application/json' });
        res.end(JSON.stringify({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2024-11-05', serverInfo: { name: 'h', version: '1' }, capabilities: {}, instructions: 'http hints' } }));
      });
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', () => r()));
    const port = (server.address() as AddressInfo).port;
    const client = new McpClient({ command: '', requestTimeout: 5000, connectTimeout: 5000, autoReconnect: false } as never);
    client.on('error', () => {});
    try {
      await client.connectHTTP(`http://127.0.0.1:${port}/mcp`);
      assert.equal(client.instructions, 'http hints');
    } finally {
      client.disconnect();
      server.closeAllConnections();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});
