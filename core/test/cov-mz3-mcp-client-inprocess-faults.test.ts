/**
 * McpClient over an in-process transport whose send/close reject, a URL
 * elicitation loop aborted between two elicitations, and revokeAuth with an
 * OAuth provider that has no invalidateCredentials.
 *
 * ESM-SAFE: a hand-built in-memory transport pair, a real McpClient, no spawn/network.
 */
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';
import type { InProcessTransport } from '../src/mcp/in-process-transport';

after(() => { setTimeout(() => process.exit(0), 200); });

type End = InProcessTransport & { peer?: End; _closed: boolean; failSendAfterInit?: boolean; failClose?: boolean; initDone?: boolean };

function pair(): [End, End] {
  const mk = (): End => ({
    _closed: false,
    get closed() { return this._closed; },
    async start() { /* no handshake */ },
    async send(m: unknown) {
      if (this._closed) throw new Error('closed');
      const isInitialized = (m as { method?: string }).method === 'notifications/initialized';
      if (this.failSendAfterInit && this.initDone) throw new Error('delivery fault');
      if (isInitialized) this.initDone = true;
      const p = this.peer!;
      queueMicrotask(() => p.onmessage?.(m));
    },
    async close() {
      if (this.failClose) throw new Error('close fault');
      if (this._closed) return;
      this._closed = true;
      this.onclose?.();
      void this.peer!.close();
    },
  });
  const a = mk();
  const b = mk();
  a.peer = b;
  b.peer = a;
  return [a, b];
}

function serve(serverEnd: End, onCall?: (msg: Record<string, unknown>) => void): void {
  serverEnd.onmessage = (raw) => {
    const msg = raw as Record<string, unknown>;
    if (msg.method === 'initialize') {
      void serverEnd.send({
        jsonrpc: '2.0', id: msg.id,
        result: { protocolVersion: '2025-06-18', serverInfo: { name: 'inproc', version: '1.0.0' }, capabilities: { tools: {} }, instructions: 42 },
      });
    } else if (msg.method === 'tools/call') {
      onCall?.(msg);
    }
  };
}

describe('McpClient in-process faults', () => {
  it('a rejected send and a rejected close are swallowed', async () => {
    const [clientEnd, serverEnd] = pair();
    serve(serverEnd);
    const client = new McpClient({ name: 'inproc', command: '' } as never);
    client.on('error', () => {});
    await client.connectInProcess(clientEnd);
    assert.equal(client.instructions, null);
    clientEnd.failSendAfterInit = true;
    const pending = client.callTool('t', {}, { timeoutMs: 50 }).catch((e: Error) => e);
    clientEnd.failClose = true;
    client.disconnect();
    const err = await pending;
    assert.ok(err instanceof Error);
    await new Promise((r) => setTimeout(r, 10));
  });

  it('aborting between two URL elicitations ends the call', async () => {
    const [clientEnd, serverEnd] = pair();
    serve(serverEnd, (msg) => {
      const el = (id: string) => ({ mode: 'url', url: `https://example.invalid/${id}`, elicitationId: id, message: `open ${id}` });
      void serverEnd.send({ jsonrpc: '2.0', id: msg.id, error: { code: -32042, message: 'needs url', data: { elicitations: [el('a'), el('b')] } } });
    });
    const client = new McpClient({ name: 'inproc', command: '' } as never);
    client.on('error', () => {});
    await client.connectInProcess(clientEnd);
    const ac = new AbortController();
    const seen: string[] = [];
    client.onElicitation = async (req) => { seen.push(String(req.elicitationId)); ac.abort(); return { action: 'accept' } as never; };
    try {
      await assert.rejects(client.callTool('t', {}, { signal: ac.signal }), /MCP tool call aborted/);
      assert.deepEqual(seen, ['a']);
    } finally {
      client.disconnect();
    }
  });

  it('revokeAuth with a provider lacking invalidateCredentials only revokes', async () => {
    let revoked = 0;
    const client = new McpClient({ name: 'o', command: '', oauth: { revoke: async () => { revoked++; } } } as never);
    await client.revokeAuth();
    assert.equal(revoked, 1);
  });
});
