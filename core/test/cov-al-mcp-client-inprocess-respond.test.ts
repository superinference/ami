/**
 * An in-process MCP server that sends a server→client `ping` request gets its
 * reply delivered back over the same in-process transport.
 *
 * ESM-SAFE: a hand-built in-memory transport pair, a real McpClient, no spawn/network.
 */
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpClient } from '../src/mcp/client';
import type { InProcessTransport } from '../src/mcp/in-process-transport';

after(() => { setTimeout(() => process.exit(0), 200); });

function pair(): [InProcessTransport, InProcessTransport] {
  const mk = (): InProcessTransport & { peer?: InProcessTransport; _closed: boolean } => ({
    _closed: false,
    get closed() { return this._closed; },
    async start() { /* no handshake */ },
    async send(m: unknown) {
      if (this._closed) throw new Error('closed');
      const p = this.peer!;
      queueMicrotask(() => p.onmessage?.(m));
    },
    async close() {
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

describe('McpClient in-process transport — server→client request reply', () => {
  it('answers a server ping over the in-process transport', async () => {
    const [clientEnd, serverEnd] = pair();
    const received: Array<Record<string, unknown>> = [];
    let gotPingReply!: () => void;
    const pingReplied = new Promise<void>((r) => { gotPingReply = r; });
    serverEnd.onmessage = (raw) => {
      const msg = raw as Record<string, unknown>;
      received.push(msg);
      if (msg.method === 'initialize') {
        void serverEnd.send({
          jsonrpc: '2.0',
          id: msg.id,
          result: { protocolVersion: '2025-06-18', serverInfo: { name: 'inproc', version: '1.0.0' }, capabilities: {} },
        });
      } else if (msg.method === 'notifications/initialized') {
        void serverEnd.send({ jsonrpc: '2.0', id: 9001, method: 'ping' });
      } else if (msg.id === 9001 && !msg.method) {
        gotPingReply();
      }
    };
    const client = new McpClient({ name: 'inproc', command: '' } as never);
    client.on('error', () => {});
    try {
      await client.connectInProcess(clientEnd);
      await pingReplied;
      const reply = received.find((m) => m.id === 9001 && !m.method)!;
      assert.equal(reply.jsonrpc, '2.0');
      assert.ok('result' in reply);
    } finally {
      client.disconnect();
    }
    assert.equal(clientEnd.closed, true);
  });
});

const ELIC = { mode: 'url', url: 'https://auth.example.com/x', elicitationId: 'e1', message: 'sign in' };

async function readyClient(onCall?: (msg: Record<string, unknown>, srv: InProcessTransport) => void) {
  const [clientEnd, serverEnd] = pair();
  const seen: Array<Record<string, unknown>> = [];
  serverEnd.onmessage = (raw) => {
    const msg = raw as Record<string, unknown>;
    seen.push(msg);
    if (msg.method === 'initialize') {
      void serverEnd.send({ jsonrpc: '2.0', id: msg.id, result: { protocolVersion: '2025-06-18', serverInfo: { name: 's', version: '1' }, capabilities: {} } });
    } else if (msg.method === 'tools/call') {
      onCall?.(msg, serverEnd);
    }
  };
  const client = new McpClient({ name: 'inproc', command: '' } as never);
  client.on('error', () => {});
  await client.connectInProcess(clientEnd);
  return { client, seen, clientEnd };
}

describe('McpClient in-process — ready-state edges', () => {
  it('connectWebSocket / connectInProcess on a ready client are no-ops', async () => {
    const { client, clientEnd } = await readyClient();
    try {
      await client.connectWebSocket('ws://127.0.0.1:1/never');
      const [other] = pair();
      await client.connectInProcess(other);
      assert.equal(client.state, 'ready');
      assert.equal(clientEnd.closed, false);
    } finally { client.disconnect(); }
  });

  it('setRoots notifies only when the roots change while ready', async () => {
    const { client, seen } = await readyClient();
    try {
      const count = () => seen.filter((m) => m.method === 'notifications/roots/list_changed').length;
      await client.setRoots(['/a']);
      await client.setRoots(['/a']);
      await client.setRoots(['/b']);
      await new Promise((r) => setTimeout(r, 5));
      assert.equal(count(), 2);
    } finally { client.disconnect(); }
  });

  it('revokeAuth without an OAuth provider resolves', async () => {
    const { client } = await readyClient();
    try { await client.revokeAuth(); } finally { client.disconnect(); }
  });

  for (const action of ['decline', 'cancel'] as const) {
    it(`a URL elicitation the user answers with ${action} ends the tool call`, async () => {
      const { client } = await readyClient((msg, srv) => {
        void srv.send({ jsonrpc: '2.0', id: msg.id, error: { code: -32042, message: 'auth', data: { elicitations: [ELIC] } } });
      });
      client.onElicitation = async () => ({ action });
      try {
        const out = JSON.stringify(await client.callTool('t', {}));
        assert.match(out, action === 'decline' ? /declined/ : /cancelled/);
      } finally { client.disconnect(); }
    });
  }

  it('an already-aborted signal stops URL elicitation', async () => {
    const { client } = await readyClient((msg, srv) => {
      void srv.send({ jsonrpc: '2.0', id: msg.id, error: { code: -32042, message: 'auth', data: { elicitations: [ELIC] } } });
    });
    let asked = 0;
    client.onElicitation = async () => { asked++; return { action: 'accept' }; };
    const ac = new AbortController();
    try {
      const p = client.callTool('t', {}, { signal: ac.signal });
      ac.abort();
      await assert.rejects(p, /aborted/);
      assert.equal(asked, 0);
    } finally { client.disconnect(); }
  });
});
