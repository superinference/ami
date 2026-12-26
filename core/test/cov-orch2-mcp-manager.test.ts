import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import { EventEmitter } from 'events';

import { McpManager } from '../src/mcp/manager';
import type { McpServerConfig } from '../src/mcp/manager';
import type { McpToolPoller } from '../src/mcp/tool-polling';

class FakeClient extends EventEmitter {
  state = 'idle';
  serverInfo: unknown = { name: 'srv', version: '1' };
  instructions: string | null = null;
  uptime: number | null = 1;
  tools: Array<{ name: string }> = [{ name: 't' }];
  revoked = 0;
  async connect(): Promise<void> { this.state = 'ready'; this.emit('ready'); }
  async listTools(): Promise<Array<{ name: string }>> { return this.tools; }
  async listResources(): Promise<unknown[]> { return []; }
  async listResourceTemplates(): Promise<unknown[]> { return []; }
  async listPrompts(): Promise<unknown[]> { return []; }
  async callTool(): Promise<unknown> { throw new Error('tool exploded'); }
  disconnect(): void { this.state = 'stopped'; this.emit('close', 0, 1); }
  setHeaders(): void {}
  async revokeAuth(): Promise<void> { this.revoked++; throw new Error('revoke failed'); }
}

let mgr: McpManager | undefined;
afterEach(() => { mgr?.disconnectAll(); mgr = undefined; });

async function connected(): Promise<{ m: McpManager; client: FakeClient }> {
  const m = new McpManager();
  mgr = m;
  const client = new FakeClient();
  m._createClient = (() => client) as never;
  m.addServer('srv', { command: 'node', pollTools: [{ tool: 't', intervalMs: 999999 }] } as McpServerConfig);
  await m.ensureConnected('srv');
  return { m, client };
}

describe('McpManager — failure paths that must not escape', () => {
  it('a failing polled tool call is logged and emits no update', async () => {
    const { m } = await connected();
    const poller = (m as unknown as { _toolPoller: McpToolPoller })._toolPoller;
    const updates: unknown[] = [];
    m.on('tool-polling-update', (...a: unknown[]) => updates.push(a));
    await assert.doesNotReject(() => poller.poll('srv', 't'));
    assert.deepEqual(updates, []);
  });

  it('removeServer tolerates a token revocation that rejects', async () => {
    const { m, client } = await connected();
    m.removeServer('srv');
    await new Promise((r) => setImmediate(r));
    assert.equal(client.revoked, 1);
    assert.equal(m.listAllServers().some((s) => s.name === 'srv'), false);
  });

  it('an aborted authenticate rejects and swallows the flow that fails afterwards', async () => {
    const m = new McpManager();
    mgr = m;
    let failFlow: (e: Error) => void = () => {};
    mock.method(
      m as unknown as { buildOAuthProvider: () => unknown },
      'buildOAuthProvider',
      () => ({
        onUnauthorized: () => new Promise<boolean>((_res, rej) => { failFlow = rej; }),
        authorizationHeader: async () => null,
      }),
    );
    m.addPendingServer('o', { url: 'http://127.0.0.1:1/mcp', transport: 'http', oauth: {} } as McpServerConfig);
    const ac = new AbortController();
    const p = m.authenticate('o', { signal: ac.signal });
    ac.abort();
    await assert.rejects(p, /OAuth flow for "o" was aborted/);
    // The abandoned flow failing later must not surface as an unhandled rejection.
    failFlow(new Error('late failure'));
    await new Promise((r) => setImmediate(r));
  });
});
