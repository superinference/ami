// MCP authenticate/connect tool edges: forced re-login that ends on a consent
// URL or with no URL, and a connect issued without an abort signal.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { createMcpAuthTool } from '../src/tools/mcp-auth';
import { createMcpConnectTool } from '../src/tools/mcp-connect';
import type { ToolContext } from '../src/types';

function ctx(mgr: unknown, withSignal = true): ToolContext {
  return { cwd: process.cwd(), ...(withSignal ? { abortSignal: new AbortController().signal } : {}), _mcpManager: mgr } as unknown as ToolContext;
}

describe('mcp authenticate with force after reconnect', () => {
  it('relays the pending consent URL and marks the run forced', async () => {
    let forgot = 0;
    const tool = createMcpAuthTool('zeta-srv', { transport: 'http' });
    const r = await tool.execute({ force: true }, ctx({
      getServerStatus: () => ({ state: 'disconnected' }),
      reconnect: async () => {},
      forgetOAuthToken: () => { forgot++; },
      getPendingAuthUrl: () => 'https://as.example.com/authorize?state=s',
    }));
    assert.equal(forgot, 1);
    assert.equal(r.metadata?.status, 'auth_url');
    assert.equal(r.metadata?.forced, true);
  });
  it('falls through when the server is not ready and no URL is pending', async () => {
    const tool = createMcpAuthTool('zeta-srv', { transport: 'http' });
    const r = await tool.execute({ force: true }, ctx({
      getServerStatus: () => ({ state: 'disconnected' }),
      reconnect: async () => {},
      getPendingAuthUrl: () => undefined,
    }));
    assert.notEqual(r.metadata?.status, 'auth_url');
  });
});

describe('mcp connect without an abort signal', () => {
  it('connects and reports the tool count', async () => {
    const tool = createMcpConnectTool('zeta-srv', 'test server');
    const r = await tool.execute({}, ctx({
      ensureConnected: async () => {},
      getToolsForServer: () => [{ name: 'a' }],
    }, false));
    assert.equal(r.metadata?.status, 'connected');
    assert.equal(r.metadata?.toolCount, 1);
  });
  it('reports a failure without an abort signal', async () => {
    const tool = createMcpConnectTool('zeta-srv', 'test server');
    const r = await tool.execute({}, ctx({
      ensureConnected: async () => { throw new Error('refused'); },
      getToolsForServer: () => [],
    }, false));
    assert.equal(r.isError, true);
    assert.equal(r.metadata?.status, 'error');
  });
});
