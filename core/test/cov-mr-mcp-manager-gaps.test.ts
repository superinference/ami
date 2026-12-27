/**
 * McpManager edges reached with injected fake clients and container seams:
 * non-Error failures, best-effort token purges that fail, lookups for pending
 * and unknown servers, missing optional client fields, a session-expired
 * resource read, scope grouping and the reconnect timer.
 */
import { describe, it, before, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { McpManager } from '../src/mcp/manager';
import type { McpServerConfig } from '../src/mcp/manager';
import { mcpCredentialKey, mcpTokenFileName } from '../src/mcp/oauth';
import { resolveConfigDir } from '../src/reference-journal';
import { McpSessionExpiredError } from '../src/mcp/client-validate-mcp-notification-params';
import { MAX_MCP_RECONNECT_ATTEMPTS } from '../src/mcp/manager-mcp-server-config';

const URL_ = 'https://rs.example/mcp';
const oauthCfg = (): McpServerConfig => ({ command: '', transport: 'http', url: URL_, oauth: {} });
type Internals = { clients: Map<string, unknown>; reconnectAttempts: Map<string, number>; _needsAuthSkipped: Set<string>; _allTools: Map<string, unknown> };
const internals = (m: McpManager) => m as unknown as Internals;

/** Put a directory where the token file goes, so `rmSync(force)` throws EISDIR. */
function blockTokenPath(name: string, cfg: McpServerConfig): string {
  const key = mcpCredentialKey(name, { type: cfg.transport, url: cfg.url, headers: cfg.headers });
  const p = path.join(resolveConfigDir(), 'mcp-tokens', mcpTokenFileName(key));
  fs.mkdirSync(p, { recursive: true });
  return p;
}

describe('McpManager gaps', () => {
  let tmp: string;
  let prev: string | undefined;
  before(() => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-mcpmgr-'));
    prev = process.env.SUPERINFERENCE_DATA_DIR;
    process.env.SUPERINFERENCE_DATA_DIR = tmp;
  });
  after(() => {
    if (prev === undefined) delete process.env.SUPERINFERENCE_DATA_DIR;
    else process.env.SUPERINFERENCE_DATA_DIR = prev;
    fs.rmSync(tmp, { recursive: true, force: true });
  });

  it('token purges that fail stay best-effort (forget, logout, remove)', async () => {
    const mgr = new McpManager();
    mgr.addPendingServer('a', oauthCfg());
    blockTokenPath('a', oauthCfg());
    assert.equal(mgr.forgetOAuthToken('a'), true);
    const res = await mgr.logout('a');
    assert.equal(res.hadToken, true);
    mgr.addServer('b', oauthCfg());
    blockTokenPath('b', oauthCfg());
    mgr.removeServer('b');
    assert.equal(mgr.listAllServers().some((s) => s.name === 'b'), false);
  });

  it('unknown servers: authenticate, logout, launch fields and forget', async () => {
    const mgr = new McpManager();
    await assert.rejects(mgr.authenticate('nope'), /Unknown MCP server/);
    await assert.rejects(mgr.logout('nope'), /Unknown MCP server/);
    assert.equal(mgr.forgetOAuthToken('nope'), false);
    assert.deepEqual((mgr as unknown as { launchFields: (n: string) => unknown }).launchFields('nope'), {});
  });

  it('a non-Error image-pull failure marks the on-demand server as errored', async () => {
    const mgr = new McpManager();
    mgr._resolveRuntime = (() => 'docker') as never;
    mgr._isImageAvailable = (() => false) as never;
    mgr._pullImage = (async () => { throw 'pull refused'; }) as never;
    mgr.addPendingServer('c', { command: '', containerConfig: { image: 'example/img:1' } } as McpServerConfig);
    await assert.rejects(mgr.ensureConnected('c'));
    const st = mgr.listAllServers().find((s) => s.name === 'c');
    assert.equal(st?.state, 'error');
  });

  it('a second OAuth provider build aborts the first flow for the same server', () => {
    const mgr = new McpManager();
    const p1 = (mgr as unknown as { buildOAuthProvider(n: string, c: unknown): unknown }).buildOAuthProvider('d', oauthCfg()) as unknown as { opts: { signal: AbortSignal } };
    const p2 = (mgr as unknown as { buildOAuthProvider(n: string, c: unknown): unknown }).buildOAuthProvider('d', oauthCfg()) as unknown as { opts: { signal: AbortSignal } };
    assert.equal(p1.opts.signal.aborted, true);
    assert.equal(p2.opts.signal.aborted, false);
  });

  it('status of fake clients without optional prompt/tool arrays', () => {
    const mgr = new McpManager();
    mgr.addPendingServer('e', { command: '', transport: 'http', url: URL_ });
    internals(mgr).clients.set('e', { state: 'connecting', serverInfo: null, tools: [], resources: [], uptime: null });
    internals(mgr)._needsAuthSkipped.add('e');
    const st = mgr.listAllServers().find((s) => s.name === 'e');
    assert.equal(st?.promptCount, 0);
    const auth = (mgr as unknown as { deriveIsAuthenticated: (c: unknown, cl: unknown) => unknown }).deriveIsAuthenticated({ transport: 'sse' }, { state: 'ready' });
    assert.equal(auth, false);
  });

  it('readResource reports a session expiry and rethrows', async () => {
    const mgr = new McpManager();
    const events: string[] = [];
    mgr.on('session-expired', (n: string) => events.push(n));
    internals(mgr).clients.set('f', { serverCapabilities: {}, readResource: async () => { throw new McpSessionExpiredError('gone'); } });
    await assert.rejects(mgr.readResource('f', 'x://1'), McpSessionExpiredError);
    assert.deepEqual(events, ['f']);
  });

  it('listResources logs a non-Error failure and returns nothing for that server', async () => {
    const mgr = new McpManager();
    internals(mgr).clients.set('g', { state: 'ready', listResources: async () => { throw 'nope'; } });
    assert.deepEqual(await mgr.listResources(), []);
  });

  it('getToolAnnotations passes through unset hints', () => {
    const mgr = new McpManager();
    internals(mgr)._allTools.set('mcp__h__t', { serverName: 'h', schema: { name: 't', annotations: {} } });
    assert.deepEqual(mgr.getToolAnnotations('mcp__h__t'), { readOnlyHint: undefined, destructiveHint: undefined, openWorldHint: undefined });
  });

  it('reloadFromConfig defaults the scope from projectScoped', () => {
    const mgr = new McpManager();
    const file = path.join(tmp, 'mcp.json');
    fs.writeFileSync(file, JSON.stringify({ mcpServers: {} }));
    assert.ok(mgr.reloadFromConfig(file, { projectScoped: true }));
    assert.ok(mgr.reloadFromConfig(file));
    assert.ok(Array.isArray(mgr.listServersByScope()));
  });

  it('a failed reconnect with a non-Error reason gives up at the attempt cap', async () => {
    mock.timers.enable({ apis: ['setTimeout'] });
    try {
      const mgr = new McpManager();
      const failed: number[] = [];
      mgr.on('reconnect-failed', (_n: string, a: number) => failed.push(a));
      internals(mgr).clients.set('r', { state: 'error', reconnect: async () => { throw 'still down'; } });
      internals(mgr).reconnectAttempts.set('r', MAX_MCP_RECONNECT_ATTEMPTS - 1);
      (mgr as unknown as { scheduleReconnect: (n: string) => void }).scheduleReconnect('r');
      mock.timers.tick(60_000);
      for (let i = 0; i < 10; i++) await Promise.resolve();
      assert.deepEqual(failed, [MAX_MCP_RECONNECT_ATTEMPTS]);
    } finally {
      mock.timers.reset();
    }
  });
});
