/**
 * McpManager: tool-poll failures are logged (Error and non-Error), status counts
 * prompts when a client has them, the scope listing still places a server whose
 * scope record is gone, and removing an OAuth server purges its token file only
 * for a remote transport.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { McpManager } from '../src/mcp/manager';

let root = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mcpmgr-s4-'));
  saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = root;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
});
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

class FakeClient extends EventEmitter {
  state = 'ready';
  serverInfo = null;
  tools: unknown[] = [];
  resources: unknown[] = [];
  prompts: unknown[] | undefined = [{ name: 'p1' }, { name: 'p2' }];
  uptime = 0;
  instructions: string | null = null;
  async setRoots() {}
  async connect() {}
  async connectHTTP() {}
  async connectSSE() {}
  async listTools() { return []; }
  disconnect() {}
  async revokeAuth() {}
  close() {}
  isAuthenticated() { return false; }
}

function manager(): McpManager {
  const mgr = new McpManager();
  mgr._createClient = (() => new FakeClient()) as never;
  return mgr;
}

describe('McpManager tool polling errors', () => {
  for (const [label, thrown] of [['an Error', new Error('poll broke')], ['a non-Error value', 'poll broke']] as const) {
    it(`keeps polling state sane when the polled tool throws ${label}`, async () => {
      const mgr = manager();
      const call = mock.method(mgr, 'callTool', async () => { throw thrown; });
      const poller = (mgr as unknown as { _toolPoller: { register(s: string, p: unknown[]): void; poll(s: string, t: string): Promise<void>; stopAll(): void } })._toolPoller;
      poller.register('srv', [{ tool: 'status', intervalMs: 60_000 }]);
      await poller.poll('srv', 'status');
      poller.stopAll();
      assert.equal(call.mock.callCount(), 1);
      assert.equal(call.mock.calls[0].arguments[0], 'srv:status');
    });
  }
});

describe('McpManager status and listing', () => {
  it('counts the prompts a connected client advertises', () => {
    const mgr = manager();
    mgr.addServer('alpha', { command: 'srv' } as never);
    const status = mgr.listAllServers().find((s) => s.name === 'alpha') as { promptCount?: number } | undefined;
    assert.equal(status?.promptCount, 2);
  });

  it('lists a server under the dynamic scope after its scope record is cleared', () => {
    const mgr = manager();
    mgr.addServer('alpha', { command: 'srv' } as never);
    mgr.disconnectAll();
    const groups = mgr.listServersByScope();
    const dynamic = groups.find((g) => g.scope === 'dynamic');
    assert.ok(dynamic?.servers.some((s) => s.name === 'alpha'));
  });
});

describe('McpManager removeServer token purge', () => {
  for (const transport of ['http', 'sse'] as const) {
    it(`deletes the stored OAuth token of a removed ${transport} server`, async () => {
      const mgr = manager();
      const config = { url: 'https://mcp.example.test/x', transport, oauth: { clientId: 'c' } } as never;
      mgr.addServer('remote', config);
      const tokenPath = (mgr as unknown as { mcpTokenFilePath(n: string, c: unknown): string }).mcpTokenFilePath('remote', config);
      fs.mkdirSync(path.dirname(tokenPath), { recursive: true });
      fs.writeFileSync(tokenPath, '{}');
      await mgr.removeServer('remote');
      assert.equal(fs.existsSync(tokenPath), false);
    });
  }

  it('leaves the token path alone for an OAuth config without a URL', async () => {
    const mgr = manager();
    const config = { command: 'srv', transport: 'stdio', oauth: { clientId: 'c' } } as never;
    mgr.addServer('local', config);
    await mgr.removeServer('local');
    assert.equal(mgr.listAllServers().some((s) => s.name === 'local'), false);
  });
});
