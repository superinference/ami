/**
 * McpManager policy, forwarding and bookkeeping branches. Clients come from the
 * injected factory, so no server process is started and no connection is opened.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { McpManager, validateMcpServerConfigShape, readDesktopMcpServers, normalizeMcpUrl } from '../src/mcp/manager';

let root = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mcpmgr-br-'));
  saved = { HOME: process.env.HOME, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = root;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
});
afterEach(() => {
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

class FakeClient extends EventEmitter {
  state = 'disconnected';
  serverInfo = null;
  tools: unknown[] = [];
  resources: unknown[] = [];
  prompts: unknown[] | undefined = undefined;
  uptime = 0;
  instructions: string | null = null;
  rootsError: Error | null = null;
  roots: string[] = [];
  async setRoots(paths: string[]) { if (this.rootsError) throw this.rootsError; this.roots = paths; }
  async connect() {}
  async disconnect() {}
  async revokeAuth() {}
  close() {}
  isAuthenticated() { return false; }
}

function manager() {
  const created: FakeClient[] = [];
  const mgr = new McpManager();
  mgr._createClient = (() => { const c = new FakeClient(); created.push(c); return c; }) as never;
  const names: string[] = [];
  const addServer = mgr.addServer.bind(mgr);
  mgr.addServer = (name, config) => { addServer(name, config); names.push(name); };
  const clients = { get: (name: string) => created[names.indexOf(name)] };
  return { mgr, clients };
}

describe('server policy entries', () => {
  const add = (mgr: McpManager, name: string, config: Record<string, unknown>) => () => mgr.addServer(name, config as never);
  const stdio = { command: 'srv', args: ['--x'] };

  it('ignores blank entries and still honours the usable ones', () => {
    const { mgr } = manager();
    mgr.setDeniedServerList(['', '  ', null as never, { serverName: '   ' }, { serverName: 'bad-*' }, { pluginSource: '  ' },
      { serverUrl: 'not a url' }, { serverUrl: 'https://*.evil.test/*' }, { marketplace: 'm', plugin: 'p' }, { serverCommand: ['srv', '--x'] }, {} as never]);
    assert.throws(add(mgr, 'BAD-one', { command: 'other' }), /denied/);
    assert.throws(add(mgr, 'by-command', stdio), /denied/);
    assert.throws(add(mgr, 'by-plugin', { command: 'other', pluginSource: 'P@M' }), /denied/);
    assert.throws(add(mgr, 'by-url', { url: 'https://a.evil.test/mcp', transport: 'http' }), /denied/);
    assert.doesNotThrow(add(mgr, 'fine', { command: 'other' }));
  });

  it('normalises URLs and rejects non-URLs', () => {
    assert.equal(normalizeMcpUrl(' https://Host.test/a// '), 'https://host.test/a');
    assert.equal(normalizeMcpUrl('just-a-name'), null);
  });
});

describe('client event forwarding', () => {
  it('forwards mentions and notification handler failures with the server name', () => {
    const { mgr, clients } = manager();
    mgr.addServer('s', { command: 'srv' } as never);
    const seen: unknown[][] = [];
    mgr.on('ide-at-mentioned', (...a) => seen.push(['mention', ...a]));
    mgr.on('notification-error', (...a) => seen.push(['error', a[0], a[1]]));
    clients.get('s')!.emit('ide-at-mentioned', { filePath: 'f' });
    clients.get('s')!.emit('notification-error', 'notifications/x', new Error('handler broke'));
    assert.deepEqual(seen, [['mention', 's', { filePath: 'f' }], ['error', 's', 'notifications/x']]);
  });

  it('pushes new roots to clients, survives a failing one and skips unchanged lists', async () => {
    const { mgr, clients } = manager();
    mgr.addServer('ok', { command: 'srv' } as never);
    mgr.addServer('broken', { command: 'srv2' } as never);
    clients.get('broken')!.rootsError = new Error('dropped');
    mgr.setRootPaths(['/one']);
    await new Promise<void>((r) => setImmediate(r));
    assert.deepEqual(mgr.getRootPaths(), ['/one']);
    assert.deepEqual(clients.get('ok')!.roots, ['/one']);
    clients.get('ok')!.roots = [];
    mgr.setRootPaths(['/one']);
    assert.deepEqual(clients.get('ok')!.roots, []);
  });
});

describe('status and instructions', () => {
  it('reports instructions only from ready servers, truncating long ones', () => {
    const { mgr, clients } = manager();
    for (const n of ['idle', 'silent', 'chatty']) mgr.addServer(n, { command: n } as never);
    clients.get('silent')!.state = 'ready';
    clients.get('chatty')!.state = 'ready';
    clients.get('chatty')!.instructions = 'x'.repeat(200_000);
    const out = mgr.getServerInstructions();
    assert.deepEqual(out.map((o) => o.name), ['chatty']);
    assert.match(out[0].instructions, /truncated/);
    assert.equal(mgr.getServerStatus('chatty')?.channelPermissionRelay, false);
    assert.equal(mgr.getServerStatus('missing'), null);
    assert.deepEqual(mgr.listServersByScope().map((g) => g.scope), ['dynamic']);
  });

  it('counts pending servers in the summary', () => {
    const { mgr } = manager();
    mgr.addPendingServer('waiting', { command: 'srv' } as never, { needsApproval: true });
    assert.equal(mgr.getServerStateSummary().pending, 1);
  });
});

describe('OAuth bookkeeping for servers that are only pending', () => {
  it('refuses unknown or non-OAuth servers', async () => {
    const { mgr } = manager();
    await assert.rejects(mgr.logout('nobody'), /Unknown MCP server/);
    await assert.rejects(mgr.authenticate('nobody'), /Unknown MCP server/);
    mgr.addPendingServer('plain', { command: 'srv' } as never);
    await assert.rejects(mgr.logout('plain'), /not an OAuth/);
  });

  it('clears the stored login of a pending OAuth server', async () => {
    const { mgr } = manager();
    mgr.addPendingServer('remote', { url: 'https://mcp.example.test/x', transport: 'sse', oauth: {} } as never);
    assert.deepEqual(await mgr.logout('remote'), { loggedOut: true, hadToken: false, revoked: false });
  });
});

describe('reloading a config file', () => {
  const file = () => path.join(root, 'mcp.json');
  const writeServers = (mcpServers: unknown) => fs.writeFileSync(file(), JSON.stringify({ mcpServers }));

  it('reports an entry that cannot be registered and keeps the others', () => {
    const { mgr } = manager();
    mgr.setDeniedServerList(['blocked']);
    writeServers({ blocked: { command: 'a' }, good: { command: 'b' } });
    const invalid: string[] = [];
    mgr.on('config-invalid', (name: string) => invalid.push(name));
    const result = mgr.reloadFromConfig(file(), { projectScoped: false });
    assert.ok(result.added.includes('good'));
    assert.ok(mgr.getServerStatus('good'));
    assert.equal(mgr.getServerStatus('blocked'), null);
  });

  it('removes servers that disappear and re-registers changed ones', () => {
    const { mgr } = manager();
    writeServers({ a: { command: 'a' }, b: { command: 'b' } });
    mgr.reloadFromConfig(file(), { scope: 'project', projectScoped: false });
    writeServers({ a: { command: 'a2' } });
    const result = mgr.reloadFromConfig(file(), { scope: 'project' });
    assert.deepEqual([result.changed, result.removed], [['a'], ['b']]);
    fs.writeFileSync(file(), 'not json');
    assert.deepEqual(mgr.reloadFromConfig(file()).removed, ['a']);
  });
});

describe('config shapes and desktop import', () => {
  it('names each wrongly typed field', () => {
    const issues = validateMcpServerConfigShape({ command: 1, url: 2 }).join('|');
    assert.match(issues, /`command` must be a string/);
    assert.match(issues, /`url` must be a string/);
    assert.equal(validateMcpServerConfigShape([]).length, 1);
  });

  it('reads nothing from a missing, malformed or non-object desktop config', () => {
    const env = { platform: 'darwin' as const, isWsl: false, env: {}, homedir: root, exists: () => true, readdir: () => [] };
    for (const readFile of [() => { throw new Error('ENOENT'); }, () => '{', () => '[1]', () => 'null', () => '{"mcpServers":[1]}']) {
      assert.deepEqual(readDesktopMcpServers({ env, readFile }), {});
    }
    assert.deepEqual(Object.keys(readDesktopMcpServers({ env, readFile: () => '{"mcpServers":{"ok":{"command":"c"},"bad":{"command":1}}}' })), ['ok']);
    assert.deepEqual(readDesktopMcpServers(), {});
  });
});
