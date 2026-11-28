import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { resolveFetchHeadLockKey, resolveMainRepoRoot, listWorktrees, getWorktreeFileStatus, copyWorktreeIncludes } from '../src/worktree-manager';
import { findOverlyBroadBashPermissions } from '../src/permissions';
import { McpManager } from '../src/mcp/manager';
import { restoreTeam, resetTeam, registerTeamMemberInto } from '../src/tools/team';

let root = '';
let savedHome: string | undefined;
beforeEach(() => {
  root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-managers-')));
  savedHome = process.env.HOME;
  process.env.HOME = root;
});
afterEach(() => {
  resetTeam();
  if (savedHome === undefined) delete process.env.HOME; else process.env.HOME = savedHome;
  fs.rmSync(root, { recursive: true, force: true });
});

describe('git bookkeeping', () => {
  it('only serialises commands that write the fetch head', () => {
    assert.equal(resolveFetchHeadLockKey(['--version'], root), null);
    assert.equal(resolveFetchHeadLockKey(['-C'], root), null);
    const forced = resolveFetchHeadLockKey(['fetch', '--no-write-fetch-head', '--write-fetch-head'], root);
    assert.equal(forced, resolveFetchHeadLockKey(['fetch'], root));
  });

  it('resolves roots, statuses, listings and include files in a real repository', () => {
    const repo = path.join(root, 'repo');
    const git = (cwd: string, ...args: string[]) => execFileSync('git', ['-c', 'user.email=t@example.test', '-c', 'user.name=t', ...args], { cwd, stdio: 'ignore' });
    fs.mkdirSync(repo);
    git(repo, 'init', '-q', '-b', 'main');
    fs.writeFileSync(path.join(repo, '.gitignore'), '.env\nlink\n');
    git(repo, 'add', '.');
    git(repo, 'commit', '-q', '-m', 'c');
    const bare = path.join(root, 'bare.git');
    git(root, 'clone', '-q', '--bare', repo, bare);
    assert.equal(resolveMainRepoRoot(repo), repo);
    assert.equal(typeof resolveMainRepoRoot(bare), 'string');
    for (const name of ['zz', 'aa']) git(repo, 'worktree', 'add', '-q', path.join(root, name), '-b', name);
    assert.deepEqual(listWorktrees(repo).map((w) => path.basename(w.path)), ['repo', 'aa', 'zz']);
    fs.writeFileSync(path.join(repo, 'new file'), '');
    assert.deepEqual(getWorktreeFileStatus(repo)?.untracked.length, 1);
    fs.writeFileSync(path.join(repo, '.env'), 'x');
    fs.symlinkSync(path.join(repo, 'gone'), path.join(repo, 'link'));
    fs.writeFileSync(path.join(repo, '.worktreeinclude'), '.env\nlink\n');
    assert.deepEqual(copyWorktreeIncludes(repo, path.join(root, 'aa')), ['.env']);
  });
});

describe('permission specs', () => {
  it('ignores command-line grants for other tools', () => {
    assert.deepEqual(findOverlyBroadBashPermissions([], ['file_read']), []);
  });
});

describe('MCP manager states', () => {
  class FakeClient extends EventEmitter {
    state = 'ready'; serverInfo = null; tools: unknown[] = []; resources: unknown[] = []; prompts = undefined; uptime = 0; instructions = null;
    async disconnect() {} async connect() {} async setRoots() {} isAuthenticated() { return false; } close() {}
  }

  it('shows a server skipped for authentication as needing it', () => {
    const manager = new McpManager();
    let client!: FakeClient;
    manager._createClient = (() => (client = new FakeClient())) as never;
    manager.addServer('remote', { command: 'x' } as never);
    client.state = 'disconnected';
    (manager as unknown as { _needsAuthSkipped: Set<string> })._needsAuthSkipped.add('remote');
    const status = manager.listAllServers().find((s) => s.name === 'remote')!;
    assert.equal(status.state, 'needs-auth');
    assert.equal(status.needsAuth, true);
  });

  it('restarts a ready server on reconnect and records an entry that fails to build', async () => {
    const manager = new McpManager();
    let broken = false;
    manager._createClient = (() => { if (broken) throw new Error('factory broke'); return new FakeClient(); }) as never;
    manager.addServer('s', { command: 'x' } as never);
    let restarted = '';
    manager.restartServer = (async (name: string) => { restarted = name; }) as never;
    await manager.reconnect('s');
    assert.equal(restarted, 's');
    broken = true;
    const file = path.join(root, 'mcp.json');
    fs.writeFileSync(file, JSON.stringify({ mcpServers: { other: { command: 'y' } } }));
    const invalid: string[][] = [];
    manager.on('config-invalid', (_n: string, messages: string[]) => invalid.push(messages));
    manager.loadFromConfig(file);
    assert.deepEqual(invalid, [['factory broke']]);
  });
});

describe('team joins on disk', () => {
  it('assigns a colour to an existing member that has none', async () => {
    const dir = path.join(root, '.ami', 'teams', 'beta');
    fs.mkdirSync(dir, { recursive: true });
    const file = path.join(dir, 'team.json');
    fs.writeFileSync(file, JSON.stringify({ name: 'beta', leadAgentId: 'l', createdAt: 'x', members: [{ name: 'w', agentId: 'old' }] }));
    assert.equal(registerTeamMemberInto(root, 'beta', { name: 'w', agentId: '' } as never), true);
    const member = () => JSON.parse(fs.readFileSync(file, 'utf-8')).members[0] as { color?: string };
    while (!member().color) await new Promise<void>((r) => setImmediate(r));
    assert.ok(member().color);
  });
});
