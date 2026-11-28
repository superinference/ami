import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { enterWorktreeTool } from '../src/tools/enter-worktree';
import { setWorktreeSession } from '../src/worktree-manager';

let root = '';
let saved: Record<string, string | undefined> = {};
beforeEach(() => {
  root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-enterwt-')));
  saved = { HOME: process.env.HOME, GIT_CEILING_DIRECTORIES: process.env.GIT_CEILING_DIRECTORIES, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = path.join(root, 'home');
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
  process.env.GIT_CEILING_DIRECTORIES = root;
  setWorktreeSession(null);
});
afterEach(() => {
  setWorktreeSession(null);
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

const context = (cwd: string, extra: Record<string, unknown> = {}) => ({ cwd, abortSignal: new AbortController().signal, ...extra }) as never;
const hooks = (create: (a: { worktreePath: string }) => Promise<{ worktreePath?: string } | void>) =>
  ({ getSummary: () => ({ worktreeCreate: 1 }), executeWorktreeCreate: create, executeCwdChanged: async () => {} });

describe('worktrees provided by hooks outside git', () => {
  const plain = () => { const d = path.join(root, 'plain'); fs.mkdirSync(d, { recursive: true }); return d; };

  it('requires hooks, then switches into the directory the hook created', async () => {
    const cwd = plain();
    const none = await enterWorktreeTool.execute({ name: 'a' }, context(cwd));
    assert.match(none.output, /not inside a git repository/);
    const ctx = context(cwd, { _hookManager: hooks(async ({ worktreePath }) => { fs.mkdirSync(worktreePath, { recursive: true }); }) });
    const made = await enterWorktreeTool.execute({}, ctx);
    assert.match(made.output, /created via WorktreeCreate hook/, made.output);
    assert.equal((ctx as unknown as { cwd: string }).cwd, (made.metadata as { worktreePath: string }).worktreePath);
  });

  it('honours a path chosen by the hook and reports hook failures', async () => {
    const cwd = plain();
    const chosen = path.join(root, 'chosen');
    fs.mkdirSync(chosen);
    const moved = await enterWorktreeTool.execute({ name: 'b' }, context(cwd, { _hookManager: hooks(async () => ({ worktreePath: chosen })) }));
    assert.equal((moved.metadata as { worktreePath: string }).worktreePath, chosen);
    const empty = await enterWorktreeTool.execute({ name: 'c' }, context(cwd, { _hookManager: hooks(async () => {}) }));
    assert.match(empty.output, /did not create/);
    const broken = await enterWorktreeTool.execute({ name: 'd' }, context(cwd, { _hookManager: hooks(async () => { throw new Error('boom'); }) }));
    assert.match(broken.output, /hook failed: .*boom/);
  });

  it('enters an existing path only when it exists', async () => {
    const cwd = plain();
    const ctx = () => context(cwd, { _hookManager: hooks(async () => {}) });
    const missing = await enterWorktreeTool.execute({ path: path.join(root, 'nope') }, ctx());
    assert.match(missing.output, /does not exist/);
    const entered = await enterWorktreeTool.execute({ path: cwd }, ctx());
    assert.match(entered.output, /Entered existing worktree/);
  });
});

describe('git worktrees configured from the user tier', () => {
  it('reads symlink, sparse and terminal settings from the global config', async () => {
    const repo = path.join(root, 'repo');
    fs.mkdirSync(path.join(repo, 'heavy'), { recursive: true });
    fs.writeFileSync(path.join(repo, 'heavy', 'blob'), 'x');
    fs.mkdirSync(path.join(repo, 'src'));
    fs.writeFileSync(path.join(repo, 'src', 'a'), 'a');
    fs.writeFileSync(path.join(repo, '.gitignore'), 'heavy/\n.ami/\n');
    const git = (...args: string[]) => execFileSync('git', ['-c', 'user.email=t@example.test', '-c', 'user.name=t', ...args], { cwd: repo, stdio: 'ignore' });
    git('init', '-q', '-b', 'main');
    git('add', '.');
    git('commit', '-q', '-m', 'c');
    fs.mkdirSync(path.join(process.env.HOME!, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(process.env.HOME!, '.ami', 'config.json'),
      JSON.stringify({ worktree: { symlinkDirectories: ['heavy'], sparsePaths: ['src'], tmux: false } }));
    const result = await enterWorktreeTool.execute({ name: 'feature' }, context(repo));
    assert.notEqual(result.isError, true, result.output);
    const created = (result.metadata as { worktreePath: string }).worktreePath;
    assert.ok(fs.lstatSync(path.join(created, 'heavy')).isSymbolicLink());
    assert.ok(fs.existsSync(path.join(created, 'src', 'a')));
  });
});
