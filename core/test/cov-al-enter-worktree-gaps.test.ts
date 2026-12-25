/**
 * enter_worktree remaining arms: default hook bodies, best-effort rollback
 * catches, tmux failure without a message, a throwing stale-clone probe, and
 * the hook-provided-worktree collision. Real git repos live in temp dirs.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { enterWorktreeTool, _enterWorktreeHooks, logBranchNameQueryResult } from '../src/tools/enter-worktree';
import { setWorktreeSession, _tmuxHooks } from '../src/worktree-manager';

let root = '';
let saved: Record<string, string | undefined> = {};
const hooksSaved = { ..._enterWorktreeHooks };
const tmuxSaved = { ..._tmuxHooks };
beforeEach(() => {
  root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-enterwt-al-')));
  saved = { HOME: process.env.HOME, GIT_CEILING_DIRECTORIES: process.env.GIT_CEILING_DIRECTORIES, SUPERINFERENCE_DATA_DIR: process.env.SUPERINFERENCE_DATA_DIR };
  process.env.HOME = path.join(root, 'home');
  process.env.SUPERINFERENCE_DATA_DIR = path.join(root, 'data');
  process.env.GIT_CEILING_DIRECTORIES = root;
  setWorktreeSession(null);
});
afterEach(() => {
  Object.assign(_enterWorktreeHooks, hooksSaved);
  Object.assign(_tmuxHooks, tmuxSaved);
  setWorktreeSession(null);
  for (const [k, v] of Object.entries(saved)) { if (v === undefined) delete process.env[k]; else process.env[k] = v; }
  fs.rmSync(root, { recursive: true, force: true });
});

const context = (cwd: string, extra: Record<string, unknown> = {}) => ({ cwd, abortSignal: new AbortController().signal, ...extra }) as never;

function makeRepo(config?: Record<string, unknown>): string {
  const repo = path.join(root, 'repo');
  fs.mkdirSync(path.join(repo, 'src'), { recursive: true });
  fs.writeFileSync(path.join(repo, 'src', 'a'), 'a');
  fs.writeFileSync(path.join(repo, '.gitignore'), '.ami/\n');
  const git = (...args: string[]) => execFileSync('git', ['-c', 'user.email=t@example.test', '-c', 'user.name=t', ...args], { cwd: repo, stdio: 'ignore' });
  git('init', '-q', '-b', 'main');
  git('add', '.');
  git('commit', '-q', '-m', 'c');
  if (config) {
    fs.mkdirSync(path.join(process.env.HOME!, '.ami'), { recursive: true });
    fs.writeFileSync(path.join(process.env.HOME!, '.ami', 'config.json'), JSON.stringify(config));
  }
  return repo;
}

/** Wrap the git seam: fail the listed subcommands, delegate the rest. */
function failGit(pred: (args: string[]) => boolean): void {
  const real = hooksSaved.exec;
  _enterWorktreeHooks.exec = ((args: string[], opts: never) => {
    if (pred(args)) throw new Error(`forced: git ${args.join(' ')}`);
    return real(args, opts);
  }) as typeof _enterWorktreeHooks.exec;
}
const isTeardown = (a: string[]) => (a[0] === 'worktree' && a[1] === 'remove') || (a[0] === 'branch' && a[1] === '-D');

describe('enter_worktree default hooks', () => {
  it('logs only error results of the branch-name query', () => {
    assert.doesNotThrow(() => logBranchNameQueryResult({ type: 'error', reason: 'aborted', source: 'branch_name', model: 'm' } as never));
    assert.doesNotThrow(() => logBranchNameQueryResult({ type: 'error', reason: 'failed', error: 'x', source: 'branch_name', model: 'm' } as never));
    assert.doesNotThrow(() => logBranchNameQueryResult({ type: 'success', source: 'branch_name', model: 'm' } as never));
  });

  it('branchNameFromDescription falls back without a model call for a blank description', async () => {
    const r = await _enterWorktreeHooks.branchNameFromDescription('', { provider: 'openai', model: 'test-model', apiKey: 'none' } as never);
    assert.equal(r, 'task');
  });
});

describe('enter_worktree rollback and best-effort arms', () => {
  it('sparse-checkout failure rolls back even when the teardown commands fail', async () => {
    const repo = makeRepo({ worktree: { sparsePaths: ['src'] } });
    failGit((a) => a[0] === 'sparse-checkout' || isTeardown(a));
    const r = await enterWorktreeTool.execute({ name: 'sp' }, context(repo));
    assert.equal(r.isError, true);
    assert.match(r.output, /sparse-checkout setup failed, rolled back/);
  });

  it('post-setup failure rolls back even when the teardown commands fail', async () => {
    const repo = makeRepo();
    failGit(isTeardown);
    _enterWorktreeHooks.symlinkLargeDirs = () => { throw new Error('symlink EPERM'); };
    const r = await enterWorktreeTool.execute({ name: 'ps' }, context(repo));
    assert.equal(r.isError, true);
    assert.match(r.output, /post-setup failed, rolled back: symlink EPERM/);
  });

  it('a tmux failure without a message, and a throwing stale probe, still create the worktree', async () => {
    const repo = makeRepo({ worktree: { tmux: true } });
    _tmuxHooks.run = (() => ({ ok: false })) as typeof _tmuxHooks.run;
    _enterWorktreeHooks.isCloneStale = () => { throw new Error('stat'); };
    const r = await enterWorktreeTool.execute({ name: 'tm' }, context(repo));
    assert.equal(r.isError, undefined, r.output);
    assert.match(r.output, /Failed to create tmux session: unknown error/);
  });

  it('entering a registered worktree whose HEAD cannot be read omits the branch', async () => {
    const repo = makeRepo();
    const made = await enterWorktreeTool.execute({ name: 'hd' }, context(repo));
    const wt = (made.metadata as { worktreePath: string }).worktreePath;
    setWorktreeSession(null);
    failGit((a) => a.join(' ') === 'rev-parse --abbrev-ref HEAD');
    const r = await enterWorktreeTool.execute({ path: wt }, context(repo));
    assert.match(r.output, new RegExp(`Entered existing worktree at: ${wt}\\. Run`));
  });

  it('resumes an existing worktree firing the cwd-changed hook', async () => {
    const repo = makeRepo();
    await enterWorktreeTool.execute({ name: 'rs' }, context(repo));
    setWorktreeSession(null);
    let fired = 0;
    const r = await enterWorktreeTool.execute({ name: 'rs' }, context(repo, { _hookManager: { executeCwdChanged: async () => { fired++; } } }));
    assert.match(r.output, /Resumed existing worktree/);
    assert.equal(fired, 1);
  });

  it('an empty context cwd falls back to the process cwd (validation stops before any write)', async () => {
    _enterWorktreeHooks.exec = ((args: string[]) => {
      if (args.join(' ') === 'rev-parse --is-inside-work-tree') throw new Error('not git');
      throw new Error('unexpected');
    }) as typeof _enterWorktreeHooks.exec;
    const r = await enterWorktreeTool.execute({ name: 'x' }, context(''));
    assert.match(r.output, new RegExp(`not inside a git repository \\(${process.cwd().replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}\\)`));
  });

  it('a hook-based worktree name that already exists is refused', async () => {
    const plain = path.join(root, 'plain');
    fs.mkdirSync(path.join(plain, '.ami', 'worktrees', 'dup'), { recursive: true });
    const hm = { getSummary: () => ({ worktreeCreate: 1 }), executeWorktreeCreate: async () => {}, executeCwdChanged: async () => {} };
    const r = await enterWorktreeTool.execute({ name: 'dup' }, context(plain, { _hookManager: hm }));
    assert.match(r.output, /already exists/);
  });
});
