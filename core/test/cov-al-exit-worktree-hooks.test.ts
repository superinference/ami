/**
 * exit_worktree decision arms driven entirely through `_exitWorktreeHooks`
 * (no real repository, no real worktree; nothing on disk is removed — the
 * fake rmSync/exec record calls only).
 */
import { describe, it, before, after, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { exitWorktreeTool, _exitWorktreeHooks, capExitWorktreeResult } from '../src/tools/exit-worktree';
import { setWorktreeSession } from '../src/worktree-manager';
import type { ToolContext } from '../src/types';

// A real (empty) git repo whose top-level sits under `.ami/worktrees/`, so the
// tool's own repository probes succeed; every later git call is faked.
let REPO = '';
let WT = '';
before(() => {
  REPO = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-exitwt-al-')));
  WT = path.join(REPO, '.ami', 'worktrees', 'wt');
  fs.mkdirSync(WT, { recursive: true });
  execFileSync('git', ['init', '-q'], { cwd: WT, stdio: 'ignore', env: { ...process.env, GIT_CEILING_DIRECTORIES: REPO } });
});
after(() => { fs.rmSync(REPO, { recursive: true, force: true }); });
const saved = { ..._exitWorktreeHooks };

type Counts = { uncommitted: number; unpushed: number } | null;
interface Opts {
  head?: string | Error;          // rev-parse --abbrev-ref HEAD in the worktree
  repoHead?: string | Error;      // same, at the repo root
  counts?: Counts;
  repoCounts?: Counts;
  files?: { tracked: string[]; untracked: string[] } | null;
  stash?: () => boolean;
  merge?: string | Error;
}

const calls: string[][] = [];
function install(o: Opts): void {
  _exitWorktreeHooks.exec = ((args: string[], opts: { cwd?: string }) => {
    calls.push(args);
    const key = args.join(' ');
    if (key === 'rev-parse --abbrev-ref HEAD') {
      const v = opts.cwd === WT ? (o.head ?? 'worktree/wt') : (o.repoHead ?? 'main');
      if (v instanceof Error) throw v;
      return v;
    }
    if (args[0] === 'branch' && args[1] === '-D') throw new Error('branch checked out elsewhere');
    if (args[0] === 'merge' && args[1] === '--no-edit') {
      if (o.merge instanceof Error) throw o.merge;
      return '';
    }
    return '';
  }) as typeof _exitWorktreeHooks.exec;
  _exitWorktreeHooks.countChanges = ((p: string) => (p !== WT ? (o.repoCounts === undefined ? { uncommitted: 0, unpushed: 0 } : o.repoCounts) : (o.counts === undefined ? { uncommitted: 0, unpushed: 0 } : o.counts))) as typeof _exitWorktreeHooks.countChanges;
  _exitWorktreeHooks.fileStatus = (() => (o.files === undefined ? { tracked: [], untracked: [] } : o.files)) as typeof _exitWorktreeHooks.fileStatus;
  _exitWorktreeHooks.stash = (o.stash ?? (() => true)) as typeof _exitWorktreeHooks.stash;
  _exitWorktreeHooks.existsSync = (() => false) as typeof _exitWorktreeHooks.existsSync;
  _exitWorktreeHooks.rmSync = (() => {}) as typeof _exitWorktreeHooks.rmSync;
  _exitWorktreeHooks.branchDeleteDelayMs = 0;
}

function session(extra: Record<string, unknown> = {}): void {
  setWorktreeSession({ worktreePath: WT, worktreeBranch: undefined, originalCwd: REPO, originalBranch: 'main', ...extra } as never);
}

const ctx = (over: Partial<ToolContext> = {}): ToolContext =>
  ({ cwd: WT, abortSignal: new AbortController().signal, ...over } as ToolContext);

beforeEach(() => { calls.length = 0; setWorktreeSession(null); });
afterEach(() => {
  Object.assign(_exitWorktreeHooks, saved);
  setWorktreeSession(null);
  mock.restoreAll();
});

describe('exit_worktree hook-driven arms', () => {
  it('caps an over-long result', () => {
    const out = capExitWorktreeResult('x'.repeat(100_001));
    assert.ok(out.endsWith('[... truncated ...]'));
  });

  it('keep: swallows a rejected cwd-changed hook; tolerates a throwing process.cwd()', async () => {
    install({});
    session();
    mock.method(process, 'cwd', () => { throw new Error('ENOENT'); });
    let fired = 0;
    const hm = { executeCwdChanged: () => { fired++; return Promise.reject(new Error('hook')); } };
    const r = await exitWorktreeTool.execute({ action: 'keep' }, ctx({ _hookManager: hm } as never));
    await new Promise((res) => setImmediate(res));
    assert.equal(fired, 1);
    assert.match(r.output, /Worktree kept/);
  });

  it('keep: a failing chdir back is tolerated when the process cwd is inside the worktree', async () => {
    install({});
    session();
    mock.method(process, 'cwd', () => WT);
    mock.method(process, 'chdir', () => { throw new Error('EACCES'); });
    const r = await exitWorktreeTool.execute({ action: 'keep' }, ctx());
    assert.match(r.output, /Returned to/);
  });

  it('stash: unknown status fails closed', async () => {
    install({ counts: null });
    session();
    const r = await exitWorktreeTool.execute({ action: 'stash' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /could not determine worktree status/);
  });

  it('stash: detached head with no session branch; session gone before teardown', async () => {
    install({ head: 'HEAD', counts: { uncommitted: 2, unpushed: 0 }, stash: () => { setWorktreeSession(null); return true; } });
    session();
    const r = await exitWorktreeTool.execute({ action: 'stash' }, ctx());
    assert.equal(r.isError, undefined, r.output);
    assert.match(r.output, /2 uncommitted files saved to a git stash/);
    assert.equal((r.metadata as { originalCwd: string }).originalCwd, WT);
  });

  it('remove/merge without discard: unknown status names the action', async () => {
    install({ counts: null });
    session();
    const rm = await exitWorktreeTool.execute({ action: 'remove' }, ctx());
    assert.match(rm.output, /force removal/);
    const mg = await exitWorktreeTool.execute({ action: 'merge' }, ctx());
    assert.match(mg.output, /force merge/);
  });

  it('remove: no file listing available; unpushed commits with no branch', async () => {
    install({ head: new Error('rev-parse failed'), counts: { uncommitted: 1, unpushed: 3 }, files: null });
    session();
    const r = await exitWorktreeTool.execute({ action: 'remove' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /1 uncommitted file and 3 unpushed commits\./);
  });

  it('remove with discard and unknown status counts nothing discarded', async () => {
    install({ counts: null });
    session();
    const r = await exitWorktreeTool.execute({ action: 'remove', discard_changes: true }, ctx());
    assert.equal(r.isError, undefined, r.output);
    assert.match(r.output, /\(no changes\)/);
  });

  it('merge refusals: detached, unknown original branch, same branch, detached main', async () => {
    install({ head: 'HEAD' });
    session();
    assert.match((await exitWorktreeTool.execute({ action: 'merge' }, ctx())).output, /detached HEAD \(no branch/);

    install({});
    session({ originalBranch: undefined });
    assert.match((await exitWorktreeTool.execute({ action: 'merge' }, ctx())).output, /original branch is unknown/);

    install({ head: 'main' });
    session();
    assert.match((await exitWorktreeTool.execute({ action: 'merge' }, ctx())).output, /both "main"/);

    install({ repoHead: new Error('detached') });
    session();
    assert.match((await exitWorktreeTool.execute({ action: 'merge' }, ctx())).output, /on "a detached HEAD"/);
  });

  it('remove: a throwing tmux teardown and a failing chdir are tolerated', async () => {
    install({});
    _exitWorktreeHooks.killTmux = (() => { throw new Error('no tmux'); }) as typeof _exitWorktreeHooks.killTmux;
    session({ tmuxSessionName: 'wt-tmux' });
    mock.method(process, 'cwd', () => WT);
    mock.method(process, 'chdir', () => { throw new Error('EACCES'); });
    const r = await exitWorktreeTool.execute({ action: 'remove' }, ctx());
    assert.equal(r.isError, undefined, r.output);
    assert.match(r.output, /Worktree removed/);
  });
});
