import { describe, it, after, mock, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import * as child_process from 'child_process';
import {
  _fetchHeadLockHooks,
  _tmuxHooks,
  cleanupStaleWorktrees,
  copyWorktreeIncludes,
  countWorktreeChanges,
  removeSessionWorktreeIfClean,
  withFetchHeadLock,
} from '../src/worktree-manager';
import type { WorktreeSession } from '../src/worktree-manager-parse-pr-reference';

const dirs: string[] = [];
function tmp(prefix = 'cov-orch-wt-'): string {
  const d = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), prefix)));
  dirs.push(d);
  return d;
}
after(() => {
  for (const d of dirs) {
    try { child_process.execSync(`chmod -R u+w "${d}"`, { stdio: 'ignore' }); } catch { /* ignore */ }
    fs.rmSync(d, { recursive: true, force: true });
  }
});
afterEach(() => mock.restoreAll());

const git = (args: string, cwd: string) =>
  child_process.execSync(`git ${args}`, { cwd, encoding: 'utf-8', stdio: 'pipe' }).trim();

function repoWithRemote(): string {
  const repo = tmp();
  const remote = tmp('cov-orch-wt-remote-');
  git('init -q -b main', repo);
  git('config user.email t@t.t', repo);
  git('config user.name t', repo);
  fs.writeFileSync(path.join(repo, 'a.txt'), 'hi\n');
  git('add -A', repo);
  git('commit -qm init', repo);
  git('init -q --bare', remote);
  git(`remote add origin "${remote}"`, repo);
  git('push -q origin main', repo);
  return repo;
}

describe('withFetchHeadLock — held lock past the deadline', () => {
  it('runs the callback unlocked once the wait deadline has passed', () => {
    const dir = tmp();
    const key = path.join(dir, 'FETCH_HEAD');
    fs.writeFileSync(`${key}.ami-lock`, '');
    const real = Date.now();
    let calls = 0;
    // 1st read sets the deadline in the past; later reads see a fresh (not stale) lock.
    mock.method(Date, 'now', () => (calls++ === 0 ? real - 3 * 60_000 : real));
    mock.method(_fetchHeadLockHooks, 'openSync', (() => {
      throw Object.assign(new Error('exists'), { code: 'EEXIST' });
    }) as typeof fs.openSync);
    assert.equal(withFetchHeadLock(key, () => 'ran'), 'ran');
    assert.ok(fs.existsSync(`${key}.ami-lock`), 'a fresh foreign lock is not stolen');
  });
});

describe('countWorktreeChanges — unreachable base commit', () => {
  it('falls back to the remote-based count', () => {
    const repo = repoWithRemote();
    const res = countWorktreeChanges(repo, repo, { baseCommit: 'a'.repeat(40) });
    assert.deepEqual(res, { uncommitted: 0, unpushed: 0 });
  });
});

describe('cleanupStaleWorktrees — unreadable entries and marker', () => {
  it('skips a dangling entry for retention and tolerates an unwritable throttle marker', () => {
    const cwd = tmp();
    const wtDir = path.join(cwd, '.ami', 'worktrees');
    fs.mkdirSync(path.join(wtDir, 'keep'), { recursive: true });
    fs.symlinkSync(path.join(cwd, 'missing-target'), path.join(wtDir, 'dangling'));
    fs.chmodSync(wtDir, 0o555);
    try {
      const res = cleanupStaleWorktrees(cwd, 30, { retentionCount: 1, throttle: true });
      assert.deepEqual(res, { cleaned: [], failed: [] });
      assert.ok(!fs.existsSync(path.join(wtDir, '.last-cleanup')));
    } finally {
      fs.chmodSync(wtDir, 0o755);
    }
  });
});

describe('removeSessionWorktreeIfClean', () => {
  it('returns false when git cannot remove the worktree', () => {
    const repo = repoWithRemote();
    const session = {
      worktreePath: repo,
      originalCwd: tmp(), // not a git repo: `worktree remove` fails there
      worktreeName: 'x',
      worktreeBranch: 'main',
      originalHeadCommit: git('rev-parse HEAD', repo),
    } as WorktreeSession;
    assert.equal(removeSessionWorktreeIfClean(session), false);
    assert.ok(fs.existsSync(repo));
  });

  it('removes a clean worktree even when killing its tmux session throws', () => {
    const repo = repoWithRemote();
    const wt = path.join(repo, '.ami', 'worktrees', 'clean');
    git(`worktree add -q -b ami/clean "${wt}" HEAD`, repo);
    const runMock = mock.method(_tmuxHooks, 'run', () => { throw new Error('tmux gone'); });
    const session = {
      worktreePath: wt,
      originalCwd: repo,
      worktreeName: 'clean',
      worktreeBranch: 'ami/clean',
      originalHeadCommit: git('rev-parse HEAD', repo),
      tmuxSessionName: 'ami-clean',
    } as WorktreeSession;
    assert.equal(removeSessionWorktreeIfClean(session), true);
    assert.equal(fs.existsSync(wt), false);
    assert.equal(runMock.mock.callCount(), 1);
  });
});

describe('copyWorktreeIncludes — per-file copy failure', () => {
  it('skips a gitignored file whose target directory cannot be created', () => {
    const repo = repoWithRemote();
    fs.writeFileSync(path.join(repo, '.gitignore'), 'conf/\n.env\n');
    fs.mkdirSync(path.join(repo, 'conf'));
    fs.writeFileSync(path.join(repo, 'conf', 'secret.env'), 'S=1\n');
    fs.writeFileSync(path.join(repo, '.env'), 'E=1\n');
    fs.writeFileSync(path.join(repo, '.worktreeinclude'), 'conf\n.env\n');
    const wt = tmp();
    fs.writeFileSync(path.join(wt, 'conf'), 'a file where a directory is needed');
    const copied = copyWorktreeIncludes(repo, wt);
    assert.deepEqual(copied, ['.env']);
    assert.equal(fs.readFileSync(path.join(wt, '.env'), 'utf8'), 'E=1\n');
  });
});
