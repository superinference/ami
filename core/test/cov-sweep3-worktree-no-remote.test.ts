import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { removeWorktreeIfClean, setupIsolatedWorktree } from '../src/tools/task-agent-spawn-guards';

const tmps: string[] = [];
after(() => { for (const d of tmps) fs.rmSync(d, { recursive: true, force: true }); });

function git(cwd: string, ...args: string[]): string {
  return execFileSync('git', args, { cwd, encoding: 'utf-8', stdio: ['ignore', 'pipe', 'ignore'] }).trim();
}

function freshRepo(): string {
  const repo = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep3-wt-'));
  tmps.push(repo);
  git(repo, 'init', '-q', '-b', 'main');
  git(repo, 'config', 'user.email', 't@example.com');
  git(repo, 'config', 'user.name', 't');
  git(repo, 'config', 'commit.gpgsign', 'false');
  fs.writeFileSync(path.join(repo, 'a.txt'), 'a\n');
  fs.writeFileSync(path.join(repo, '.gitignore'), '.ami/\n');
  git(repo, 'add', '.');
  git(repo, 'commit', '-q', '-m', 'init');
  return repo;
}

describe('removeWorktreeIfClean in a repository without a remote', () => {
  it('removes a change-free isolated worktree (base commits are not the agent\'s work)', async () => {
    const repo = freshRepo();
    const wt = setupIsolatedWorktree(repo, 'sweep3-clean');
    assert.ok(fs.existsSync(wt));
    assert.equal(await removeWorktreeIfClean(repo, wt, 0), true);
    assert.equal(fs.existsSync(wt), false);
  });

  it('keeps a worktree holding a commit the agent made', async () => {
    const repo = freshRepo();
    const wt = setupIsolatedWorktree(repo, 'sweep3-commit');
    fs.writeFileSync(path.join(wt, 'b.txt'), 'b\n');
    git(wt, 'add', 'b.txt');
    git(wt, '-c', 'user.email=t@example.com', '-c', 'user.name=t', 'commit', '-q', '-m', 'agent work');
    assert.equal(await removeWorktreeIfClean(repo, wt, 0), false);
    assert.ok(fs.existsSync(wt));
  });

  it('keeps a worktree when the base HEAD cannot be read', async () => {
    const repo = freshRepo();
    const wt = setupIsolatedWorktree(repo, 'sweep3-nobase');
    const notRepo = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep3-norepo-'));
    tmps.push(notRepo);
    assert.equal(await removeWorktreeIfClean(notRepo, wt, 0), false);
    assert.ok(fs.existsSync(wt));
  });
});
