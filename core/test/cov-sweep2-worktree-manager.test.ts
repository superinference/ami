import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { createWorktreeSession, getCurrentWorktreeSession, getWorktreeFileStatus } from '../src/worktree-manager';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sweep2-wtm-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const git = (cwd: string, ...a: string[]) => execFileSync('git', a, { cwd, stdio: 'pipe', env: { ...process.env, GIT_CONFIG_NOSYSTEM: '1' } }).toString();

describe('createWorktreeSession', () => {
  it('rethrows a failed worktree add and leaves no worktree dir behind', () => {
    const repo = path.join(root, 'unborn');
    fs.mkdirSync(repo);
    git(repo, 'init', '-q');
    const before = getCurrentWorktreeSession();
    assert.throws(() => createWorktreeSession(repo, 'zeta-fail'));
    assert.equal(fs.existsSync(path.join(repo, '.ami', 'worktrees', 'zeta-fail')), false);
    assert.equal(getCurrentWorktreeSession(), before);
  });
});

describe('getWorktreeFileStatus', () => {
  it('splits tracked, renamed and untracked paths', () => {
    const repo = path.join(root, 'status');
    fs.mkdirSync(repo);
    git(repo, 'init', '-q');
    git(repo, '-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '--allow-empty', '-m', 'i');
    fs.writeFileSync(path.join(repo, 'a.txt'), 'a');
    git(repo, 'add', 'a.txt');
    git(repo, '-c', 'user.email=t@t', '-c', 'user.name=t', 'commit', '-q', '-m', 'a');
    git(repo, 'mv', 'a.txt', 'b.txt');
    fs.writeFileSync(path.join(repo, 'new.txt'), 'n');
    const st = getWorktreeFileStatus(repo)!;
    assert.deepEqual(st, { tracked: ['b.txt'], untracked: ['new.txt'] });
  });
});
