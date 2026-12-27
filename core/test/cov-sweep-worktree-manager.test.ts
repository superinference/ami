/**
 * worktree-manager edge arms: git argv classification of symbolic-ref writes
 * and bare subcommands, HEAD labels read off disk, and listWorktrees ordering
 * with the current worktree in the middle of the list.
 */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { classifyGitCommand, readGitHeadLabelFromDisk, listWorktrees } from '../src/worktree-manager';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sweep-wtm-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

describe('classifyGitCommand', () => {
  it('treats every symbolic-ref write flag as a non-read', () => {
    for (const f of ['-d', '--delete', '-m']) {
      assert.equal(classifyGitCommand(['symbolic-ref', f, 'HEAD']), 'other', f);
    }
  });

  it('classifies a bare action subcommand by whether its bare form reads', () => {
    assert.equal(classifyGitCommand(['remote']), 'read');
    assert.equal(classifyGitCommand(['worktree']), 'other');
  });
});

describe('readGitHeadLabelFromDisk', () => {
  const repoWith = (head: string): string => {
    const d = fs.mkdtempSync(path.join(root, 'head-'));
    fs.mkdirSync(path.join(d, '.git'));
    fs.writeFileSync(path.join(d, '.git', 'HEAD'), head + '\n');
    return d;
  };

  it('labels a branch, a detached sha, and a non-repo', () => {
    assert.equal(readGitHeadLabelFromDisk(repoWith('ref: refs/heads/sweep-branch')), 'sweep-branch');
    assert.equal(readGitHeadLabelFromDisk(repoWith('a'.repeat(40))), 'HEAD@aaaaaaaaaaaa');
    const plain = fs.mkdtempSync(path.join(root, 'plain-'));
    assert.equal(readGitHeadLabelFromDisk(plain), '');
  });
});

describe('listWorktrees', () => {
  it('puts the current worktree first and sorts the rest by path', () => {
    const repo = path.join(root, 'repo');
    fs.mkdirSync(repo);
    const git = (cwd: string, ...args: string[]) =>
      execFileSync('git', ['-c', 'user.email=t@t', '-c', 'user.name=t', '-c', 'init.defaultBranch=main', ...args], { cwd, stdio: 'pipe' });
    git(repo, 'init', '-q');
    git(repo, 'commit', '-q', '--allow-empty', '-m', 'init');
    const a = path.join(root, 'wt-a');
    const b = path.join(root, 'wt-b');
    git(repo, 'worktree', 'add', '-q', '-b', 'ba', a);
    git(repo, 'worktree', 'add', '-q', '-b', 'bb', b);
    const list = listWorktrees(a);
    assert.equal(list.length, 3);
    assert.equal(fs.realpathSync(list[0].path), fs.realpathSync(a));
    assert.equal(list[0].isCurrent, true);
    assert.deepEqual(list.slice(1).map(w => w.isCurrent), [false, false]);
    const rest = list.slice(1).map(w => w.path);
    assert.deepEqual(rest, [...rest].sort((x, y) => x.localeCompare(y)));
  });
});
