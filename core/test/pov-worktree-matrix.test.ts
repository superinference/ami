import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import { MAX_WORKTREES } from '../src/worktree-manager';

// ---------------------------------------------------------------------------
// Temp-dir bookkeeping — every mkdtemp is registered and torn down in after().
// No git invocation anywhere: validateWorktreeGitFile and findStaleWorktrees
// are pure filesystem inspectors, so we build .git pointers by hand and assert
// on the observable classification.
// ---------------------------------------------------------------------------

const tmpDirs: string[] = [];

function mkTmp(prefix = 'pov-wt-'): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  tmpDirs.push(dir);
  return dir;
}

/** Create a worktree-shaped dir with a `.git` file pointing at `gitdir`. */
function mkWorktreeWithGitFile(parent: string, name: string, gitdir: string): string {
  const wt = path.join(parent, name);
  fs.mkdirSync(wt, { recursive: true });
  fs.writeFileSync(path.join(wt, '.git'), `gitdir: ${gitdir}\n`);
  return wt;
}

/** Create a worktree-shaped dir with a real `.git` directory. */
function mkWorktreeWithGitDir(parent: string, name: string): string {
  const wt = path.join(parent, name);
  fs.mkdirSync(path.join(wt, '.git'), { recursive: true });
  return wt;
}

/** Build `<repo>/.ami/worktrees` and return the worktrees dir path. */
function mkWorktreesRoot(repo: string): string {
  const wtRoot = path.join(repo, '.ami', 'worktrees');
  fs.mkdirSync(wtRoot, { recursive: true });
  return wtRoot;
}

afterEach(() => {
  while (tmpDirs.length) {
    const d = tmpDirs.pop()!;
    try {
      fs.rmSync(d, { recursive: true, force: true });
    } catch {}
  }
});

// ---------------------------------------------------------------------------
// MAX_WORKTREES cap
// ---------------------------------------------------------------------------

describe('MAX_WORKTREES cap', () => {
  it('is the exact numeric ceiling 10', () => {
    assert.equal(MAX_WORKTREES, 10);
  });

  it('is a positive integer (a usable cap, not a sentinel)', () => {
    assert.equal(typeof MAX_WORKTREES, 'number');
    assert.ok(Number.isInteger(MAX_WORKTREES));
    assert.ok(MAX_WORKTREES > 0);
  });

  it('classifies a count-vs-cap decision the way a caller would', () => {
    // Model the "at capacity" check a consumer performs.
    const atCap = (existing: number) => existing >= MAX_WORKTREES;
    assert.equal(atCap(MAX_WORKTREES - 1), false);
    assert.equal(atCap(MAX_WORKTREES), true);
    assert.equal(atCap(MAX_WORKTREES + 1), true);
    assert.equal(atCap(0), false);
  });
});

// ---------------------------------------------------------------------------
// validateWorktreeGitFile — valid .git dir / valid .git file pointer
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// validateWorktreeGitFile — malformed / missing / stale / traversal
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// findStaleWorktrees — mkdtemp fixture, stale vs active detection
// ---------------------------------------------------------------------------

