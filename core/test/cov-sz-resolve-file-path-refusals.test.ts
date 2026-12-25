import { describe, it, after, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { resolveFilePath } from '../src/tools/tool-utils-resolve-file-path';
import { _toolUtilsHooks, resolveDeepestExistingAncestor, isWithinWorkspaceRoots } from '../src/tools/tool-utils-resolve-deepest-existing-ancestor';

const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-rfp-')));
after(() => {
  try { fs.chmodSync(path.join(root, 'locked'), 0o700); } catch { /* none */ }
  fs.rmSync(root, { recursive: true, force: true });
});

describe('resolveFilePath — fail-closed refusals', () => {
  it('refuses a path whose containment cannot be verified (EACCES)', { skip: process.getuid?.() === 0 }, () => {
    const locked = path.join(root, 'locked');
    fs.mkdirSync(path.join(locked, 'inner'), { recursive: true });
    fs.chmodSync(locked, 0o000);
    const r = resolveFilePath(path.join(locked, 'inner', 'f.txt'), root);
    fs.chmodSync(locked, 0o700);
    assert.match(r.error?.output ?? '', /cannot verify containment .*\(EACCES\) — refused/);
  });

  it('refuses a new-file path whose ancestor walk hits a symlink loop', () => {
    const rp = mock.method(_toolUtilsHooks, 'realpathSync', () => { throw Object.assign(new Error('loop'), { code: 'ELOOP' }); });
    try {
      const r = resolveFilePath(path.join(root, 'nope', 'new.txt'), root);
      assert.match(r.error?.output ?? '', /symlink loop — refused/);
    } finally {
      rp.mock.restore();
    }
  });

  it('refuses when the ancestor walk fails without an errno code', () => {
    const rp = mock.method(_toolUtilsHooks, 'realpathSync', () => { throw new Error('odd'); });
    try {
      const r = resolveFilePath(path.join(root, 'nope', 'new.txt'), root);
      assert.match(r.error?.output ?? '', /\(UNKNOWN\) — refused/);
    } finally {
      rp.mock.restore();
    }
  });
});

describe('resolveDeepestExistingAncestor', () => {
  it('falls back to the logical path when nothing on the way to the root resolves', () => {
    const rp = mock.method(_toolUtilsHooks, 'realpathSync', () => { throw Object.assign(new Error('gone'), { code: 'ENOENT' }); });
    try {
      const p = path.join(root, 'a', 'b');
      assert.deepEqual(resolveDeepestExistingAncestor(p), { kind: 'resolved', path: p });
    } finally {
      rp.mock.restore();
    }
  });
  it('the default existsSync hook reports real paths', () => {
    assert.equal(_toolUtilsHooks.existsSync(root), true);
    assert.equal(_toolUtilsHooks.existsSync(path.join(root, 'missing')), false);
  });
});

describe('isWithinWorkspaceRoots', () => {
  it('compares the filesystem root by itself', () => {
    assert.equal(isWithinWorkspaceRoots('/', '/'), true);
  });
});
