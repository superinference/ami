import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as os from 'os';
import * as path from 'path';
import { expandPath } from '../src/utils/path';

// ---------------------------------------------------------------------------
// expandPath — additional edge cases
// ---------------------------------------------------------------------------

describe('expandPath – additional edge cases', () => {
  it('handles ~/ with trailing slash', () => {
    const result = expandPath('~/', '/tmp');
    assert.equal(result, os.homedir() + path.sep);
  });

  it('handles path starting with ~\\ on posix', () => {
    const result = expandPath('~\\Documents', '/tmp');
    assert.ok(result.includes(os.homedir()));
  });

  it('handles empty relative path', () => {
    const result = expandPath('', '/home/user/project');
    assert.equal(result, path.resolve('/home/user/project', ''));
  });

  it('handles deeply nested relative path', () => {
    const result = expandPath('a/b/c/d/e/f.txt', '/home/user');
    assert.equal(result, path.resolve('/home/user', 'a/b/c/d/e/f.txt'));
  });

  it('handles .. traversal', () => {
    const result = expandPath('../sibling/file.txt', '/home/user/project');
    assert.equal(result, path.resolve('/home/user/sibling/file.txt'));
  });

  it('normalizes double separators', () => {
    const result = expandPath('/home//user///project', '/tmp');
    assert.equal(result, path.normalize('/home/user/project'));
  });
});

// ---------------------------------------------------------------------------
// isPathSafe — additional edge cases
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// toRelativePath — additional edge cases
// ---------------------------------------------------------------------------

