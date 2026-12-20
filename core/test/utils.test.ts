import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as os from 'os';
import * as path from 'path';

import { expandPath } from '../src/utils/path';
import { estimateTokens } from '../src/utils/tokens';

// ---------------------------------------------------------------------------
// expandPath
// ---------------------------------------------------------------------------
describe('expandPath', () => {
  const cwd = '/home/user/project';

  it('expands ~ to home directory', () => {
    const result = expandPath('~/Documents/file.txt', cwd);
    assert.equal(result, path.join(os.homedir(), 'Documents/file.txt'));
  });

  it('expands bare ~ to home directory', () => {
    const result = expandPath('~', cwd);
    assert.equal(result, os.homedir());
  });

  it('resolves relative paths against cwd', () => {
    const result = expandPath('src/main.ts', cwd);
    assert.equal(result, path.resolve(cwd, 'src/main.ts'));
  });

  it('leaves absolute paths unchanged (normalized)', () => {
    const result = expandPath('/usr/bin/node', cwd);
    assert.equal(result, '/usr/bin/node');
  });

  it('normalizes paths with ..', () => {
    const result = expandPath('src/../lib/util.ts', cwd);
    assert.equal(result, path.resolve(cwd, 'lib/util.ts'));
  });

  it('normalizes paths with redundant separators', () => {
    const result = expandPath('/usr//bin///node', cwd);
    assert.equal(result, '/usr/bin/node');
  });

  it('handles . as relative path', () => {
    const result = expandPath('.', cwd);
    assert.equal(result, path.normalize(cwd));
  });

  it('handles ./file relative paths', () => {
    const result = expandPath('./file.txt', cwd);
    assert.equal(result, path.resolve(cwd, 'file.txt'));
  });
});

// ---------------------------------------------------------------------------
// isPathSafe
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// toRelativePath
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// estimateTokens
// ---------------------------------------------------------------------------
describe('estimateTokens', () => {
  it('returns 0 for empty string', () => {
    assert.equal(estimateTokens(''), 0);
  });

  it('estimates tokens based on ~4 chars per token', () => {
    // 20 characters should be ~5 tokens
    assert.equal(estimateTokens('12345678901234567890'), 5);
  });

  it('rounds up for partial tokens', () => {
    // 1 character should be 1 token (ceil(1/4))
    assert.equal(estimateTokens('a'), 1);
    // 5 characters should be 2 tokens (ceil(5/4))
    assert.equal(estimateTokens('abcde'), 2);
  });

  it('handles longer text', () => {
    const text = 'a'.repeat(400); // 400 chars = 100 tokens
    assert.equal(estimateTokens(text), 100);
  });
});

// ---------------------------------------------------------------------------
// truncateToTokenLimit
// ---------------------------------------------------------------------------
