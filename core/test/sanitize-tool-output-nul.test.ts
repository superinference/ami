import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { sanitizeToolOutput } from '../src/tools/bash-security-detect-eval-like-builtins';

describe('sanitizeToolOutput: NUL bytes', () => {
  it('spells each NUL as \\0 so no raw NUL reaches the transcript', () => {
    const out = sanitizeToolOutput('./a.txt\x00./b c.txt\x00');
    assert.equal(out, './a.txt\\0./b c.txt\\0');
    assert.equal(out.includes('\x00'), false);
  });
  it('leaves output without NUL bytes unchanged', () => {
    assert.equal(sanitizeToolOutput('plain\nlines'), 'plain\nlines');
  });
});
