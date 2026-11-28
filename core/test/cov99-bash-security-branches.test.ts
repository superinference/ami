/** Classification-only edge cases: nothing here is ever executed. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  extractCommandPaths, detectGhExfiltration, detectSymlinkCreateCompound, detectCdSensitiveDesync, detectUnsafeWrapperFlags,
} from '../src/tools/bash-security';

describe('command path extraction', () => {
  it('treats everything after the end-of-options marker as a path', () => {
    const paths = extractCommandPaths('grep needle -- -weird.txt other.txt');
    assert.ok(paths.includes('-weird.txt'), paths.join(','));
    assert.ok(paths.includes('other.txt'));
  });
});

describe('wrapper and environment prefixes', () => {
  it('ignores segments that are only environment assignments', () => {
    assert.equal(detectGhExfiltration('FOO=1 BAR=2 ; echo gh').blocked, false);
    assert.equal(detectUnsafeWrapperFlags('').blocked, false);
  });
});

describe('link creation followed by another command', () => {
  const escalates = (c: string) => detectSymlinkCreateCompound(c).escalate;
  it('recognises link-making copies and ignores plain ones', () => {
    assert.equal(escalates('X=1 cp --symbolic-link a b && cat b'), true);
    assert.equal(escalates('cp --verbose -s a b && cat b'), true);
    assert.equal(escalates('cp --verbose a b && cat b'), false);
    assert.equal(escalates('cp -- -s b && cat b'), false);
  });
});

describe('directory changes before relative operands', () => {
  it('only escalates when a relative file operand follows', () => {
    assert.equal(detectCdSensitiveDesync('cd ~/.ssh && ; && X=1 rm "" -f a=b notes.txt').escalate, true);
    assert.equal(detectCdSensitiveDesync('cd ~/.ssh && X=1 rm "" -f a=b').escalate, false);
  });
});
