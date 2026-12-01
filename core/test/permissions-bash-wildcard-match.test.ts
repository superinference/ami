import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { wildcardMatch, matchPattern, matchRootedFileRulePattern } from '../src/permissions-bash-wildcard-match';
import { DEFAULT_MAX_PATTERN_LENGTH } from '../src/safe-regex';

describe('permissions-bash-wildcard-match', () => {
  it('matchPattern treats * as match-all and respects exact equality', () => {
    assert.equal(matchPattern('*', 'any command'), true);
    assert.equal(matchPattern('git status', 'git status'), true);
    assert.equal(matchPattern('git status', 'git diff'), false);
  });

  it('refuses over-length patterns before compiling regex', () => {
    const huge = 'a'.repeat(DEFAULT_MAX_PATTERN_LENGTH + 1);
    assert.equal(wildcardMatch(huge, 'anything'), false);
    const atCap = 'x'.repeat(DEFAULT_MAX_PATTERN_LENGTH);
    assert.equal(wildcardMatch(atCap, atCap), true);
  });

  it('matchRootedFileRulePattern returns null for root-agnostic patterns', () => {
    assert.equal(matchRootedFileRulePattern('*.ts', '/tmp/foo.ts'), null);
    assert.equal(matchRootedFileRulePattern('./src/**', '/proj/src/a.ts'), null);
  });
});
