import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { globToRegexSource } from '../src/glob-to-regex';

const matches = (pattern: string, input: string): boolean => new RegExp(`^${globToRegexSource(pattern)}$`).test(input);

describe('globToRegexSource', () => {
  it('turns an unescaped star into a wildcard', () => {
    assert.ok(matches('git *-v', 'git add -v'));
    assert.ok(!matches('git *-v', 'hg add -v'));
  });

  it('keeps an escaped star literal', () => {
    assert.ok(matches('a\\*b', 'a*b'));
    assert.ok(!matches('a\\*b', 'axb'));
  });

  it('keeps an escaped backslash literal and a lone backslash literal', () => {
    assert.ok(matches('a\\\\b', 'a\\b'));
    assert.ok(matches('a\\qb', 'a\\qb'));
  });

  it('escapes other regex metacharacters', () => {
    assert.ok(matches('a.b(c)+[d]?', 'a.b(c)+[d]?'));
    assert.ok(!matches('a.b', 'axb'));
    assert.ok(matches('{x}$^|', '{x}$^|'));
  });

  it('makes a sole trailing " *" optional so the bare command matches too', () => {
    assert.ok(matches('git *', 'git'));
    assert.ok(matches('git *', 'git add'));
    assert.ok(!matches('git *', 'gitx'));
  });

  it('keeps multi-wildcard patterns strict', () => {
    assert.ok(!matches('* run *', ' run'));
    assert.ok(matches('* run *', 'npm run build'));
  });
});
