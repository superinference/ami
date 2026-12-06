import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { wildcardMatch } from '../src/permissions-bash-wildcard-match';
import { globToRegexSource } from '../src/glob-to-regex';

// Upstream changelog triage 2026-12-06: a permission rule with several wildcards froze the engine on a long
// command (regex backtracking). Red-green: the long-command test below did not finish before the linear matcher.
const reference = (pattern: string, value: string, ci: boolean): boolean => new RegExp(`^${globToRegexSource(pattern)}$`, ci ? 'si' : 's').test(value);

describe('wildcardMatch', () => {
  it('stays fast for many wildcards against a very long command', () => {
    const long = 'echo ' + 'a b c '.repeat(3000) + 'END';
    const t = Date.now();
    for (const pat of ['*a*a*a*a*a*a*a*a*Z', 'echo *a*b*a*b*a*b*a*b*a*b*a*b*Q', '* * * * * * * * * *Z']) assert.equal(wildcardMatch(pat, long), false, pat);
    assert.equal(wildcardMatch('echo *a*b*c*END', long), true);
    assert.ok(Date.now() - t < 2000, `took ${Date.now() - t}ms`);
  });
  it('agrees with the regex definition on random small inputs (escapes, newlines, case, trailing " *")', () => {
    const alphabet = ['a', 'b', ' ', '*', '\\', '\n', 'A', '.'];
    let seed = 12345;
    const rnd = (n: number): number => { seed = (seed * 1103515245 + 12345) & 0x7fffffff; return seed % n; };
    const gen = (max: number): string => Array.from({ length: rnd(max) }, () => alphabet[rnd(alphabet.length)]).join('');
    for (let i = 0; i < 4000; i++) {
      const pattern = gen(7).replace(/\0/g, '');
      const value = gen(9).replace(/\*/g, 'a');
      if (pattern === '*' || pattern.length === 0) continue;
      const ci = i % 3 === 0;
      assert.equal(wildcardMatch(pattern, value, ci), reference(pattern, value, ci), `pattern=${JSON.stringify(pattern)} value=${JSON.stringify(value)} ci=${ci}`);
    }
  });
  it('keeps the prefix rule and literal-asterisk escapes', () => {
    assert.equal(wildcardMatch('git *', 'git'), true);
    assert.equal(wildcardMatch('git *', 'git add'), true);
    assert.equal(wildcardMatch('git *', 'gitx'), false);
    assert.equal(wildcardMatch('a\\*b', 'a*b'), true);
    assert.equal(wildcardMatch('a\\*b', 'axb'), false);
    assert.equal(wildcardMatch('*rm -rf*', 'echo\nrm -rf /'), true);
  });
});
