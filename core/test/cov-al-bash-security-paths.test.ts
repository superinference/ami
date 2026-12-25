/** extract-command-paths arms: `--` end-of-options in grep, touch/mkdir create targets. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { collectCreateOrWriteTargets, extractCommandPaths } from '../src/tools/bash-security-extract-command-paths';

describe('bash path extraction', () => {
  it('treats every operand after -- as a grep file path', () => {
    const paths = extractCommandPaths('grep -n needle -- -weird-file other.txt');
    assert.ok(paths.includes('-weird-file'));
    assert.ok(paths.includes('other.txt'));
  });

  it('counts touch/mkdir operands (behind sudo/env/assignments) as create targets', () => {
    const t = collectCreateOrWriteTargets('sudo FOO=1 env touch "a.txt" -c; /bin/mkdir -p .git/hooks && ls x');
    assert.ok(t.includes('a.txt'));
    assert.ok(t.includes('.git/hooks'));
    assert.ok(!t.includes('-p') && !t.includes('-c'));
    assert.ok(!t.includes('x'));
  });
});
