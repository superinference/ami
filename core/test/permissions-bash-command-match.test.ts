import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { matchBashPattern, bashCommandArgLeaksValue } from '../src/permissions';

describe('permissions-bash-command-match', () => {
  it('matchBashPattern allow requires every compound sub-command to match', () => {
    assert.equal(matchBashPattern('git status', 'git status', 'allow'), true);
    assert.equal(matchBashPattern('git status', 'git status && git status', 'allow'), true);
    assert.equal(matchBashPattern('git status', 'git status && rm -rf /', 'allow'), false);
  });

  it('matchBashPattern deny matches any sub-command in a chain', () => {
    assert.equal(matchBashPattern('rm *', 'git status && rm x', 'deny'), true);
    assert.equal(matchBashPattern('rm *', 'git status && git diff', 'deny'), false);
  });

  it('bashCommandArgLeaksValue distinguishes safe env from secrets in args', () => {
    assert.equal(bashCommandArgLeaksValue('echo $NODE_ENV'), false);
    assert.equal(bashCommandArgLeaksValue('echo $ANTHROPIC_API_KEY'), true);
    assert.equal(bashCommandArgLeaksValue('for f in *.ts; do cat "$f"; done'), false);
  });
});
