// The find/grep/xargs metacharacter check judges each command segment, not the sequencing around it. Found in a
// recorded demo: `env | grep -E '^(GIT|EMAIL|USER=)' || true; git config --get user.name` was refused as "Unquoted
// shell metacharacters", as were `cd src && grep -rn TODO .` and `npm test 2>&1 | grep FAIL`, while `ls; rm x` and
// `go test 2>&1 | tail -5` ran. Sequencing only joins segments that the permission layer classifies one by one, and
// destructive segments are refused by their own guards, so the check now looks for what it is for: an unquoted
// variable or command expansion spliced into a find/grep/xargs argument list.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { detectNuclearCommand, validateBashSecurity, validateShellMetacharsInCommands } from '../src/tools/bash-security';
import { CHECK_IDS } from '../src/tools/bash-security-strip-invisible-unicode';

describe('find/grep/xargs in compound commands', () => {
  for (const cmd of [
    'cd src && grep -rn TODO .',
    'npm test 2>&1 | grep FAIL',
    'grep -rn foo . && echo found',
    'grep -c TODO *.py; echo done',
    "find . -name '*.py' | xargs wc -l && echo ok",
    "env | grep -E '^(GIT|EMAIL|USER=)' || true; git config --get user.name",
    'git log --oneline | grep fix; echo done',
    'grep -E ^foo$ notes.txt',
    'grep -rn TODO src & wait',
  ]) {
    it(`runs ${JSON.stringify(cmd)}`, () => {
      const r = validateBashSecurity(cmd, { cwd: process.cwd() });
      assert.equal(r.safe, true, r.message);
    });
  }

  for (const cmd of ['xargs cmd $VAR', 'grep foo ${FILES}', 'find . -name x `id`', 'cd src && grep foo $LIST', 'ls | xargs -I{} cp {} $DEST']) {
    it(`still refuses an unquoted expansion in ${JSON.stringify(cmd)}`, () => {
      const r = validateShellMetacharsInCommands(cmd);
      assert.equal(r.safe, false);
      assert.equal(r.checkId, CHECK_IDS.SHELL_METACHARS_IN_COMMANDS);
      assert.match(r.message, /quote it/);
    });
  }

  it('accepts a quoted expansion and an escaped find terminator', () => {
    for (const cmd of ['grep -n "$HOME" notes.txt', "grep 'a;b' f", 'find . -type f -exec grep foo {} \;', "find . -exec sh -c 'rm $0' {} \;"]) {
      assert.equal(validateShellMetacharsInCommands(cmd).safe, true, cmd);
    }
  });

  it('leaves destructive segments to their own guards', () => {
    for (const cmd of ['find . ; rm -rf /', 'grep -q x f && rm -rf ~']) {
      assert.ok(!validateBashSecurity(cmd).safe || detectNuclearCommand(cmd).blocked, cmd);
    }
  });
});
