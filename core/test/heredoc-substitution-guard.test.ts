// Here-doc bodies and command substitution. An unquoted delimiter (`<<EOF`) expands `$(…)` and backticks in the
// body, so the permission layer must judge them like any other substitution; a quoted delimiter (`<<'EOF'`) keeps
// the body literal, so nothing in it is judged as a command.
//
// Safe by construction: every command here is only a string passed to PermissionManager.check or the splitter,
// which never spawn anything.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  splitCommandSubstitutions, readHeredocOperator, findHeredocBody, SUBSTITUTION_PLACEHOLDER as P,
} from '../src/tools/bash-command-substitution';
import { PermissionManager } from '../src/permissions';
import type { PermissionMode } from '../src/permission-modes';

const MODES = ['auto-allow', 'auto', 'bypassPermissions', 'ask', 'acceptEdits', 'deny-all'] as PermissionMode[];
const check = (mode: PermissionMode, command: string) => new PermissionManager(mode).check('bash', { command });

describe('unquoted here-doc substitutions are judged like the plain form', () => {
  const pairs: Array<[string, string]> = [
    ['echo $(rm -rf /)', 'cat <<EOF\n$(rm -rf /)\nEOF'],
    ['echo `rm -rf ~`', 'cat <<EOF\n`rm -rf ~`\nEOF'],
    ['echo $(rm -rf /)', 'cat <<-EOF\n\t$(rm -rf /)\n\tEOF'],
    ['echo "$(rm -rf /)"', 'x "$(cat <<EOF\n$(rm -rf /)\nEOF\n)"'],
  ];
  for (const mode of MODES) {
    for (const [plain, heredoc] of pairs) {
      it(`${mode}: ${JSON.stringify(heredoc)}`, async () => {
        const p = await check(mode, plain);
        if (p === 'deny') assert.equal(await check(mode, heredoc), 'deny');
      });
    }
  }
});

describe('quoted delimiters keep the body literal', () => {
  const commit = 'git commit -m "$(cat <<\'EOF\'\nFix the parser (it broke) $(not run)\nEOF\n)"';
  for (const mode of ['auto-allow', 'bypassPermissions', 'auto'] as PermissionMode[]) {
    it(`${mode}: the quoted git-commit form is allowed without a prompt`, async () => {
      assert.equal(await check(mode, commit), 'allow');
    });
  }
  it('splits the quoted commit form without judging its body', () => {
    const split = splitCommandSubstitutions(commit);
    assert.ok(split);
    assert.equal(split.outer, `git commit -m "${P}"`);
    assert.deepEqual(splitCommandSubstitutions(split.inner[0]!)?.inner, []);
  });
  it("auto-allow: a command whose split equals itself terminates (echo '$(x)')", async () => {
    assert.equal(await check('auto-allow', "echo '$(x)'"), 'allow');
  });
});

describe('splitCommandSubstitutions with here-docs', () => {
  const cases: Array<[string, { outer: string; inner: string[] } | null]> = [
    ['cat <<EOF\n$(id)\nEOF', { outer: `cat <<EOF\n${P}\nEOF`, inner: ['id'] }],
    ['cat <<EOF\na `date` b\nEOF', { outer: `cat <<EOF\na ${P} b\nEOF`, inner: ['date'] }],
    ["cat <<'EOF'\n$(id)\nEOF", { outer: "cat <<'EOF'\n$(id)\nEOF", inner: [] }],
    ['cat <<"EOF"\n$(id)\nEOF', { outer: 'cat <<"EOF"\n$(id)\nEOF', inner: [] }],
    ['cat <<\\EOF\n$(id)\nEOF', { outer: 'cat <<\\EOF\n$(id)\nEOF', inner: [] }],
    ["cat <<A <<'B'\n$(x)\nA\n$(y)\nB\necho $(z)", { outer: `cat <<A <<'B'\n${P}\nA\n$(y)\nB\necho ${P}`, inner: ['x', 'z'] }],
    ['cat <<EOF\n\\$(literal) it\'s\nEOF', { outer: 'cat <<EOF\n\\$(literal) it\'s\nEOF', inner: [] }],
    ['cat <<< "$(x)"', { outer: `cat <<< "${P}"`, inner: ['x'] }],
    ['cat <<EOF\n$(id)\n', null],
    ['cat <<EOF', null],
    ['# <<EOF\n$(id)\nEOF', null],
    ['echo `cat <<EOF`', null],
    ['(( a << 2 )); echo $(x)', null],
    ["echo $'a' <<EOF\nEOF", null],
    ['cat <<$X\nbody\n$X', null],
    ['cat <<EOF\nEOF)\n$(x)\nEOF', null],
    ['cat <<EOF\n$(printf "x\nEOF', null],
    ['cat <<EOF\n`x\nEOF', null],
    ['cat <<EOF\n$((1+1))\nEOF', null],
    ['cat <<EOF\n`printf \\x`\nEOF', null],
    ['cat <<EOF\n$(case x in x) y;; esac)\nEOF', null],
    ['x=$(cat <<EOF\n$(id)\nEOF\n)', { outer: `x=${P}`, inner: ['cat <<EOF\n$(id)\nEOF'] }],
    ["x=$(cat <<'E'\n) ' (\nE\n)", { outer: `x=${P}`, inner: ["cat <<'E'\n) ' (\nE"] }],
    ['x=$(cat <<E)', null],
    ['x=$(cat <<E\nno close)', null],
    ['x=$(echo # c <<E\n)', null],
    ['x=$(echo # c)\n<<E', null],
    ['x=$(cat <<$Y\n)', null],
    ['x=$(echo `cat <<E`)', null],
  ];
  for (const [command, want] of cases) {
    it(JSON.stringify(command), () => {
      const got = splitCommandSubstitutions(command);
      if (want === null) assert.equal(got, null);
      else {
        assert.ok(got);
        assert.equal(got.outer, want.outer);
        assert.deepEqual(got.inner, want.inner);
      }
    });
  }
  it('marks here-doc substitutions as sitting where a quote-skipping scanner does not look', () => {
    assert.deepEqual(splitCommandSubstitutions('cat <<EOF\n$(id)\nEOF')?.bodies, [{ body: 'id', quoted: true }]);
  });
});

describe('readHeredocOperator / findHeredocBody', () => {
  it('reads delimiters and their quoting', () => {
    assert.deepEqual(readHeredocOperator('<<-  E"O"F x', 0), { heredoc: { delimiter: 'EOF', quoted: true, stripTabs: true }, end: 10 });
    assert.deepEqual(readHeredocOperator('<<EOF', 0)?.heredoc, { delimiter: 'EOF', quoted: false, stripTabs: false });
    assert.equal(readHeredocOperator('<< ', 0), null);
    assert.equal(readHeredocOperator("<<'EOF", 0), null);
    assert.equal(readHeredocOperator("<<'E\nF'", 0), null);
    assert.equal(readHeredocOperator('<<\\', 0), null);
    assert.equal(readHeredocOperator('<<`x`', 0), null);
  });
  it('finds the body up to the delimiter line', () => {
    const s = 'a\nb\nEOF\nrest';
    assert.deepEqual(findHeredocBody(s, 0, { delimiter: 'EOF', quoted: false, stripTabs: false }), { bodyStart: 0, bodyEnd: 4, end: 7 });
    assert.equal(findHeredocBody('a\nEOF;', 0, { delimiter: 'EOF', quoted: false, stripTabs: false }), null);
    assert.equal(findHeredocBody('a\n', 0, { delimiter: 'EOF', quoted: false, stripTabs: false }), null);
  });
});
