/** Pure classification helpers; no command in this file is ever executed. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  tildeExpandsInAssignmentValue, detectAssignmentTildeExpansion, expandOutsideQuotes, resolveCwdReentry,
  resolveEscapingPathToCwdRelative, matchesResolvedGitInternal,
} from '../src/tools/bash-security-detect-git-worktree-escape';
import { stripHeredocBodies, extractSedExpressions } from '../src/tools/bash-security-strip-heredoc-bodies';
import {
  isReadOnlyPowerShellCommand, isAcceptEditsPowerShellWrite, extractPowerShellCommandPaths, powershellCommandIsSafe,
} from '../src/tools/powershell-security';

describe('tilde expansion in assignments', () => {
  it('respects escapes and quotes', () => {
    assert.equal(tildeExpandsInAssignmentValue('\\~/x'), false);
    assert.equal(tildeExpandsInAssignmentValue('"a:~"'), false);
    assert.equal(tildeExpandsInAssignmentValue("'~'"), false);
    assert.equal(tildeExpandsInAssignmentValue('a:~/x'), true);
    assert.equal(detectAssignmentTildeExpansion('export A=x\\ y B="q r" C=\'s t\' D=a:~/z cmd').blocked, true);
    assert.equal(detectAssignmentTildeExpansion('A=\\~ echo ~').blocked, false);
  });
});

describe('unquoted replacement', () => {
  it('accepts a pattern with or without the global flag', () => {
    assert.equal(expandOutsideQuotes("a 'a' a", /a/, 'b'), "b 'a' b");
    assert.equal(expandOutsideQuotes('a a', /a/g, 'b'), 'b b');
  });
});

describe('working-directory re-entry', () => {
  it('folds paths that leave and come back', () => {
    assert.equal(resolveCwdReentry('../x', '/'), '../x');
    assert.equal(resolveCwdReentry('../Repo', '/work/repo'), '.');
    assert.equal(resolveCwdReentry('../repo/../repo/HEAD', '/work/repo'), 'HEAD');
    assert.equal(resolveEscapingPathToCwdRelative('C:\\work\\repo', 'C:\\work\\repo'), '.');
    assert.equal(resolveEscapingPathToCwdRelative('C:\\HEAD', 'C:\\'), 'head');
    assert.equal(resolveEscapingPathToCwdRelative('D:\\x', 'C:\\work'), null);
    for (const internal of ['.git/config', 'GIT~1/x', 'git~2', 'refs/heads', 'HEAD']) assert.equal(matchesResolvedGitInternal(internal), true, internal);
    assert.equal(matchesResolvedGitInternal('src/a'), false);
  });
});

describe('heredoc stripping', () => {
  it('ignores operators that bash would not treat as heredocs', () => {
    for (const command of ['echo \\\\\\<<EOF\nbody\nEOF', 'echo \\# <<EOF x', "cat <<'EOF x\nbody\nEOF", 'cat <<EOF$\nbody\nEOF', 'cat <<EOF "open\nbody\nEOF']) {
      assert.equal(stripHeredocBodies(command), command, command);
    }
  });

  it('skips quoted and escaped text on the opening line', () => {
    const stripped = stripHeredocBodies('cat <<EOF "a\\"b" \\\' x \'q\' \nsecret body\nEOF\necho after');
    assert.ok(!stripped.includes('secret body'), stripped);
    assert.match(stripped, /echo after/);
  });

  it('does not re-read an operator that sits inside a stripped body', () => {
    const stripped = stripHeredocBodies('cat <<A\n<<B\nA\necho "x" \\\n');
    assert.ok(!stripped.includes('<<B'));
  });

  it('collects sed scripts passed in every flag form', () => {
    const expressions = extractSedExpressions("sed --expression=p -e=d -e 's/a/b/' f");
    for (const e of ['p', 'd', 's/a/b/']) assert.ok(expressions.includes(e), e);
  });
});

describe('PowerShell classification', () => {
  it('only treats known cmdlets with known flags as read-only', () => {
    assert.equal(isReadOnlyPowerShellCommand('C:\\tools\\Get-ChildItem.exe -Path .'), true);
    assert.equal(isReadOnlyPowerShellCommand('Get-ChildItem -Frobnicate'), false);
    assert.equal(isReadOnlyPowerShellCommand('Invoke-Thing'), false);
  });

  it('refuses link-creating new items as an automatic edit', () => {
    assert.equal(isAcceptEditsPowerShellWrite('New-Item -ItemType:SymbolicLink x'), false);
    assert.equal(isAcceptEditsPowerShellWrite('New-Item x -ItemType Junction'), false);
    assert.equal(isAcceptEditsPowerShellWrite('New-Item x -ItemType'), true);
    assert.equal(isAcceptEditsPowerShellWrite('   '), false);
  });

  it('extracts paths without element type information and from sparse arguments', () => {
    const result = extractPowerShellCommandPaths({ name: 'Set-Content', nameType: 'cmdlet', elementType: 'CommandAst', args: ['-Path', 'a.txt', undefined as never, 'value'], text: '' } as never);
    assert.ok(result.paths.includes('a.txt'), JSON.stringify(result));
  });

  it('asks before casting to a type outside the allowlist', () => {
    const parsed = { valid: true, errors: [], statements: [], variables: [], typeLiterals: [], hasStopParsing: false, hasScriptBlocks: false, hasSubExpressions: false, hasExpandableStrings: false, hasMemberInvocations: false, hasAssignments: false, originalCommand: '' };
    const verdict = powershellCommandIsSafe('$x = [System.Net.Sockets.TcpClient]$y', parsed as never);
    assert.match(JSON.stringify(verdict), /allowlisted .NET type/);
    assert.equal(verdict.behavior, 'ask');
  });
});
