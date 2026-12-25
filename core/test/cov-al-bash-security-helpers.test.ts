// Coverage for the bash-security helper modules (pure string analysis — no command is executed).
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { detectNuclearCommand } from '../src/tools/bash-security-detect-nuclear-command';
import {
  redirectTargetIsDangerousExpansion,
  stripSafeHeredocSubstitutions,
  validateCommandSubstitution,
} from '../src/tools/bash-security-contains-vulnerable-unc-path';
import { stripHeredocBodies } from '../src/tools/bash-security-strip-heredoc-bodies';
import { detectBase64ShellPipe } from '../src/tools/bash-security-detect-shell-guards';
import { evaluateBashSecurity } from '../src/tools/bash-security-evaluate-bash-security';
import { extractJqPaths, extractQuotedArg } from '../src/tools/bash-security-get-glob-base-directory';
import { validateCarriageReturn, validateDanglingOperator } from '../src/tools/bash-security-strip-invisible-unicode';
import {
  detectBashArgv0Assignment,
  detectBashpidAssignment,
  detectPs4TraceRce,
  ghArgsExfiltrate,
} from '../src/tools/bash-security-extract-input-redirection-paths';
import { parseBashAST } from '../src/tools/bash-parser';

describe('detectNuclearCommand nested shell', () => {
  it('blocks a payload only visible inside the bash -c argument', () => {
    const r = detectNuclearCommand(`bash -c 'rm -rf "/"'`);
    assert.equal(r.blocked, true);
    assert.match(r.reason ?? '', /inside bash -c/);
  });
  it('ignores a bash -c with no quoted argument and allows benign nested commands', () => {
    assert.equal(detectNuclearCommand('bash -c ').blocked, false);
    assert.equal(detectNuclearCommand(`bash -c 'echo hi; ls'`).blocked, false);
  });
});

describe('heredoc substitution helpers', () => {
  it('redirectTargetIsDangerousExpansion', () => {
    assert.equal(redirectTargetIsDangerousExpansion(''), false);
    assert.equal(redirectTargetIsDangerousExpansion('~/x'), true);
    assert.equal(redirectTargetIsDangerousExpansion('$HOME/x'), true);
    assert.equal(redirectTargetIsDangerousExpansion('out.txt'), false);
  });
  it('strips a quoted and a backslash-delimited heredoc substitution', () => {
    assert.equal(stripSafeHeredocSubstitutions("git commit -m \"$(cat <<'EOF'\nmsg\nEOF\n)\""), 'git commit -m ""');
    assert.equal(stripSafeHeredocSubstitutions('git commit -m "$(cat <<\\EOF\nmsg\nEOF\n)"'), 'git commit -m ""');
    assert.equal(stripSafeHeredocSubstitutions('echo hi'), null);
  });
  it('blocks a heredoc substitution in command-name position with trailing args', () => {
    const r = validateCommandSubstitution("$(cat <<'EOF'\nchmod\nEOF\n) 777 f", { fullyUnquoted: '' });
    assert.equal(r.safe, false);
  });
});

describe('stripHeredocBodies scanner states', () => {
  it('tracks single quotes, escapes and an already-stripped body', () => {
    assert.equal(stripHeredocBodies("echo 'a' <<EOF\nx\nEOF\n").includes('x\n'), false);
    // escaped quote before the operator does not open a quoted string
    assert.equal(stripHeredocBodies("echo \\' <<EOF\nx\nEOF\n").includes('\nx\n'), false);
    // a `<<` inside a stripped body is skipped
    const out = stripHeredocBodies('cat <<EOF\na <<B\nEOF\necho done');
    assert.equal(out.includes('a <<B'), false);
    assert.equal(out.includes('echo done'), true);
  });
});

describe('detectBase64ShellPipe', () => {
  it('handles a leading pipe with an empty left segment', () => {
    assert.equal(detectBase64ShellPipe('| sh').blocked, false);
    assert.equal(detectBase64ShellPipe('python3 -m http | sh').blocked, true);
  });
});

describe('evaluateBashSecurity early exits', () => {
  it('blocks invisible unicode, dangling operators and wrapper-flag evasion', () => {
    assert.equal(evaluateBashSecurity('ls\u200b -la').safe, false);
    assert.equal(evaluateBashSecurity('ls &&').safe, false);
    const w = evaluateBashSecurity('env -S "ls -la" x');
    assert.equal(w.safe, false);
    assert.ok(w.message);
  });
});

describe('get-glob helpers', () => {
  it('extractJqPaths handles --, --indent, and positional files', () => {
    assert.deepEqual(extractJqPaths(['.', '--', 'a.json', 'b.json']), ['a.json', 'b.json']);
    assert.deepEqual(extractJqPaths(['--indent', '2', '.', 'f.json']), ['f.json']);
    assert.deepEqual(extractJqPaths(['-r', '.', 'f.json']), ['f.json']);
  });
  it('extractQuotedArg handles unterminated quotes', () => {
    assert.equal(extractQuotedArg('"abc'), '"abc');
    assert.equal(extractQuotedArg("'abc"), "'abc");
    assert.equal(extractQuotedArg("$'abc"), "$'abc");
    assert.equal(extractQuotedArg('"x y"'), 'x y');
  });
});

describe('strip-invisible-unicode validators', () => {
  it('validateCarriageReturn honours escapes and quotes', () => {
    assert.equal(validateCarriageReturn('echo \\\rx').safe, true);
    assert.equal(validateCarriageReturn("echo '\\'\rx").safe, false);
    assert.equal(validateCarriageReturn('echo "\r"').safe, true);
    assert.equal(validateCarriageReturn('echo \rx').safe, false);
  });
  it('validateDanglingOperator handles escaped terminators', () => {
    assert.equal(validateDanglingOperator('ls').safe, true);
    assert.equal(validateDanglingOperator('find . -exec ls {} \\;').safe, true);
    assert.equal(validateDanglingOperator('echo \\\\;').safe, false);
    assert.equal(validateDanglingOperator('ls |').safe, false);
  });
});

describe('extract-input-redirection helpers', () => {
  it('ghArgsExfiltrate value shapes', () => {
    assert.equal(ghArgsExfiltrate(['', '--repo=', '--repo', 'plain']), false);
    assert.equal(ghArgsExfiltrate(['--repo=host/owner/repo']), true);
    assert.equal(ghArgsExfiltrate(['https://x.example/o/r']), true);
    assert.equal(ghArgsExfiltrate(['git@host:o/r']), true);
    assert.equal(ghArgsExfiltrate(['owner/repo']), false);
  });
  it('argv0 / bashpid assignments', () => {
    assert.equal(detectBashArgv0Assignment('BASH_ARGV0=x ls').blocked, true);
    assert.equal(detectBashArgv0Assignment('ls').blocked, false);
    assert.equal(detectBashpidAssignment('BASHPID=1 ls').blocked, true);
    assert.equal(detectBashpidAssignment('ls').blocked, false);
  });
  it('PS4 values', () => {
    assert.equal(detectPs4TraceRce("PS4='$(id)' && set -x").blocked, true);
    assert.equal(detectPs4TraceRce("PS4='+ ' && set -x").blocked, false);
    assert.equal(detectPs4TraceRce('PS4= ls').blocked, false);
  });
});

describe('bash lexer', () => {
  it('an empty quoted command word yields an empty command name', () => {
    const ast = parseBashAST("'' arg");
    assert.ok(ast && typeof ast === 'object');
  });
});
