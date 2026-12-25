// Direct unit coverage for the bash exit-code / duration / truncation helpers (pure functions).
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  diagnoseError, normalizeBaseCommand, stripLeadingAssignments, interpretExitCode, formatDuration, truncateBashText,
} from '../src/tools/bash-interpret-exit-code';

describe('normalizeBaseCommand / stripLeadingAssignments', () => {
  it('normalizes call operators, quotes, paths and .exe', () => {
    assert.equal(normalizeBaseCommand('& "C:\\bin\\grep.EXE"'), 'grep');
    assert.equal(normalizeBaseCommand("'/usr/bin/rg'"), 'rg');
    assert.equal(normalizeBaseCommand(''), '');
    assert.equal(normalizeBaseCommand(undefined as unknown as string), '');
    assert.equal(normalizeBaseCommand('"'), '"');
  });
  it('drops quoted and bare assignments; keeps a glued assignment', () => {
    assert.equal(stripLeadingAssignments('A="x y" B=\'z\' C=1 grep q'), 'grep q');
    assert.equal(stripLeadingAssignments('A="unterminated'), 'A="unterminated');
    assert.equal(stripLeadingAssignments('A=1'), 'A=1');
    assert.equal(stripLeadingAssignments('ls'), 'ls');
  });
});

describe('interpretExitCode', () => {
  it('robocopy bitfield successes', () => {
    assert.match(interpretExitCode('robocopy a b', 0)!.message, /no files needed copying/);
    assert.match(interpretExitCode('ROBOCOPY a b', 7)!.message, /files copied, extra files\/dirs present, mismatched/);
    assert.equal(interpretExitCode('robocopy a b', 8), null);
  });
  it('grep family, diff, git, test, find', () => {
    assert.equal(interpretExitCode('cat x | LC_ALL=C grep y', 1)?.isNonError, true);
    assert.equal(interpretExitCode('FINDSTR x', 1)?.isNonError, true);
    assert.match(interpretExitCode('rg x', 2)!.message, /grep pattern/);
    assert.match(interpretExitCode('diff a b', 1)!.message, /files differ/);
    assert.match(interpretExitCode('git diff', 1)!.message, /no matches\/differences/);
    assert.match(interpretExitCode('git grep x', 1)!.message, /no matches/);
    assert.equal(interpretExitCode('git status', 1), null);
    assert.match(interpretExitCode('[ -f x ]', 1)!.message, /condition is false/);
    assert.match(interpretExitCode('test -f x', 1)!.message, /condition is false/);
    assert.match(interpretExitCode('find .', 1)!.message, /inaccessible/);
  });
  it('signal and shell codes, and the empty-last-segment fallback', () => {
    assert.match(interpretExitCode('x', 126)!.message, /permission denied/);
    assert.match(interpretExitCode('x', 127)!.message, /not found/);
    assert.match(interpretExitCode('x', 137)!.message, /SIGKILL/);
    assert.match(interpretExitCode('x', 143)!.message, /SIGTERM/);
    assert.equal(interpretExitCode('x', 3), null);
    assert.equal(interpretExitCode('grep a |', 1)?.isNonError, true);
  });
});

describe('formatDuration / truncateBashText / diagnoseError', () => {
  it('formats durations', () => {
    assert.equal(formatDuration(400), '400ms');
    assert.equal(formatDuration(Number.NaN), 'NaNms');
    assert.equal(formatDuration(1000), '1s');
    assert.equal(formatDuration(120_000), '2m');
    assert.equal(formatDuration(90_061_000), '1d 1h 1m 1s');
  });
  it('truncates around surrogate pairs', () => {
    assert.equal(truncateBashText('short', 10), 'short');
    const emoji = '\u{1F600}';
    const text = 'a'.repeat(9) + emoji + 'b'.repeat(200) + emoji + 'c'.repeat(8);
    const out = truncateBashText(text, 120);
    assert.match(out, /truncated/);
    assert.equal(/[\uD800-\uDBFF](?![\uDC00-\uDFFF])/.test(out), false);
    assert.equal(/(?<![\uD800-\uDBFF])[\uDC00-\uDFFF]/.test(out), false);
  });
  it('diagnoses known errors', () => {
    assert.match(diagnoseError('ENOSPC: No space left on device')!, /Disk is full/);
    assert.equal(diagnoseError('all good'), null);
  });
});
