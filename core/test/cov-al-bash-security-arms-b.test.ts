/**
 * More bash-security detectors called directly: sed script checks, heredoc
 * stripping around quotes, carriage returns, split-quote flags, cd targets and
 * the path extractors. Nothing is executed: every command is only inspected.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { validateSedDangerous } from '../src/tools/bash-security-sed-ast-validation';
import { stripHeredocBodies, validateJqDangerous, extractSedExpressions } from '../src/tools/bash-security-strip-heredoc-bodies';
import { validateCarriageReturn, validateObfuscatedFlags } from '../src/tools/bash-security-strip-invisible-unicode';
import { cdTargetOfSegment, isSensitiveCdTarget } from '../src/tools/bash-security-join-line-continuations';
import { extractJqPaths, extractTrPaths, extractSedPaths, getGlobBaseDirectory, extractRmTargets } from '../src/tools/bash-security-get-glob-base-directory';

describe('sed script checks', () => {
  const blocked = (c: string) => validateSedDangerous(c).safe === false;
  it('blocks non-ASCII, transliterate, negation and tilde addresses', () => {
    assert.equal(blocked("sed 's/a/é/' f"), true);
    assert.equal(blocked("sed 'y/abc/xyz/' f"), true);
    assert.equal(blocked("sed '/x/!d' f"), true);
    assert.equal(blocked("sed '1~2d' f"), true);
    assert.equal(blocked('sed 0~3d f'), true);
  });
  it('allows a tilde inside a substitution and fused -e/--expression scripts', () => {
    assert.equal(blocked("sed 's/a/~/' f"), false);
    assert.equal(blocked('sed --expression=1d f'), false);
    assert.equal(blocked('sed -e=1d f'), false);
    assert.deepEqual(extractSedExpressions('sed --expression=1d f'), ['1d']);
  });
});

describe('heredoc stripping', () => {
  it('skips quoted text before and after the operator', () => {
    assert.match(stripHeredocBodies('echo "a\\"b" && cat <<EOF\nbody\nEOF'), /__HEREDOC__/);
    assert.match(stripHeredocBodies('cat <<EOF "a\\"b"\nbody\nEOF'), /__HEREDOC__/);
    assert.match(stripHeredocBodies("cat <<EOF 'q'\nbody\nEOF"), /__HEREDOC__/);
    assert.match(stripHeredocBodies("cat <<EOF \\'x\nbody\nEOF"), /__HEREDOC__/);
  });
  it('leaves malformed or bodiless operators alone', () => {
    for (const c of ["cat <<'EOF\nbody\nEOF", 'cat <<EOF.txt\nbody\nEOF', 'cat <<EOF', 'echo \\<<EOF\nx\nEOF']) {
      assert.equal(stripHeredocBodies(c), c);
    }
  });
});

describe('awk getline, carriage returns and split-quote flags', () => {
  it('awk pipe-to-getline is blocked', () => {
    assert.equal(validateJqDangerous(`awk '{ "date" | getline d }' f`).safe, false);
  });
  it('a carriage return outside quotes is blocked even after an escape', () => {
    assert.equal(validateCarriageReturn("echo 'a\rb' \\\r x").safe, false);
  });
  it('empty quote pairs before a quoted dash are blocked', () => {
    assert.equal(validateObfuscatedFlags('ls """-la"').safe, false);
    assert.equal(validateObfuscatedFlags("ls '''-la'").safe, false);
    assert.equal(validateObfuscatedFlags('""').safe, true);
  });
});

describe('cd targets', () => {
  it('skips empty and flag tokens', () => {
    assert.equal(cdTargetOfSegment('cd "" -P /tmp'), '/tmp');
    assert.equal(cdTargetOfSegment('cd -P'), '');
    assert.equal(isSensitiveCdTarget('/'), isSensitiveCdTarget('/'));
    assert.equal(typeof isSensitiveCdTarget('\\'), 'boolean');
  });
});

describe('operand extractors', () => {
  it('jq, tr, sed, glob bases and rm targets', () => {
    assert.deepEqual(extractJqPaths(['--indent', '2', '.', 'a.json']), ['a.json']);
    assert.deepEqual(extractJqPaths(['--tab=1', '.', 'a.json']), ['a.json']);
    assert.deepEqual(extractTrPaths(['-cd', 'a-z']), []);
    assert.deepEqual(extractSedPaths(['-ne', '1p', 'in.txt']), ['1p', 'in.txt']);
    assert.deepEqual(extractSedPaths(['-n', '1p', 'in.txt']), ['in.txt']);
    assert.equal(getGlobBaseDirectory('/*'), '/');
    assert.equal(getGlobBaseDirectory('src/*.ts'), 'src/');
    assert.deepEqual(extractRmTargets('rm -rf -- a b'), ['a', 'b']);
  });
});
