/** File operands of jq, tr and sed, glob base directories, and the UNC spellings. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { extractJqPaths, extractTrPaths, extractSedPaths, getGlobBaseDirectory } from '../src/tools/bash-security-get-glob-base-directory';
import { containsVulnerableUncPath } from '../src/tools/bash-security-contains-vulnerable-unc-path';

describe('jq operands', () => {
  for (const [args, files] of [
    [['--exit-status=1', '.', 'a.json'], ['a.json']],
    [['-f', 'filter.jq', 'a.json'], ['a.json']],
    [['--from-file', 'filter.jq', 'a.json'], ['a.json']],
    [['--indent', '2', '.', 'a.json'], ['a.json']],
    [['--arg', 'n', 'v', '.', 'a.json'], ['a.json']],
    [['--slurpfile', 'n', 's.json', '.', 'a.json'], ['s.json', 'a.json']],
    [['--rawfile', 'n'], []],
    [['.', '--', '-odd-name'], ['-odd-name']],
  ] as const) {
    it(`finds ${JSON.stringify(files)} in ${args.join(' ')}`, () => {
      assert.deepEqual(extractJqPaths([...args]), [...files]);
    });
  }
});

describe('tr and sed operands', () => {
  it('never reports tr character sets as files', () => {
    for (const args of [['a-z', 'A-Z'], ['-d', '/'], ['--delete', '/'], ['-cd', '/'], ['-', 'x']]) {
      assert.deepEqual(extractTrPaths(args), [], args.join(' '));
    }
    assert.deepEqual(extractTrPaths(['--delete', '/', 'extra']), ['extra']);
  });

  it('treats every operand after an explicit script as a file', () => {
    assert.deepEqual(extractSedPaths(['-f', 'script.sed', 'in.txt']), ['script.sed', 'in.txt']);
    assert.deepEqual(extractSedPaths(['--file']), []);
    assert.deepEqual(extractSedPaths(['-e', 's/a/b/', 'in.txt']), ['in.txt']);
    assert.deepEqual(extractSedPaths(['-ne', '1p', 'in.txt']), ['1p', 'in.txt']);
    assert.deepEqual(extractSedPaths(['-n', '1p', 'in.txt']), ['in.txt']);
  });
});

describe('glob base directory', () => {
  it('is the directory before the first glob character', () => {
    assert.equal(getGlobBaseDirectory('plain/path'), 'plain/path');
    assert.equal(getGlobBaseDirectory('*.log'), '.');
    assert.equal(getGlobBaseDirectory('/*'), '/');
    assert.equal(getGlobBaseDirectory('src/**/x'), 'src/');
    assert.equal(getGlobBaseDirectory('C:\\data\\*.log'), 'C:\\data\\');
  });
});

describe('Windows UNC spellings', () => {
  for (const spelling of [
    '\\\\host\\share', '//host/share', '/\\\\host', '\\\\/host', 'x@SSL@8443', 'x@8443@SSL', 'DavWWWRoot',
    '\\\\10.0.0.1\\s', '//10.0.0.1/s', '\\\\[fe80::1]\\s', '//[fe80::1]/s',
  ]) {
    it(`flags ${spelling} on Windows only`, () => {
      assert.equal(containsVulnerableUncPath(spelling, 'win32'), true);
      assert.equal(containsVulnerableUncPath(spelling, 'linux'), false);
    });
  }
  it('does not flag a URL', () => {
    assert.equal(containsVulnerableUncPath('https://example.invalid/a', 'win32'), false);
  });
});
