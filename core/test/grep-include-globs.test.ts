import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { buildGrepArgs, expandBraces, makeIncludeMatcher, splitGlobFilter } from '../src/tools/grep-sort-files-with-matches-by-mtime';
import { searchFilesForPattern } from '../src/tools/grep';

// Upstream changelog triage 2026-12-06: file filters with brace groups or lists found nothing when ripgrep
// was not installed (the fallbacks only understood a trailing "*.ext"). Red-green: the fallback test below
// returned no matches before the shared matcher.
describe('grep include filters', () => {
  it('splits on commas outside braces and whitespace', () => {
    assert.deepEqual(splitGlobFilter('*.{ts,tsx},*.js'), ['*.{ts,tsx}', '*.js']);
    assert.deepEqual(splitGlobFilter('*.ts *.js,*.md'), ['*.ts', '*.js', '*.md']);
    assert.deepEqual(splitGlobFilter('*.{ts,tsx}'), ['*.{ts,tsx}']);
    assert.deepEqual(splitGlobFilter(' , '), []);
  });
  it('expands brace groups, nested and unbalanced', () => {
    assert.deepEqual(expandBraces('*.{ts,tsx}'), ['*.ts', '*.tsx']);
    assert.deepEqual(expandBraces('a.{b,c{d,e}}'), ['a.b', 'a.cd', 'a.ce']);
    assert.deepEqual(expandBraces('x.{y'), ['x.{y']);
    assert.deepEqual(expandBraces('plain'), ['plain']);
  });
  it('matches by name at any depth, or by relative path when the glob has a slash', () => {
    const m = makeIncludeMatcher('*.{ts,tsx} src/**/*.md ./lib/?.js')!;
    assert.equal(m('a.ts'), true);
    assert.equal(m('deep/er/b.tsx'), true);
    assert.equal(m('c.js'), false);
    assert.equal(m('src/x/y/doc.md'), true);
    assert.equal(m('other/doc.md'), false);
    assert.equal(m('lib/a.js'), true);
    assert.equal(m('lib/ab.js'), false);
    assert.equal(makeIncludeMatcher(undefined), null);
    assert.equal(makeIncludeMatcher(' , '), null);
  });
  it('gives GNU grep one --include per expanded glob', () => {
    const args = buildGrepArgs('needle', '/tmp', '*.{ts,tsx},*.js', 'files_with_matches', false);
    assert.deepEqual(args.filter((a) => a.startsWith('--include=')), ['--include=*.ts', '--include=*.tsx', '--include=*.js']);
  });
});

describe('searchFilesForPattern (no ripgrep) honors brace and list filters', () => {
  let dir: string;
  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-grep-glob-'));
    fs.mkdirSync(path.join(dir, 'src'));
    for (const f of ['a.ts', 'b.tsx', 'c.js', 'd.md']) fs.writeFileSync(path.join(dir, 'src', f), 'needle\n');
  });
  afterEach(() => fs.rmSync(dir, { recursive: true, force: true }));
  const names = (out: string): string[] => out.split('\n').filter(Boolean).map((l) => path.basename(l.split(':')[0])).sort();
  it('brace group', () => assert.deepEqual(names(searchFilesForPattern(dir, 'needle', { include: '*.{ts,tsx}' })), ['a.ts', 'b.tsx']));
  it('comma list with a brace group', () => assert.deepEqual(names(searchFilesForPattern(dir, 'needle', { include: '*.{ts,tsx},*.js' })), ['a.ts', 'b.tsx', 'c.js']));
  it('plain extension still works', () => assert.deepEqual(names(searchFilesForPattern(dir, 'needle', { include: '*.md' })), ['d.md']));
});
