/** Reading refs and origin URLs from stores with unusual or damaged contents. */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { readRefFrom, normalizeGitRemoteUrl, resolveRef } from '../src/utils/git-normalize-git-remote-url';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'git-refs-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

function store(files: Record<string, string>): string {
  const dir = fs.mkdtempSync(path.join(root, 's-'));
  for (const [name, content] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, name)), { recursive: true });
    fs.writeFileSync(path.join(dir, name), content);
  }
  return dir;
}
const sha = 'a'.repeat(40);

describe('readRefFrom', () => {
  it('follows a symbolic ref but not a cycle', () => {
    assert.equal(readRefFrom(store({ 'refs/a': 'ref: refs/b\n', 'refs/b': sha }), 'refs/a', 0), sha);
    assert.equal(readRefFrom(store({ 'refs/a': 'ref: refs/a\n' }), 'refs/a', 0), null);
  });

  it('rejects a loose ref that is not a commit id', () => {
    assert.equal(readRefFrom(store({ 'refs/a': 'garbage' }), 'refs/a', 0), null);
  });

  it('skips headers, peeled lines, blank and malformed lines of packed-refs', () => {
    const dir = store({ 'packed-refs': `# pack-refs\n\n^${sha}\nmalformed\nzz refs/bad\n${sha} refs/good\n` });
    assert.equal(readRefFrom(dir, 'refs/good', 0), sha);
    assert.equal(readRefFrom(dir, 'refs/bad', 0), null);
    assert.equal(readRefFrom(store({}), 'refs/good', 0), null);
  });

  it('refuses a ref that would leave the store', () => {
    assert.equal(resolveRef(root, 'refs/../../x'), null);
  });
});

describe('normalizeGitRemoteUrl', () => {
  it('returns null for blank or unrecognised remotes', () => {
    assert.equal(normalizeGitRemoteUrl('   '), null);
    assert.equal(normalizeGitRemoteUrl('/local/path'), null);
  });
});
