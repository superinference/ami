/**
 * A file inside the workspace may be named through a symlinked folder: on macOS every temporary folder is reached that way
 * (/var is a link to /private/var) while the working folder is reported by its real path.
 */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { resolveFilePath } from '../src/tools/tool-utils-resolve-file-path';

const root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-spelling-')));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const work = path.join(root, 'work');
const other = path.join(root, 'other');
fs.mkdirSync(path.join(work, '.ssh'), { recursive: true });
fs.mkdirSync(other);
fs.writeFileSync(path.join(work, 'a.txt'), 'a');
fs.writeFileSync(path.join(work, '.ssh', 'key'), 'k');
fs.writeFileSync(path.join(other, 'b.txt'), 'b');
const link = (name: string, target: string): string => {
  const at = path.join(root, name);
  fs.symlinkSync(target, at, 'junction');
  return at;
};
const toWork = link('to-work', work);
const toOther = link('to-other', other);

describe('resolveFilePath with a symlinked spelling', { skip: process.platform === 'win32' }, () => {
  it('accepts an existing file of the workspace and returns the path that was checked', () => {
    const r = resolveFilePath(path.join(toWork, 'a.txt'), work);
    assert.equal(r.error, undefined);
    assert.equal(r.resolved, path.join(work, 'a.txt'));
  });

  it('accepts a file to be created in the workspace', () => {
    const r = resolveFilePath(path.join(toWork, 'new', 'c.txt'), work);
    assert.equal(r.error, undefined);
    assert.equal(r.resolved, path.join(work, 'new', 'c.txt'));
  });

  it('accepts a granted folder the same way', () => {
    const r = resolveFilePath(path.join(toOther, 'b.txt'), work, [other]);
    assert.equal(r.error, undefined);
  });

  it('still refuses a link that lands outside', () => {
    const r = resolveFilePath(path.join(toOther, 'b.txt'), work);
    assert.match(r.error?.output ?? '', /outside the workspace/);
  });

  it('still refuses a new file whose parent link lands outside', () => {
    const r = resolveFilePath(path.join(toOther, 'new.txt'), work);
    assert.match(r.error?.output ?? '', /outside the workspace/);
  });

  it('still refuses a dangling link outside the workspace', () => {
    const r = resolveFilePath(link('dangling', path.join(work, 'nothing-here')), work);
    assert.match(r.error?.output ?? '', /outside the workspace/);
  });

  it('blocks a secret reached through a link whose own name hides it', () => {
    const home = process.env.HOME;
    process.env.HOME = work;
    try {
      const r = resolveFilePath(link('harmless', path.join(work, '.ssh', 'key')), work);
      assert.match(r.error?.output ?? '', /sensitive/);
    } finally {
      process.env.HOME = home;
    }
  });
});
