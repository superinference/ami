import { describe, it, after, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { writeFileAtomicSync, stripTrailingWhitespace } from '../src/tools/tool-utils-write-file-atomic-sync';
import { fsHooks } from '../src/utils/fs-atomic';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-wfas-'));
after(() => {
  fs.chmodSync(root, 0o700);
  for (const e of fs.readdirSync(root)) { try { fs.chmodSync(path.join(root, e), 0o700); } catch { /* file */ } }
  fs.rmSync(root, { recursive: true, force: true });
});

describe('writeFileAtomicSync — fallback and permission paths', () => {
  it('keeps writing when chmod of the temp file fails', () => {
    const target = path.join(root, 'a.txt');
    fs.writeFileSync(target, 'old');
    const chmod = mock.method(fsHooks, 'chmodSync', () => { throw new Error('EPERM'); });
    try {
      writeFileAtomicSync(target, 'new');
    } finally {
      chmod.mock.restore();
    }
    assert.equal(fs.readFileSync(target, 'utf8'), 'new');
  });

  it('falls back to an in-place write (keeping the mode) when the dir refuses a temp file', { skip: process.getuid?.() === 0 }, () => {
    const dir = path.join(root, 'ro');
    fs.mkdirSync(dir);
    const target = path.join(dir, 'b.txt');
    fs.writeFileSync(target, 'old', { mode: 0o640 });
    fs.chmodSync(target, 0o640);
    fs.chmodSync(dir, 0o555);
    try {
      writeFileAtomicSync(target, 'new');
      assert.equal(fs.readFileSync(target, 'utf8'), 'new');
      assert.equal(fs.statSync(target).mode & 0o777, 0o640);
      assert.deepEqual(fs.readdirSync(dir), ['b.txt']);
      const chmod = mock.method(fsHooks, 'chmodSync', () => { throw new Error('EPERM'); });
      try {
        writeFileAtomicSync(target, 'newer', { mode: 0o600 });
      } finally {
        chmod.mock.restore();
      }
      assert.equal(fs.readFileSync(target, 'utf8'), 'newer');
    } finally {
      fs.chmodSync(dir, 0o700);
    }
  });

  it('stripTrailingWhitespace trims line content but keeps every line ending', () => {
    assert.equal(stripTrailingWhitespace('a  \r\nb\t\n \rc '), 'a\r\nb\n\rc');
  });
});
