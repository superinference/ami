/**
 * file_edit remaining arms: unreadable-existing-file diagnostics (Error and
 * non-Error throws), a CRLF-only no-op inside a batch, a symlink to a device,
 * and a misspelled-directory suggestion.
 */
import { describe, it, beforeEach, afterEach, after, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { peekLSPClient } from '../src/lsp/client';
import { fileEditTool, writeEntireFile, readHooks } from '../src/tools/file-edit';
import { getFileCache } from '../src/file-cache';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });

beforeEach(() => {
  tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-fe-al-')));
  getFileCache(tmpDir).clear();
});
afterEach(() => {
  mock.restoreAll();
  fs.rmSync(tmpDir, { recursive: true, force: true });
});
after(() => { peekLSPClient()?.shutdown(); });

function errno(code: string, p?: string): NodeJS.ErrnoException {
  const e = new Error(`${code}: forced`) as NodeJS.ErrnoException;
  e.code = code;
  if (p) e.path = p;
  return e;
}

describe('writeEntireFile read-failure diagnostics', () => {
  it('names a different offending path for an inaccessible parent', async () => {
    const fp = path.join(tmpDir, 'a.txt');
    mock.method(readHooks, 'readCapped', async () => { throw errno('EACCES', tmpDir); });
    const r = await writeEntireFile(fp, 'x', ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, new RegExp(`\\(at "${tmpDir.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}"\\)`));
    assert.match(r.output, /missing, inaccessible, or unreachable/);
  });

  it('reports a transient IO error on the target itself without an "at" clause', async () => {
    const fp = path.join(tmpDir, 'b.txt');
    mock.method(readHooks, 'readCapped', async () => { throw errno('EIO', fp); });
    const r = await writeEntireFile(fp, 'x', ctx());
    assert.doesNotMatch(r.output, /\(at "/);
    assert.match(r.output, /resolve the access\/IO problem/);
  });

  it('stringifies a non-Error rejection', async () => {
    const fp = path.join(tmpDir, 'c.txt');
    mock.method(readHooks, 'readCapped', async () => { throw { code: 'EIO' }; });
    const r = await writeEntireFile(fp, 'x', ctx());
    assert.match(r.output, /\[object Object\]/);
  });
});

describe('file_edit edit paths', () => {
  it('a batch edit that only changes line endings is a no-op failure', async () => {
    const fp = path.join(tmpDir, 'crlf.txt');
    fs.writeFileSync(fp, 'a\r\nb\r\nc\r\n');
    const r = await fileEditTool.execute({ file_path: fp, edits: [{ old_string: 'a\r\nb', new_string: 'a\nb' }] }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /no change/);
  });

  it('a batch entry missing old_string is coerced to empty and reported', async () => {
    const fp = path.join(tmpDir, 'e.txt');
    fs.writeFileSync(fp, 'hello\n');
    const r = await fileEditTool.execute({ file_path: fp, edits: [{ new_string: 'x' }] }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /old_string must not be empty/);
  });

  it('refuses a symlink whose target is a device file', async (t) => {
    if (process.platform === 'win32') { t.skip('posix devices only'); return; }
    const link = path.join(tmpDir, 'dev-link');
    fs.symlinkSync('/dev/null', link);
    const r = await fileEditTool.execute({ file_path: link, old_string: 'a', new_string: 'b' }, ctx());
    assert.equal(r.isError, true);
  });

  it('suggests the correct directory for a misspelled component', async () => {
    fs.mkdirSync(path.join(tmpDir, 'components'));
    fs.writeFileSync(path.join(tmpDir, 'components', 'x.ts'), 'a');
    const r = await fileEditTool.execute({ file_path: path.join(tmpDir, 'componets', 'x.ts'), old_string: 'a', new_string: 'b' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /Did you mean/);
  });

  it('stringifies a non-Error read failure on the single-edit path', async () => {
    const fp = path.join(tmpDir, 'f.txt');
    fs.writeFileSync(fp, 'abc');
    mock.method(fs.promises, 'readFile', async () => { throw 'weird'; });
    const r = await fileEditTool.execute({ file_path: fp, old_string: 'a', new_string: 'b' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /weird/);
    const r2 = await fileEditTool.execute({ file_path: fp, edits: [{ old_string: 'a', new_string: 'b' }] }, ctx());
    assert.match(r2.output, /weird/);
  });
});
