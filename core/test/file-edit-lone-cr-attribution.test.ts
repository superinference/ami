/**
 * file_edit: an edit the file's line-ending convention absorbs is refused as a
 * no-op; a mixed-ending file whose LF view is unchanged reports no line location;
 * and a write whose attribution accounting throws still succeeds.
 */
import { describe, it, beforeEach, afterEach, after, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { peekLSPClient } from '../src/lsp/client';
import { fileEditTool, lspHooks } from '../src/tools/file-edit';
import { fileReadTool } from '../src/tools/file-read';
import { getFileCache } from '../src/file-cache';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const ctx = (o: Partial<ToolContext> = {}): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal, ...o });

beforeEach(() => {
  tmpDir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'si-fe-cr-')));
  getFileCache(tmpDir).clear();
});
afterEach(() => {
  mock.restoreAll();
  fs.rmSync(tmpDir, { recursive: true, force: true });
});
after(() => { peekLSPClient()?.shutdown(); });

describe('file_edit single edit edges', () => {
  it('refuses an edit the LF line-ending convention absorbs, as a no-op', async () => {
    const f = path.join(tmpDir, 'cr.txt');
    fs.writeFileSync(f, 'a\nb\na\n');
    const c = ctx({ filesRead: new Set(), detachedMode: true });
    await fileReadTool.execute({ file_path: f }, c);
    const single = await fileEditTool.execute({ file_path: f, old_string: 'b', new_string: 'b\r' }, c);
    assert.equal(single.isError, true, single.output);
    assert.match(single.output, /produces no change/);
    const all = await fileEditTool.execute({ file_path: f, old_string: 'a', new_string: 'a\r', replace_all: true }, c);
    assert.equal(all.isError, true, all.output);
    assert.match(all.output, /produces no change/);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'a\nb\na\n');
  });

  it('a mixed-ending file whose LF view is unchanged reports no line location', async () => {
    const f = path.join(tmpDir, 'mixed.txt');
    fs.writeFileSync(f, 'x\r\ny\r\nz\n');
    const c = ctx({ filesRead: new Set(), detachedMode: true });
    await fileReadTool.execute({ file_path: f }, c);
    const r = await fileEditTool.execute({ file_path: f, old_string: 'x', new_string: 'x\r' }, c);
    assert.notEqual(r.isError, true, r.output);
    assert.match(r.output, /\[edit: mixed\.txt, \+0 -0\]/);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'x\r\ny\r\nz\r\n');
  });

  it('a failure in attribution accounting does not fail the write', async () => {
    const f = path.join(tmpDir, 'new.txt');
    const cache = getFileCache(tmpDir);
    // A non-string cached content makes the char-contribution count throw.
    mock.method(cache, 'get', () => ({ content: 42 }));
    const r = await fileEditTool.execute({ file_path: f, content: 'hello\n' }, ctx({ detachedMode: true }));
    assert.notEqual(r.isError, true, r.output);
    assert.equal(fs.readFileSync(f, 'utf-8'), 'hello\n');
  });

  it('reports read failures by kind on the single and batch paths', async () => {
    const f = path.join(tmpDir, 'r.txt');
    fs.writeFileSync(f, 'abc\n');
    const errno = (code: string, p?: string) => Object.assign(new Error(`${code}: forced`), { code, ...(p ? { path: p } : {}) });
    const c = ctx({ detachedMode: true });

    mock.method(fs.promises, 'readFile', async () => { throw new Error('disk gone'); });
    const plain = await fileEditTool.execute({ file_path: f, old_string: 'a', new_string: 'b' }, c);
    assert.match(plain.output, /Error reading file: disk gone/);
    const batch = await fileEditTool.execute({ file_path: f, edits: [{ old_string: 'a', new_string: 'b' }] }, c);
    assert.match(batch.output, /Cannot read file .*: disk gone/);
    mock.restoreAll();

    mock.method(fs.promises, 'readFile', async () => { throw errno('EACCES', tmpDir); });
    const parent = await fileEditTool.execute({ file_path: f, old_string: 'a', new_string: 'b' }, c);
    assert.match(parent.output, /\(at ".*"\) cannot be read \(EACCES\)/);
    mock.restoreAll();

    mock.method(fs.promises, 'readFile', async () => { throw errno('EACCES'); });
    const bare = await fileEditTool.execute({ file_path: f, old_string: 'a', new_string: 'b' }, c);
    assert.match(bare.output, /cannot be read \(EACCES\)/);
    assert.doesNotMatch(bare.output, /\(at "/);
  });

  it('a throwing language-server client never fails an interactive edit', async () => {
    const f = path.join(tmpDir, 'lsp.txt');
    fs.writeFileSync(f, 'one\n');
    const saved = { ...lspHooks };
    lspHooks.getClient = () => { throw new Error('no client'); };
    lspHooks.clearDeliveredDiagnostics = () => { throw new Error('no registry'); };
    try {
      const c = ctx({ filesRead: new Set() });
      await fileReadTool.execute({ file_path: f }, c);
      const r = await fileEditTool.execute({ file_path: f, old_string: 'one', new_string: 'two' }, c);
      assert.notEqual(r.isError, true, r.output);
      assert.equal(fs.readFileSync(f, 'utf-8'), 'two\n');
    } finally {
      Object.assign(lspHooks, saved);
    }
  });
});
