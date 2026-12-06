import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { fileEditTool } from '../src/tools/file-edit';
import type { ToolContext } from '../src/types';

// Upstream changelog triage 2026-12-06: editing a file that is not valid UTF-8 must refuse instead of
// rewriting every invalid byte as U+FFFD. Red-green: with the old 3-run / first-8-KiB heuristic a file
// holding a single Latin-1 byte was edited and the byte was silently destroyed.
let tmpDir: string;
const ctx = (): ToolContext => ({ cwd: tmpDir, abortSignal: new AbortController().signal });
beforeEach(() => { tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-nonutf8-')); });
afterEach(() => { fs.rmSync(tmpDir, { recursive: true, force: true }); });

describe('fileEditTool – non-UTF-8 files', () => {
  it('refuses to edit a file with a single Latin-1 byte and leaves the bytes untouched', async () => {
    const file = path.join(tmpDir, 'latin1.txt');
    const original = Buffer.concat([Buffer.from('caf'), Buffer.from([0xe9]), Buffer.from(' line one\nline two\n')]);
    fs.writeFileSync(file, original);
    const r = await fileEditTool.execute({ file_path: file, old_string: 'line two', new_string: 'line 2' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /non-UTF/);
    assert.deepEqual(fs.readFileSync(file), original);
  });
  it('refuses when the invalid byte is far past the first 8 KiB', async () => {
    const file = path.join(tmpDir, 'late.txt');
    const original = Buffer.concat([Buffer.alloc(20000, 0x61), Buffer.from('\nneedle\n'), Buffer.from([0xe9, 0x0a])]);
    fs.writeFileSync(file, original);
    const r = await fileEditTool.execute({ file_path: file, old_string: 'needle', new_string: 'pin' }, ctx());
    assert.equal(r.isError, true);
    assert.deepEqual(fs.readFileSync(file), original);
  });
  it('still edits valid UTF-8 with multibyte text', async () => {
    const file = path.join(tmpDir, 'ok.txt');
    fs.writeFileSync(file, 'café 日本語\nline two\n');
    const r = await fileEditTool.execute({ file_path: file, old_string: 'line two', new_string: 'line 2' }, ctx());
    assert.notEqual(r.isError, true, r.output);
    assert.equal(fs.readFileSync(file, 'utf8'), 'café 日本語\nline 2\n');
  });
});

describe('fileEditTool – UTF-16 with a dangling byte', () => {
  it('refuses a UTF-16LE file whose body has an odd byte count instead of dropping the last byte', async () => {
    const file = path.join(tmpDir, 'u16.txt');
    const original = Buffer.concat([Buffer.from([0xff, 0xfe]), Buffer.from('ab', 'utf16le'), Buffer.from([0x63])]);
    fs.writeFileSync(file, original);
    const r = await fileEditTool.execute({ file_path: file, old_string: 'a', new_string: 'z' }, ctx());
    assert.equal(r.isError, true);
    assert.deepEqual(fs.readFileSync(file), original);
  });
  it('still edits a well-formed UTF-16LE file', async () => {
    const file = path.join(tmpDir, 'ok16.txt');
    fs.writeFileSync(file, Buffer.concat([Buffer.from([0xff, 0xfe]), Buffer.from('ab\n', 'utf16le')]));
    const r = await fileEditTool.execute({ file_path: file, old_string: 'a', new_string: 'z' }, ctx());
    assert.notEqual(r.isError, true, r.output);
    assert.deepEqual(fs.readFileSync(file), Buffer.concat([Buffer.from([0xff, 0xfe]), Buffer.from('zb\n', 'utf16le')]));
  });
});
