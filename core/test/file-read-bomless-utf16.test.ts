import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { fileReadTool } from '../src/tools/file-read';
import { getFileCache } from '../src/file-cache';
import { detectEncoding, decodeBuffer, encodeText, isNonUtfEncoding } from '../src/tools/tool-utils';
import type { ToolContext } from '../src/types';

let workspace: string;
const ctx = (): ToolContext => ({ cwd: workspace, abortSignal: new AbortController().signal });

beforeEach(() => {
  workspace = fs.mkdtempSync(path.join(os.tmpdir(), 'si-utf16-'));
  getFileCache(workspace).clear();
});
afterEach(() => { fs.rmSync(workspace, { recursive: true, force: true }); });

const be = (text: string): Buffer => { const b = Buffer.from(text, 'utf16le'); b.swap16(); return b; };

describe('UTF-16 files without a byte-order mark', () => {
  it('the Read tool shows the text of a BOM-less UTF-16LE file instead of [Binary file]', async () => {
    const file = path.join(workspace, 'notes.txt');
    fs.writeFileSync(file, Buffer.from('hello\nworld café\n', 'utf16le'));
    const result = await fileReadTool.execute({ file_path: file }, ctx());
    assert.ok(!result.isError, result.output);
    assert.match(result.output, /hello/);
    assert.match(result.output, /world café/);
  });

  it('the Read tool shows the text of a BOM-less UTF-16BE file', async () => {
    const file = path.join(workspace, 'be.txt');
    fs.writeFileSync(file, be('alpha\r\nbeta\n'));
    const result = await fileReadTool.execute({ file_path: file }, ctx());
    assert.match(result.output, /alpha/);
    assert.match(result.output, /beta/);
  });

  it('a real binary file is still [Binary file]', async () => {
    const file = path.join(workspace, 'blob.bin');
    fs.writeFileSync(file, Buffer.concat([Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]), Buffer.alloc(64), Buffer.from([1, 0, 2, 0, 3, 0, 4, 0, 0x1b, 0])]));
    const result = await fileReadTool.execute({ file_path: file }, ctx());
    assert.match(result.output, /^\[Binary file/);
  });

  it('detects, decodes and re-encodes both byte orders without adding a BOM', () => {
    const le = Buffer.from('x = 1\ty = 2\n', 'utf16le');
    assert.equal(detectEncoding(le), 'utf-16le-nobom');
    assert.deepEqual(decodeBuffer(le), { text: 'x = 1\ty = 2\n', encoding: 'utf-16le-nobom' });
    assert.deepEqual(encodeText('x = 1\ty = 2\n', 'utf-16le-nobom'), le);
    const b = be('line one\n');
    assert.equal(detectEncoding(b), 'utf-16be-nobom');
    assert.equal(decodeBuffer(b).text, 'line one\n');
    assert.deepEqual(encodeText('line one\n', 'utf-16be-nobom'), b);
    assert.equal(isNonUtfEncoding(le), false);
    assert.equal(isNonUtfEncoding(Buffer.concat([le, Buffer.from([0x41])])), true, 'an odd byte count would lose a byte on write-back');
  });

  it('keeps BOM, UTF-8 and short or control-laden buffers as before', () => {
    assert.equal(detectEncoding(Buffer.from([0xff, 0xfe, 0x41, 0x00])), 'utf-16le');
    assert.equal(detectEncoding(Buffer.from('plain ascii text', 'utf-8')), 'utf-8');
    assert.equal(detectEncoding(Buffer.from('ab', 'utf16le')), 'utf-8', 'too short to tell');
    assert.equal(detectEncoding(Buffer.from([1, 0, 2, 0, 3, 0, 4, 0, 5, 0])), 'utf-8', 'control characters are not text');
  });
});
