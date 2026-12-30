import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileReadTool } from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

let dir = '';
const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal } as unknown as ToolContext);
const read = (file_path: string) => fileReadTool.execute({ file_path }, ctx());

beforeEach(() => { dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'file-read-special-'))); });
afterEach(() => { fs.rmSync(dir, { recursive: true, force: true }); });

describe('file_read special paths', () => {
  it('refuses a device path outside the workspace', async () => {
    const res = await read('/dev/zero');
    assert.equal(res.isError, true);
    assert.match(res.output, /outside the workspace directory/);
  });

  it('refuses a process file descriptor as a sensitive system path', { skip: process.platform === 'win32' && 'there is no /proc' }, async () => {
    const res = await read('/proc/1234/fd/1');
    assert.equal(res.isError, true);
    assert.match(res.output, /blocked — sensitive system path/);
  });

  it('refuses a named pipe as a special file', { skip: process.platform === 'win32' }, async () => {
    const fifo = path.join(dir, 'pipe');
    execFileSync('mkfifo', [fifo]);
    const res = await read(fifo);
    assert.equal(res.isError, true);
    assert.match(res.output, /special file \(FIFO\/socket\/device\)/);
  });

  it('reads through a symlink that stays inside the workspace', { skip: process.platform === 'win32' }, async () => {
    fs.writeFileSync(path.join(dir, 'real.txt'), 'inside\n');
    fs.symlinkSync(path.join(dir, 'real.txt'), path.join(dir, 'link.txt'));
    const res = await read(path.join(dir, 'link.txt'));
    assert.notEqual(res.isError, true, res.output);
    assert.match(res.output, /inside/);
  });

  it('refuses a symlink that resolves outside the workspace', { skip: process.platform === 'win32' }, async () => {
    const outside = fs.mkdtempSync(path.join(os.tmpdir(), 'file-read-outside-'));
    try {
      fs.writeFileSync(path.join(outside, 'secret.txt'), 'outside');
      fs.symlinkSync(path.join(outside, 'secret.txt'), path.join(dir, 'escape.txt'));
      const res = await read(path.join(dir, 'escape.txt'));
      assert.equal(res.isError, true);
      assert.match(res.output, /resolves outside the workspace via symlink/);
    } finally { fs.rmSync(outside, { recursive: true, force: true }); }
  });
});
