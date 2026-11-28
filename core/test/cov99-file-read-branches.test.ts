import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { execFileSync } from 'node:child_process';
import { fileReadTool, pdfHooks } from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

const ctx = (cwd: string) => ({ cwd, abortSignal: new AbortController().signal }) as unknown as ToolContext;

describe('external converter results', () => {
  it('keeps a numeric exit status and maps a launch failure to 1', async () => {
    const exited = await pdfHooks.execFile(process.execPath, ['-e', 'process.exit(3)'], { timeout: 30_000 });
    assert.equal(exited.code, 3);
    const missing = await pdfHooks.execFile('ami-no-such-converter', [], { timeout: 30_000 });
    assert.equal(missing.code, 1);
    const ok = await pdfHooks.execFile(process.execPath, ['-e', ''], { timeout: 30_000 });
    assert.deepEqual([ok.code, ok.stdout], [0, '']);
  });
});

describe('file read refusals', () => {
  it('rejects a negative offset', async () => {
    const result = await fileReadTool.execute({ file_path: '/nonexistent', offset: -4 }, ctx(os.tmpdir()));
    assert.equal(result.isError, true);
    assert.match(result.output, /offset/);
  });

  it('refuses to read a named pipe', { skip: process.platform === 'win32' }, async () => {
    const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-fifo-')));
    try {
      execFileSync('mkfifo', [path.join(dir, 'pipe')]);
      const result = await fileReadTool.execute({ file_path: path.join(dir, 'pipe') }, ctx(dir));
      assert.equal(result.isError, true);
      assert.match(result.output, /not a regular file|device|special/i);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});
