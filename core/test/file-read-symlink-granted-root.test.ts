// file_read refused a symlink whose target lies in a read root the permission layer had granted
// ("Symlink resolves outside the workspace": /etc/os-release -> /usr/lib/os-release), because its symlink check
// compared the target with the cwd alone. It now uses the same roots as the main boundary check.
import { it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { fileReadTool } from '../src/tools/file-read';
import type { ToolContext } from '../src/types';

it('reads through a symlink into a granted root, and still refuses one into an ungranted directory', async () => {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'fr-cwd-'));
  const granted = fs.mkdtempSync(path.join(os.tmpdir(), 'fr-granted-'));
  const other = fs.mkdtempSync(path.join(os.tmpdir(), 'fr-other-'));
  try {
    fs.writeFileSync(path.join(granted, 'real.txt'), 'granted-target\n');
    fs.writeFileSync(path.join(other, 'real.txt'), 'other-target\n');
    fs.symlinkSync(path.join(granted, 'real.txt'), path.join(cwd, 'ok-link.txt'));
    fs.symlinkSync(path.join(other, 'real.txt'), path.join(cwd, 'bad-link.txt'));
    const ctx = { cwd, allowedReadRoots: [granted] } as ToolContext;
    const ok = await fileReadTool.execute({ file_path: path.join(cwd, 'ok-link.txt') }, ctx);
    assert.ok(!ok.isError, ok.output);
    assert.match(ok.output, /granted-target/);
    const bad = await fileReadTool.execute({ file_path: path.join(cwd, 'bad-link.txt') }, ctx);
    assert.equal(bad.isError, true);
    assert.match(bad.output, /outside the workspace/);
  } finally {
    for (const d of [cwd, granted, other]) fs.rmSync(d, { recursive: true, force: true });
  }
});
