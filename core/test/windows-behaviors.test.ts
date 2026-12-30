/** Behaviors that only matter on Windows, driven through their platform seams so they run everywhere. */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { systemTar } from '../src/utils/system-tar';
import { needsShell } from '../src/lsp/hint-install';
import { PermissionManager } from '../src/permissions';
import { _pathCompareHooks } from '../src/tools/tool-utils';
import { openOutputForRead } from '../src/process-manager-background-process';
import { osHooks } from '../src/process-manager';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-win-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('on Windows', () => {
  it('unpacks with the system tar, not whichever tar is first on PATH', () => {
    assert.equal(systemTar('win32', { SystemRoot: 'D:\\Win' }), 'D:\\Win\\System32\\tar.exe');
    assert.equal(systemTar('win32', {}), 'C:\\Windows\\System32\\tar.exe');
    assert.equal(systemTar('linux', {}), 'tar');
  });

  it('starts an .exe directly and only scripts through the shell', () => {
    assert.equal(needsShell('C:\\Program Files\\nodejs\\node.exe', 'win32'), false);
    assert.equal(needsShell('npm', 'win32'), true);
    assert.equal(needsShell('npm', 'linux'), false);
  });

  it('applies a rule written with "/" to a path written with "\\"', async () => {
    const saved = _pathCompareHooks.platform;
    _pathCompareHooks.platform = 'win32';
    try {
      const pm = new PermissionManager('auto-allow');
      pm.addRule({ tool: 'file_read', pattern: 'C:/zeta-private/**', action: 'deny' });
      assert.equal(await pm.check('file_read', { file_path: 'C:\\zeta-private\\notes.txt' }), 'deny');
    } finally {
      _pathCompareHooks.platform = saved;
    }
  });

  it('does not read task output through a planted link', { skip: process.platform === 'win32' && 'making links needs rights' }, () => {
    const secret = path.join(dir, 'secret.txt');
    const output = path.join(dir, 'task.output');
    fs.writeFileSync(secret, 'x');
    fs.symlinkSync(secret, output);
    const real = osHooks.platform;
    osHooks.platform = () => 'win32';
    try {
      assert.throws(() => openOutputForRead(output), /ELOOP/);
      fs.closeSync(openOutputForRead(secret));
    } finally {
      osHooks.platform = real;
    }
  });
});
