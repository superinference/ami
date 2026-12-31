import { describe, it, mock, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import fs, * as fsNames from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import os from 'node:os';
import path from 'node:path';
import { _toolUtilsHooks, assertReadableTarget, describeSymlinkTarget, detectFileEncoding, resolveFilePath } from '../src/tools/tool-utils';
import { userHomeDir } from '../src/utils/path';
import { ProcessManager } from '../src/process-manager';

describe('file paths the file tools must refuse or survive', () => {
  let dir: string;
  beforeEach(() => { dir = fsNames.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-path-edges-'))); });
  afterEach(() => {
    mock.restoreAll();
    syncBuiltinESMExports();
    fs.rmSync(dir, { recursive: true, force: true });
  });

  // Reading a named pipe waits for a writer, so a link to one must be refused before any read.
  it('refuses a link to a named pipe', { skip: process.platform === 'win32' }, () => {
    execFileSync('mkfifo', [path.join(dir, 'pipe')]);
    fs.symlinkSync(path.join(dir, 'pipe'), path.join(dir, 'innocent.txt'));
    const { error } = resolveFilePath('innocent.txt', dir);
    assert.equal(error?.isError, true);
    assert.match(error!.output, /symlink targeting a special file/);
  });

  it('discloses nothing about a link that cannot be followed or read', { skip: process.platform === 'win32' }, () => {
    fs.symlinkSync('nowhere', path.join(dir, 'link'));
    assert.match(describeSymlinkTarget(path.join(dir, 'link'))!.message, /nowhere/);
    const fail = () => { throw new Error('zeta denied'); };
    mock.method(_toolUtilsHooks, 'realpathSync', fail);
    mock.method(_toolUtilsHooks, 'readlinkSync', fail);
    assert.equal(describeSymlinkTarget(path.join(dir, 'link'), dir), null);
  });

  it('reports a path it cannot search, and reads an unreadable one as utf-8', () => {
    assert.match(assertReadableTarget(path.join(dir, 'gone'))!.output, /search failed/);
    assert.equal(detectFileEncoding(path.join(dir, 'gone')), 'utf-8');
    const file = path.join(dir, 'f.txt');
    fs.writeFileSync(file, Buffer.from([0xef, 0xbb, 0xbf, 0x61]));
    const close = fs.closeSync;
    mock.method(fs, 'closeSync', (fd: number) => { close(fd); throw new Error('zeta already closed'); });
    syncBuiltinESMExports();
    assert.equal(detectFileEncoding(file), 'utf-8-bom');
  });

  it('has no home, rather than failing, for an account without one', () => {
    mock.method(os, 'homedir', () => '');
    mock.method(os, 'userInfo', () => { throw new Error('no passwd entry'); });
    syncBuiltinESMExports();
    assert.equal(userHomeDir({}), '');
  });

  it('stops nothing and says nothing when no agent is running', () => {
    assert.deepEqual(new ProcessManager(dir).killAllAgents(), { stopped: [], notification: null });
  });
});
