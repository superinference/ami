import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import type * as child_process from 'child_process';
import { execCommand, killTree, shellHooks } from '../src/utils/shell';

const realUnlink = fs.unlinkSync;
const realClose = fs.closeSync;
const leftovers: string[] = [];

afterEach(() => {
  mock.restoreAll();
  for (const p of leftovers.splice(0)) { try { realUnlink(p); } catch { /* gone */ } }
});

function tmpCwd(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-shell-'));
}

describe('execCommand — cwd tracking file failures', () => {
  it('leaves cwd unset when the tracking file cannot be read, and survives a failed unlink', async () => {
    const realRead = shellHooks.readFileSync;
    mock.method(shellHooks, 'readFileSync', ((p: fs.PathOrFileDescriptor, o?: unknown) => {
      if (String(p).includes('ami-cwd-')) throw new Error('EIO');
      return (realRead as (a: unknown, b?: unknown) => unknown)(p, o);
    }) as typeof fs.readFileSync);
    mock.method(shellHooks, 'unlinkSync', ((p: fs.PathLike) => {
      if (String(p).includes('ami-cwd-')) { leftovers.push(String(p)); throw new Error('EBUSY'); }
      return realUnlink(p);
    }) as typeof fs.unlinkSync);
    const res = await execCommand('cd / && echo moved', { cwd: tmpCwd(), preventCwdChanges: false, skipSnapshot: true });
    assert.equal(res.exitCode, 0);
    assert.match(res.stdout, /moved/);
    assert.equal(res.cwd, undefined);
  });
});

describe('execCommand — full-output persistence failures', () => {
  it('stops teeing when a write fails even if the cleanup close/unlink also fail', async () => {
    mock.method(shellHooks, 'writeSync', (() => { throw new Error('ENOSPC'); }) as typeof fs.writeSync);
    mock.method(shellHooks, 'closeSync', ((fd: number) => { realClose(fd); throw new Error('EBADF'); }) as typeof fs.closeSync);
    mock.method(shellHooks, 'unlinkSync', ((p: fs.PathLike) => {
      leftovers.push(String(p));
      throw new Error('EPERM');
    }) as typeof fs.unlinkSync);
    const res = await execCommand('echo teed', { cwd: tmpCwd(), persistFullOutput: true, skipSnapshot: true });
    assert.equal(res.exitCode, 0);
    assert.match(res.stdout, /teed/);
    assert.equal(res.fullOutputPath, undefined);
  });

  it('finishes normally when the final close and discard of the temp file fail', async () => {
    mock.method(shellHooks, 'closeSync', ((fd: number) => { realClose(fd); throw new Error('EBADF'); }) as typeof fs.closeSync);
    mock.method(shellHooks, 'unlinkSync', ((p: fs.PathLike) => {
      leftovers.push(String(p));
      throw new Error('EPERM');
    }) as typeof fs.unlinkSync);
    const res = await execCommand('echo small', { cwd: tmpCwd(), persistFullOutput: true, skipSnapshot: true });
    assert.equal(res.exitCode, 0);
    assert.match(res.stdout, /small/);
    // Small output fits inline, so nothing is kept on disk for retrieval.
    assert.equal(res.fullOutputPath, undefined);
  });
});

describe('killTree — Windows fallback', () => {
  it('falls back to proc.kill when taskkill fails and tolerates an already-dead process', () => {
    mock.method(shellHooks, 'platform', () => 'win32' as NodeJS.Platform);
    const execMock = mock.method(shellHooks, 'execSync', (() => { throw new Error('taskkill missing'); }) as never);
    const signals: string[] = [];
    const proc = {
      pid: 424242,
      kill(sig: string) { signals.push(sig); throw new Error('ESRCH'); },
    } as unknown as child_process.ChildProcess;
    assert.doesNotThrow(() => killTree(proc));
    assert.equal(execMock.mock.callCount(), 1);
    assert.match(String(execMock.mock.calls[0].arguments[0]), /taskkill \/pid 424242 \/T \/F/);
    assert.deepEqual(signals, ['SIGKILL']);
  });
});
