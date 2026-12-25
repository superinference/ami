// file-lock: fail-closed steal decisions, a stale lock path that cannot be removed,
// and the lost-lock (compromised) callbacks of both lock flavours. Temp dirs only.
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { spawnSync } from 'child_process';
import { withFileLock, withFileLockSync } from '../src/utils/file-lock';

let tmpDir = '';
beforeEach(() => { tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-lock-seam-')); });
afterEach(() => { fs.rmSync(tmpDir, { recursive: true, force: true }); });

function plantLock(target: string, identity: Record<string, unknown>): string {
  const lockDir = `${target}.lock`;
  fs.mkdirSync(lockDir);
  fs.writeFileSync(path.join(lockDir, 'pid'), String(identity.pid));
  fs.writeFileSync(path.join(lockDir, 'identity'), JSON.stringify(identity));
  return lockDir;
}

describe('fail-closed steal', () => {
  it('steals a lock whose recorded holder has exited', () => {
    const target = path.join(tmpDir, 'a');
    const deadPid = spawnSync(process.execPath, ['-e', '']).pid as number;
    plantLock(target, { pid: deadPid, processStartTimeMs: null, spawnToken: 'other' });
    assert.equal(withFileLockSync(target, () => 'ran', { failClosed: true, retries: 0 }), 'ran');
  });
  it('never steals a lock recorded as held by this process', () => {
    const target = path.join(tmpDir, 'b');
    plantLock(target, { pid: process.pid, processStartTimeMs: null, spawnToken: 'other' });
    assert.throws(() => withFileLockSync(target, () => 'ran', { failClosed: true, retries: 0, minTimeout: 0 }), /Could not acquire lock/);
  });
});

describe('stale lock path that cannot be removed', () => {
  it('a stale lock path that is a plain file is not acquired', () => {
    const target = path.join(tmpDir, 'c');
    const lockPath = `${target}.lock`;
    fs.writeFileSync(lockPath, 'not a dir');
    const old = Date.now() / 1000 - 3600;
    fs.utimesSync(lockPath, old, old);
    assert.throws(() => withFileLockSync(target, () => 'ran', { retries: 0, minTimeout: 0, staleMs: 1 }), /Could not acquire lock/);
  });
});

describe('lost-lock callbacks', () => {
  it('sync: reports a lock removed during the critical section, swallowing a throwing callback', () => {
    const target = path.join(tmpDir, 'd');
    let reported = 0;
    const out = withFileLockSync(target, () => {
      fs.rmSync(`${target}.lock`, { recursive: true, force: true });
      return 'ok';
    }, { onCompromised: () => { reported++; throw new Error('callback failed'); } });
    assert.equal(out, 'ok');
    assert.equal(reported, 1);
  });
  it('async: the refresh timer reports a lost lock once, swallowing a throwing callback', async () => {
    const target = path.join(tmpDir, 'e');
    let reported = 0;
    await withFileLock(target, async () => {
      fs.rmSync(`${target}.lock`, { recursive: true, force: true });
      await new Promise((r) => setTimeout(r, 60));
    }, { refreshMs: 5, onCompromised: () => { reported++; throw new Error('callback failed'); } });
    assert.equal(reported, 1);
  });
});
