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

// Race-only arms, reached by patching the shared builtin `fs` object and syncing
// it into the ESM namespace (no source seam needed).
import { createRequire, syncBuiltinESMExports } from 'module';
import { mock } from 'node:test';
const realFs = createRequire(import.meta.url)('fs') as typeof fs;
function patchFs<K extends keyof typeof fs>(name: K, impl: (...a: unknown[]) => unknown): () => void {
  const m = mock.method(realFs as unknown as Record<string, (...a: unknown[]) => unknown>, name as string, impl);
  syncBuiltinESMExports();
  return () => { m.mock.restore(); syncBuiltinESMExports(); };
}

describe('race-only arms', () => {
  it('a corrupt fence and a partial identity still let a dead holder be reclaimed with fence 1', () => {
    const target = path.join(tmpDir, 'f');
    const deadPid = spawnSync(process.execPath, ['-e', '']).pid as number;
    const lockDir = plantLock(target, { pid: deadPid, processStartTimeMs: 123 });
    fs.writeFileSync(path.join(lockDir, 'fence'), 'not-a-number');
    const fence = withFileLockSync(target, () => fs.readFileSync(path.join(lockDir, 'fence'), 'utf-8'), { failClosed: true, retries: 0 });
    assert.equal(fence, '1');
  });
  it('a reclaim that loses the re-create race reports the lock as still held', () => {
    const target = path.join(tmpDir, 'g');
    const deadPid = spawnSync(process.execPath, ['-e', '']).pid as number;
    plantLock(target, { pid: deadPid, processStartTimeMs: null, spawnToken: 'other' });
    const restore = patchFs('mkdirSync', () => { throw Object.assign(new Error('exists'), { code: 'EEXIST' }); });
    try {
      assert.throws(() => withFileLockSync(target, () => 'ran', { retries: 0 }), /Could not acquire lock/);
    } finally { restore(); }
  });
  it('async: a heartbeat whose mtime refresh fails reports the lock as gone', async () => {
    const target = path.join(tmpDir, 'h');
    const messages: string[] = [];
    let restore = () => {};
    await withFileLock(target, async () => {
      restore = patchFs('utimesSync', () => { throw new Error('EPERM'); });
      await new Promise((r) => setTimeout(r, 40));
    }, { refreshMs: 5, onCompromised: (e) => messages.push(e.message) });
    restore();
    assert.equal(messages.length, 1);
    assert.match(messages[0], /disappeared/);
  });
});
