import { describe, it, after, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { SESSION_LOCK_FILE, acquireSessionLock, checkSessionLock, releaseAllSessionLocks } from '../src/session';
import { fsHooks } from '../src/utils/fs-atomic';

const dirs: string[] = [];
function tmpDir(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-lock-'));
  dirs.push(d);
  return d;
}
after(() => {
  releaseAllSessionLocks();
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

function writeLegacyLock(dir: string, payload: Record<string, unknown>): string {
  const p = path.join(dir, SESSION_LOCK_FILE);
  fs.writeFileSync(p, JSON.stringify(payload));
  return p;
}

const otherPid = 2_000_000_001;

describe('session lock acquire — reclaim edge paths', () => {
  it('reclaims a legacy lock whose live holder is an unrelated program with no execPath', () => {
    const dir = tmpDir();
    writeLegacyLock(dir, { pid: otherPid, startedAt: Date.now() });
    const lock = acquireSessionLock(dir, { isPidAlive: () => true, getProcessCommand: () => 'node /srv/other.js' });
    assert.equal(lock.acquired, true);
    assert.equal(lock.fresh, true);
    lock.release();
  });

  it('keeps a legacy lock whose live holder matches the recorded execPath', () => {
    const dir = tmpDir();
    writeLegacyLock(dir, { pid: otherPid, startedAt: Date.now(), execPath: '/opt/bin/mynode' });
    const lock = acquireSessionLock(dir, { isPidAlive: () => true, getProcessCommand: () => '/opt/bin/mynode x' });
    assert.equal(lock.acquired, false);
    assert.equal(lock.pid, otherPid);
    lock.release();
    assert.equal(fs.existsSync(path.join(dir, SESSION_LOCK_FILE)), true);
  });

  it('reports not acquired when the re-read after a create shows another owner', () => {
    const dir = tmpDir();
    const real = fsHooks.writeFileSync;
    const write = mock.method(fsHooks, 'writeFileSync', (p: fs.PathOrFileDescriptor, _d: unknown, o: fs.WriteFileOptions) =>
      real(p, JSON.stringify({ pid: otherPid, startedAt: Date.now() }), o));
    try {
      const lock = acquireSessionLock(dir);
      assert.equal(lock.acquired, false);
      assert.equal(lock.pid, otherPid);
      lock.release();
      assert.equal(fs.existsSync(path.join(dir, SESSION_LOCK_FILE)), true);
    } finally {
      write.mock.restore();
    }
  });

  it('gives up after the bounded reclaim retry when the stale lock cannot be unlinked', () => {
    const dir = tmpDir();
    writeLegacyLock(dir, { pid: otherPid, startedAt: Date.now() });
    const unlink = mock.method(fsHooks, 'unlinkSync', () => { throw Object.assign(new Error('EBUSY'), { code: 'EBUSY' }); });
    try {
      const lock = acquireSessionLock(dir, { isPidAlive: () => false, isWsl: () => false });
      assert.equal(lock.acquired, false);
      assert.equal(lock.pid, otherPid);
      assert.equal(unlink.mock.callCount(), 2);
      lock.release();
      assert.equal(unlink.mock.callCount(), 2);
    } finally {
      unlink.mock.restore();
    }
  });
});

describe('checkSessionLock — disabled and unlink-failure paths', () => {
  it('reports free when session locking is force-disabled', () => {
    const dir = tmpDir();
    writeLegacyLock(dir, { pid: otherPid, startedAt: Date.now() });
    const prev = process.env.AMI_DISABLE_SESSION_LOCK;
    process.env.AMI_DISABLE_SESSION_LOCK = '1';
    try {
      assert.deepEqual(checkSessionLock(dir, { isPidAlive: () => true, getProcessCommand: () => 'ami' }), { kind: 'free' });
      const lock = acquireSessionLock(dir);
      assert.equal(lock.acquired, true);
      assert.equal(lock.fresh, false);
      lock.release();
    } finally {
      if (prev === undefined) delete process.env.AMI_DISABLE_SESSION_LOCK; else process.env.AMI_DISABLE_SESSION_LOCK = prev;
    }
  });

  it('reports free for a corrupt lock even when unlinking it fails', () => {
    const dir = tmpDir();
    fs.writeFileSync(path.join(dir, SESSION_LOCK_FILE), '{not json');
    const unlink = mock.method(fsHooks, 'unlinkSync', () => { throw new Error('EPERM'); });
    try {
      assert.deepEqual(checkSessionLock(dir), { kind: 'free' });
    } finally {
      unlink.mock.restore();
    }
  });

  it('reports free for a stale lock even when unlinking it fails', () => {
    const dir = tmpDir();
    writeLegacyLock(dir, { pid: otherPid, startedAt: Date.now() });
    const unlink = mock.method(fsHooks, 'unlinkSync', () => { throw new Error('EPERM'); });
    try {
      assert.deepEqual(checkSessionLock(dir, { isPidAlive: () => false, isWsl: () => false }), { kind: 'free' });
      assert.equal(unlink.mock.callCount(), 1);
    } finally {
      unlink.mock.restore();
    }
  });
});
