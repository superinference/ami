import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { SESSION_LOCK_FILE, acquireSessionLock, readSessionFence, assertSessionFence, SessionFenceError, type SessionLockDeps, type SessionLockPayload } from '../src/session';

function tmpDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'sess-fence-'));
}

/** Seed a lock file on disk with a full identity-bearing payload. */
function seedLock(dir: string, payload: Partial<SessionLockPayload> & { pid: number }): string {
  const lockPath = path.join(dir, SESSION_LOCK_FILE);
  const full: SessionLockPayload = {
    startedAt: Date.now(),
    execPath: '/x',
    ...payload,
  };
  fs.writeFileSync(lockPath, JSON.stringify(full));
  return lockPath;
}

function backdate(lockPath: string, agoMs: number): void {
  const t = (Date.now() - agoMs) / 1000;
  fs.utimesSync(lockPath, t, t);
}

const ABSENT_PID = 2 ** 30;

describe('session ownership — monotonic fence on acquire/reclaim', () => {
  afterEach(() => { /* temp dirs are per-test */ });

  it('a fresh acquire records runtimeFence 1 + identity', () => {
    const dir = tmpDir();
    const h = acquireSessionLock(dir);
    assert.equal(h.acquired, true);
    assert.equal(h.runtimeFence, 1);
    const payload = JSON.parse(fs.readFileSync(path.join(dir, SESSION_LOCK_FILE), 'utf-8'));
    assert.equal(payload.runtimeFence, 1);
    assert.equal(payload.pid, process.pid);
    assert.ok(typeof payload.spawnToken === 'string');
    assert.ok('processStartTimeMs' in payload);
    h.release();
  });

  it('reclaiming a provably-dead identity owner bumps the fence (prior + 1)', () => {
    const dir = tmpDir();
    // Prior owner: a dead pid, identity-bearing, fence 7.
    seedLock(dir, { pid: ABSENT_PID, processStartTimeMs: 1234, spawnToken: 'old', runtimeFence: 7 });
    const deps: Partial<SessionLockDeps> = { isPidAlive: (p) => p === process.pid };
    const h = acquireSessionLock(dir, deps);
    assert.equal(h.acquired, true);
    assert.equal(h.runtimeFence, 8); // 7 + 1
    h.release();
  });
});

describe('session ownership — fail-closed takeover (the behavior change)', () => {
  it('does NOT steal an identity-bearing lock whose live owner is unverifiable, even when mtime is ancient', () => {
    const dir = tmpDir();
    const lockPath = seedLock(dir, {
      pid: 55555,
      processStartTimeMs: null, // host couldn't record it
      spawnToken: null,
      runtimeFence: 3,
    });
    backdate(lockPath, 10 * 60 * 60 * 1000); // 10h — far past the legacy stale window
    // The seeded pid is "alive" but has no reuse-safe evidence ⇒ indeterminate.
    const deps: Partial<SessionLockDeps> = { isPidAlive: (p) => p === 55555 || p === process.pid };
    const h = acquireSessionLock(dir, deps);
    // Fail-closed: a stale-mtime indeterminate owner is NOT reclaimed.
    assert.equal(h.acquired, false);
    assert.equal(h.pid, 55555);
  });

  it('DOES steal an identity-bearing lock whose owner PID is absent (exited)', () => {
    const dir = tmpDir();
    seedLock(dir, { pid: ABSENT_PID, processStartTimeMs: null, spawnToken: null, runtimeFence: 2 });
    const deps: Partial<SessionLockDeps> = { isPidAlive: (p) => p === process.pid };
    const h = acquireSessionLock(dir, deps);
    assert.equal(h.acquired, true);
    assert.equal(h.runtimeFence, 3);
    h.release();
  });

  it('DOES steal when the live PID identity mismatches (PID reuse)', () => {
    const dir = tmpDir();
    seedLock(dir, { pid: 55555, processStartTimeMs: 1000, spawnToken: null, runtimeFence: 4 });
    const deps: Partial<SessionLockDeps> = {
      isPidAlive: (p) => p === 55555 || p === process.pid,
      // The live pid 55555 now reports a very different start time ⇒ reuse.
      readProcessStartTimeMs: (p) => (p === 55555 ? 999_999_999 : 0),
    };
    const h = acquireSessionLock(dir, deps);
    assert.equal(h.acquired, true);
    assert.equal(h.runtimeFence, 5);
    h.release();
  });
});

describe('session ownership — fence read/assert helpers', () => {
    it('readSessionFence is null when there is no lock', () => {
    assert.equal(readSessionFence(tmpDir()), null);
  });

  it('assertSessionFence throws SessionFenceError when superseded', () => {
    const dir = tmpDir();
    seedLock(dir, { pid: process.pid, runtimeFence: 9 });
    assert.doesNotThrow(() => assertSessionFence(dir, 9));
    try {
      assertSessionFence(dir, 8);
      assert.fail('expected SessionFenceError');
    } catch (err) {
      assert.ok(err instanceof SessionFenceError);
      assert.equal((err as SessionFenceError).expectedFence, 8);
      assert.equal((err as SessionFenceError).currentFence, 9);
    }
  });

  });

