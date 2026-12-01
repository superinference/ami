import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import {
  SESSION_LOCK_FILE,
  acquireSessionLock,
  isSessionLockHeldLocally,
  releaseAllSessionLocks,
} from '../src/session';

function tmpDir(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'sess-lock-acquire-'));
  after(() => {
    releaseAllSessionLocks();
    fs.rmSync(d, { recursive: true, force: true });
  });
  return d;
}

describe('session-session-lock-acquire — local ownership map', () => {
  it('isSessionLockHeldLocally is true only until release on a fresh acquire', () => {
    const dir = tmpDir();
    assert.equal(isSessionLockHeldLocally(dir), false);
    const lock = acquireSessionLock(dir);
    assert.equal(lock.acquired, true);
    assert.equal(lock.fresh, true);
    assert.equal(isSessionLockHeldLocally(dir), true);
    lock.release();
    assert.equal(isSessionLockHeldLocally(dir), false);
    assert.equal(fs.existsSync(path.join(dir, SESSION_LOCK_FILE)), false);
  });

  it('re-entrant acquire does not add a second local holder entry', () => {
    const dir = tmpDir();
    const first = acquireSessionLock(dir);
    const again = acquireSessionLock(dir);
    assert.equal(again.fresh, false);
    assert.equal(isSessionLockHeldLocally(dir), true);
    again.release();
    assert.equal(isSessionLockHeldLocally(dir), true);
    assert.equal(fs.existsSync(path.join(dir, SESSION_LOCK_FILE)), true);
    first.release();
    assert.equal(isSessionLockHeldLocally(dir), false);
  });
});