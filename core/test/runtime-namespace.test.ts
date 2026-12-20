import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { runtimeInstancePid, isPidAlive, instanceScopedTempName } from '../src/utils/runtime-namespace';

describe('runtimeInstancePid', () => {
  it('returns this process PID', () => {
    assert.equal(runtimeInstancePid(), process.pid);
  });
});

describe('isPidAlive', () => {
  it('reports the current process as alive', () => {
    assert.equal(isPidAlive(process.pid), true);
  });

  it('reports a definitely-dead PID as not alive', () => {
    // PID 2^31-1 is effectively never a running process → ESRCH.
    assert.equal(isPidAlive(2147483647), false);
  });

  it('treats a non-ESRCH error (EPERM/other) as alive', () => {
    // PID 1 (init) exists but is typically not killable by an unprivileged
    // process → EPERM, which must be read as "alive" (never ESRCH).
    assert.equal(isPidAlive(1), true);
  });
});

describe('instanceScopedTempName', () => {
  it('embeds the current PID by default', () => {
    assert.equal(instanceScopedTempName('/a/config.json'), `/a/config.json.${process.pid}.tmp`);
  });

  it('accepts an explicit PID', () => {
    assert.equal(instanceScopedTempName('/a/config.json', 4242), '/a/config.json.4242.tmp');
  });

  it('gives two different PIDs isolated scratch names (no collision)', () => {
    assert.notEqual(
      instanceScopedTempName('/x/f', 100),
      instanceScopedTempName('/x/f', 200),
    );
  });
});

