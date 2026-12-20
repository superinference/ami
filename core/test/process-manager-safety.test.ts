import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { spawn } from 'child_process';
import { MAX_BACKGROUND_PROCESSES, isProcessAlive } from '../src/process-manager';

describe('MAX_BACKGROUND_PROCESSES', () => {
  it('is 20', () => {
    assert.equal(MAX_BACKGROUND_PROCESSES, 20);
  });
});

describe('isProcessAlive', () => {
  it('returns true for current process', () => {
    assert.equal(isProcessAlive(process.pid), true);
  });

  it('returns false for nonexistent PID', () => {
    assert.equal(isProcessAlive(99999999), false);
  });

  it('returns true for a running child process', () => {
    const child = spawn('sleep', ['60'], { stdio: 'ignore' });
    try {
      assert.equal(isProcessAlive(child.pid!), true);
    } finally {
      child.kill('SIGKILL');
    }
  });
});

