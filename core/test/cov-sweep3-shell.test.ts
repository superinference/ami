/**
 * shell edges: the synchronous exec watchdog with no / empty argv, a child that
 * closes stdin before the input is written, and a process table with a cycle.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { collectProcessTree, execFileNoThrow, execFileSyncWatched, shellHooks } from '../src/utils/shell';

const realExecSync = shellHooks.execSync;
afterEach(() => { shellHooks.execSync = realExecSync; });

describe('shell sweep3', () => {
  it('runs a file with no argv and with an empty argv', () => {
    assert.equal(String(execFileSyncWatched('true')), '');
    assert.equal(String(execFileSyncWatched('true', [])), '');
  });

  it('swallows EPIPE when the child closes stdin before reading', async () => {
    const r = await execFileNoThrow('sh', ['-c', 'exec 0<&-; echo closed'], { input: 'x'.repeat(4 * 1024 * 1024) });
    assert.equal(r.code, 0);
    assert.equal(r.stdout.trim(), 'closed');
  });

  it('visits each pid once when the process table has a cycle', () => {
    shellHooks.execSync = (() => '  PID  PPID\n 100 1\n 200 100\n 100 200\n 300 200\n') as unknown as typeof shellHooks.execSync;
    assert.deepEqual(collectProcessTree(100).sort(), [100, 200, 300]);
  });
});
