/**
 * After the shell exits while its pipes stay open, execCommand waits until the
 * output has been quiet, extending the wait for output that is still arriving.
 * Time is mocked, so every path runs the same way on every machine.
 */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { PassThrough } from 'node:stream';
import { execCommand, shellHooks } from '../src/utils/shell';
import { EXIT_DRAIN_QUIET_MS } from '../src/utils/shell-compute-progress-slices';

afterEach(() => { mock.timers.reset(); mock.restoreAll(); });

function fakeShell() {
  const proc = new EventEmitter() as EventEmitter & Record<string, unknown>;
  const stdout = new PassThrough();
  const stderr = new PassThrough();
  Object.assign(proc, { stdout, stderr, stdin: new PassThrough(), pid: undefined, killed: false, kill: () => true, unref: () => {} });
  let spawned!: () => void;
  const started = new Promise<void>((resolve) => { spawned = resolve; });
  mock.method(shellHooks, 'spawn', (() => { queueMicrotask(spawned); return proc; }) as never);
  return { proc, stdout, stderr, started };
}

const run = () => execCommand('true', { cwd: process.cwd(), shellType: 'bash', timeout: 60_000, stallTimeoutMs: 0 });

describe('draining output after the shell exits', () => {
  it('keeps waiting while output is still arriving, then concludes with the exit code', async () => {
    mock.timers.enable({ apis: ['setTimeout', 'Date'] });
    const { proc, stdout, started } = fakeShell();
    let settled = false;
    const result = run().finally(() => { settled = true; });
    await started;
    proc.emit('exit', 3, null);
    mock.timers.tick(EXIT_DRAIN_QUIET_MS - 1);
    stdout.write('late tail');
    mock.timers.tick(1);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(settled, false, 'output arrived inside the quiet window');
    mock.timers.tick(EXIT_DRAIN_QUIET_MS);
    const r = await result;
    assert.equal(r.exitCode, 3);
    assert.equal(r.stdout, 'late tail');
    assert.equal(stdout.destroyed, true, 'the pipe held open by a grandchild is released');
  });

  for (const stream of ['stdout', 'stderr'] as const) {
    it(`ignores a bad-descriptor error on ${stream} and reports any other one`, async () => {
      const shell = fakeShell();
      const result = run();
      await shell.started;
      shell[stream].emit('error', Object.assign(new Error('bad fd'), { code: 'EBADF' }));
      shell[stream].emit('error', Object.assign(new Error('pipe broke'), { code: 'EIO' }));
      const r = await result;
      assert.equal(r.exitCode, null);
      assert.match(r.stderr, /pipe broke/);
      assert.doesNotMatch(r.stderr, /bad fd/);
    });
  }
});
