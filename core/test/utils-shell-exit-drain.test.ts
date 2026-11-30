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
import { EXIT_DRAIN_QUIET_MS, HEAD_CHARS, TAIL_CHARS, createOutputBuffer, computeProgressSlices } from '../src/utils/shell-compute-progress-slices';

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

// How a child's output is split into chunks is up to the OS, so the paths that
// depend on it are driven here with chunks of a fixed size.
describe('saving the full output up to its cap', () => {
  for (const [cap, saved] of [[6, ['abcd', 'ef']], [4, ['abcd']]] as const) {
    it(`saves ${cap} bytes of twelve and ignores the rest`, async () => {
      const written: string[] = [];
      mock.method(shellHooks, 'getMaxPersistedOutputBytes', () => cap);
      mock.method(shellHooks, 'writeSync', ((_fd: number, data: Buffer) => { written.push(data.toString()); return data.length; }) as never);
      const shell = fakeShell();
      const result = execCommand('true', { cwd: process.cwd(), shellType: 'bash', timeout: 60_000, stallTimeoutMs: 0, persistFullOutput: true });
      await shell.started;
      for (const chunk of ['abcd', 'efgh', 'ijkl']) shell.stdout.write(chunk);
      shell.proc.emit('close', 0, null);
      const r = await result;
      assert.equal(r.stdout, 'abcdefghijkl');
      assert.deepEqual(written, [...saved]);
      assert.equal(r.fullOutputPath, undefined, 'nothing was dropped from memory, so no file is kept');
    });
  }
});

describe('the in-memory output window', () => {
  it('keeps the head and the last part, whatever the chunk boundaries', () => {
    const buffer = createOutputBuffer();
    buffer.push('h'.repeat(HEAD_CHARS - 1));
    buffer.push('hab');
    assert.equal(buffer.truncated(), false);
    buffer.push('c'.repeat(TAIL_CHARS - 2));
    buffer.push('d'.repeat(3));
    assert.equal(buffer.truncated(), true);
    const value = buffer.value();
    assert.ok(value.endsWith('c'.repeat(10) + 'ddd'));
    assert.match(value, /3 truncated/);
    buffer.push('e'.repeat(TAIL_CHARS + 5));
    assert.ok(buffer.value().endsWith('e'.repeat(TAIL_CHARS)));
  });

  it('slices progress text by lines, including text that starts with a newline', () => {
    assert.deepEqual(computeProgressSlices(''), { last5: '', last100: '', totalLines: 0 });
    const text = Array.from({ length: 120 }, (_, i) => `l${i}`).join('\n');
    const r = computeProgressSlices(text);
    assert.equal(r.totalLines, 120);
    assert.ok(r.last5.startsWith('l115'));
    assert.ok(r.last100.startsWith('l20'));
    for (const lines of [5, 100]) {
      const leading = '\n'.repeat(lines);
      assert.equal(computeProgressSlices(leading).last5.length > 0, true);
    }
  });
});
