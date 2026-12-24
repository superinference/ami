import { test, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import { runCommandHookAsync, hookSpawnHooks } from '../src/hooks-run-command-hook-async.ts';

function fakeChild(writeThrows: boolean) {
  const proc = new EventEmitter() as EventEmitter & Record<string, unknown>;
  const stdin = new EventEmitter() as EventEmitter & Record<string, unknown>;
  let ended = 0;
  stdin.write = () => { if (writeThrows) throw new Error('write failed'); return true; };
  stdin.end = () => { ended++; };
  proc.stdin = stdin;
  proc.stdout = new EventEmitter();
  proc.stderr = new EventEmitter();
  proc.pid = undefined;
  proc.kill = () => true;
  return { proc, stdin, ended: () => ended };
}

test('a synchronous stdin write failure still closes stdin and the hook completes', async () => {
  const f = fakeChild(true);
  const m = mock.method(hookSpawnHooks, 'spawn', () => {
    setImmediate(() => {
      f.stdin.emit('error', Object.assign(new Error('io'), { code: 'EIO' }));
      f.stdin.emit('error', Object.assign(new Error('pipe'), { code: 'EPIPE' }));
      f.proc.emit('close', 0);
    });
    return f.proc;
  });
  try {
    const r = await runCommandHookAsync('true', process.cwd(), {}, 5_000, '{"e":1}\n');
    assert.equal(r.exitCode, 0);
    assert.equal(f.ended(), 1);
  } finally {
    m.mock.restore();
  }
});
