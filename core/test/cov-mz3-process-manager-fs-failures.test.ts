/**
 * ProcessManager keeps going when its best-effort fs calls fail: a closed
 * output fd at spawn failure / process error, an abort callback that throws,
 * and an output path that cannot be removed (a non-empty directory).
 */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, spawnHooks, STALL_CHECK_INTERVAL_MS } from '../src/process-manager';

const realSpawn = spawnHooks.spawn;
let pm: ProcessManager | undefined;
let tmp = '';
afterEach(() => {
  spawnHooks.spawn = realSpawn;
  try { pm?.cleanup(); } catch { /* ignore */ }
  pm = undefined;
  if (tmp) fs.rmSync(tmp, { recursive: true, force: true });
  tmp = '';
});

function fakeProc() {
  const p = new EventEmitter() as EventEmitter & { pid: number; stdout: EventEmitter; stderr: EventEmitter; kill: () => boolean };
  p.pid = 2 ** 22 + 23456;
  p.stdout = new EventEmitter();
  p.stderr = new EventEmitter();
  p.kill = () => true;
  return p;
}

function setup(name: string) {
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mz3-pm-'));
  pm = new ProcessManager(tmp, name);
  return pm;
}

/** A path that rmSync({force}) refuses: a directory with a file in it. */
function undeletable(): string {
  const d = path.join(tmp, 'busy-out');
  fs.mkdirSync(d);
  fs.writeFileSync(path.join(d, 'x'), 'x');
  return d;
}

describe('ProcessManager best-effort fs failures', () => {
  it('spawn failure after the output fd was closed still yields a failed task', () => {
    const p = setup('mz3-a');
    spawnHooks.spawn = ((_s: string, _a: string[], o: { stdio: unknown[] }) => {
      fs.closeSync(o.stdio[1] as number);
      throw new Error('no shell');
    }) as never;
    const id = p.spawn('true', { cwd: tmp, fileMode: true });
    assert.equal(p.get(id)?.status, 'failed');
  });

  it('a process error after the output fd was closed still completes once', () => {
    const p = setup('mz3-b');
    const proc = fakeProc();
    let fd = -1;
    spawnHooks.spawn = ((_s: string, _a: string[], o: { stdio: unknown[] }) => { fd = o.stdio[1] as number; return proc; }) as never;
    const done: unknown[] = [];
    p.on('complete', (e) => done.push(e));
    const id = p.spawn('sleep 9', { cwd: tmp, fileMode: true });
    fs.closeSync(fd);
    proc.emit('error', new Error('boom'));
    assert.equal(p.get(id)?.status, 'failed');
    assert.equal(done.length, 1);
  });

  it('file mode: the stall tick stops once the byte cap kills the task', () => {
    mock.timers.enable({ apis: ['setInterval', 'setTimeout'] });
    try {
      const p = setup('mz3-c');
      const proc = fakeProc();
      let fd = -1;
      spawnHooks.spawn = ((_s: string, _a: string[], o: { stdio: unknown[] }) => { fd = o.stdio[1] as number; return proc; }) as never;
      const id = p.spawn('yes', { cwd: tmp, fileMode: true, maxOutputBytes: 4 });
      fs.writeSync(fd, Buffer.from('0123456789'));
      mock.timers.tick(STALL_CHECK_INTERVAL_MS);
      assert.notEqual(p.get(id)?.status, 'running');
    } finally {
      mock.timers.reset();
    }
  });

  it('a throwing abort callback does not break kill', () => {
    const p = setup('mz3-d');
    p.registerAgent('agent-x', { command: 'c', description: 'd', outputPath: '', abortFn: () => { throw new Error('already aborted'); } });
    assert.equal(p.kill('agent-x'), true);
    assert.equal(p.get('agent-x')?.status, 'killed');
  });

  it('removeTask and deleteRedundantOutput survive an output path that cannot be removed', () => {
    const p = setup('mz3-e');
    const out = undeletable();
    p.registerAgent('agent-y', { command: 'c', description: 'd', outputPath: out, abortFn: () => {} });
    p.kill('agent-y');
    assert.equal(p.deleteRedundantOutput('agent-y', 0), true);
    assert.equal(p.get('agent-y')?.outputPath, '');
    p.registerAgent('agent-z', { command: 'c', description: 'd', outputPath: out, abortFn: () => {} });
    p.kill('agent-z');
    assert.equal(p.removeTask('agent-z'), true);
    assert.equal(p.get('agent-z'), null);
    assert.ok(fs.existsSync(out));
  });
});
