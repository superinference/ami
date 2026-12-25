/**
 * ProcessManager edges driven through the spawn seam with a fake child: a
 * process error with a background timeout armed (and a repeated error after
 * finalization), output past the byte cap, and a bad cwd when the task output
 * directory is gone.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { EventEmitter } from 'node:events';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager, spawnHooks, cwdHooks, type CompletedTaskEvent } from '../src/process-manager';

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
  const p = new EventEmitter() as EventEmitter & { pid: number; stdout: EventEmitter; stderr: EventEmitter; kill: () => boolean; killed: boolean };
  p.pid = 2 ** 22 + 12345; // not a live pid on this host
  p.stdout = new EventEmitter();
  p.stderr = new EventEmitter();
  p.killed = false;
  p.kill = () => { p.killed = true; return true; };
  return p;
}

describe('ProcessManager with a fake child', () => {
  it('a process error clears the armed timeout and a second error is ignored', () => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-pm-'));
    pm = new ProcessManager(tmp, 'mr-session-a');
    const proc = fakeProc();
    spawnHooks.spawn = () => proc as never;
    const done: CompletedTaskEvent[] = [];
    pm.on('complete', (e: CompletedTaskEvent) => done.push(e));
    const id = pm.spawn('sleep 100', { cwd: tmp, timeoutMs: 60_000 });
    proc.emit('error', new Error('boom'));
    proc.emit('error', new Error('again'));
    assert.equal(pm.get(id)?.status, 'failed');
    assert.equal(done.length, 1);
  });

  it('drops output that arrives after the byte cap was reached', () => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-pm-'));
    pm = new ProcessManager(tmp, 'mr-session-b');
    const proc = fakeProc();
    spawnHooks.spawn = () => proc as never;
    const id = pm.spawn('yes', { cwd: tmp, maxOutputBytes: 8 });
    proc.stdout.emit('data', Buffer.from('0123456789'));
    proc.stdout.emit('data', Buffer.from('more'));
    const out = fs.readFileSync(pm.get(id)!.outputPath, 'utf8');
    assert.ok(out.startsWith('01234567'));
    assert.ok(!out.includes('more'));
  });

  it('a bad cwd still yields a failed task when the output directory is gone', () => {
    tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-pm-'));
    pm = new ProcessManager(tmp, 'mr-session-c');
    const tasksDir = (pm as unknown as { tasksDir: string }).tasksDir;
    fs.rmSync(tasksDir, { recursive: true, force: true });
    const realReal = cwdHooks.realpathSync;
    cwdHooks.realpathSync = () => { throw new Error('gone'); };
    try {
      const id = pm.spawn('true', { cwd: path.join(tmp, 'does-not-exist') });
      assert.equal(pm.get(id)?.status, 'failed');
    } finally {
      cwdHooks.realpathSync = realReal;
    }
  });
});
