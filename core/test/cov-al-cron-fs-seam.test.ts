/**
 * CronScheduler I/O failure paths, driven through the `fsOps` seam so every
 * failed read / write / cleanup is deterministic (no chmod, works as root).
 */
import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { CronScheduler, getScheduler, releaseAllCronLocks, resetScheduler } from '../src/cron';

const dirs: string[] = [];
function tmp(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'si-cron-seam-'));
  dirs.push(d);
  return d;
}
afterEach(() => {
  resetScheduler();
  releaseAllCronLocks();
  for (const d of dirs.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});

function boom(): never { throw new Error('io fault'); }

/** Scheduler whose fs operations can be overridden per test. */
class SeamScheduler extends CronScheduler {
  setFs(over: Partial<typeof fs>): void {
    (this as unknown as { fsOps: unknown }).fsOps = { ...fs, ...over };
  }
  priv(): Record<string, (...a: unknown[]) => unknown> & Record<string, unknown> {
    return this as unknown as Record<string, (...a: unknown[]) => unknown> & Record<string, unknown>;
  }
}

function writePersist(s: SeamScheduler, content: string): string {
  const p = s.priv().persistPath as unknown as string;
  fs.mkdirSync(path.dirname(p), { recursive: true });
  fs.writeFileSync(p, content);
  return p;
}

function validJob(id: string, extra: Record<string, unknown> = {}) {
  return { id, cron: '*/5 * * * *', prompt: 'p', recurring: true, durable: true, createdAt: Date.now(), ...extra };
}

describe('CronScheduler fsOps seam', () => {
  it('update/markRun on non-durable or missing jobs', () => {
    const s = new SeamScheduler(tmp(), 'sess-a');
    const j = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true, durable: false });
    assert.equal(s.update(j.id, { prompt: 'y' })!.prompt, 'y');
    s.markRun('nope');
    assert.equal(s.get(j.id)!.prompt, 'y');
  });

  it('getDueJobs skips a job without nextRun', () => {
    const s = new SeamScheduler(tmp(), 'sess-b');
    const j = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true });
    s.get(j.id)!.nextRun = undefined;
    assert.deepEqual(s.getDueJobs(), []);
  });

  it('safeComputeNextRun returns null when compute throws', () => {
    const s = new SeamScheduler(tmp(), 'sess-c');
    s.computeNextRun = () => { throw new Error('bad'); };
    assert.equal(s.safeComputeNextRun('* * * * *'), null);
  });

  it('reloadDurable: missing file drops durable jobs, corrupt / non-array ignored', () => {
    const s = new SeamScheduler(tmp(), 'sess-d');
    const d = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true, durable: true });
    const m = s.create({ cron: '*/5 * * * *', prompt: 'm', recurring: true, durable: false });
    const p = s.priv().persistPath as unknown as string;
    writePersist(s, '{not json');
    s.priv().reloadDurable();
    assert.ok(s.get(d.id));
    writePersist(s, '{"a":1}');
    s.priv().reloadDurable();
    assert.ok(s.get(d.id));
    fs.rmSync(p);
    s.priv().reloadDurable();
    assert.equal(s.get(d.id), undefined);
    assert.ok(s.get(m.id));
  });

  it('stopWatching tolerates a close() that throws', () => {
    const s = new SeamScheduler(tmp(), 'sess-e');
    (s.priv() as Record<string, unknown>).watcher = { close: boom };
    s.priv().stopWatching();
    assert.equal(s.priv().watcher, null);
  });

  it('heartbeatLock: unreadable lock → compromised; failed write is tolerated', () => {
    const s = new SeamScheduler(tmp(), 'sess-f');
    assert.equal(s.priv().acquireLock(), true);
    s.setFs({ writeFileSync: boom as typeof fs.writeFileSync });
    s.priv().heartbeatLock();
    assert.equal(s.priv().holdsLock, true);
    s.setFs({ readFileSync: boom as typeof fs.readFileSync });
    s.priv().heartbeatLock();
    assert.equal(s.priv().holdsLock, false);
  });

  it('acquireLock: unreadable lock is reclaimed; a total fault returns false', () => {
    const s = new SeamScheduler(tmp(), 'sess-g');
    const lockPath = s.priv().lockPath as unknown as string;
    fs.mkdirSync(path.dirname(lockPath), { recursive: true });
    fs.writeFileSync(lockPath, 'x');
    const realRead = fs.readFileSync;
    s.setFs({ readFileSync: ((p: fs.PathOrFileDescriptor, o?: unknown) => (p === lockPath ? boom() : realRead(p, o as BufferEncoding))) as typeof fs.readFileSync });
    assert.equal(s.priv().acquireLock(), true);
    const s2 = new SeamScheduler(tmp(), 'sess-h');
    s2.setFs({ existsSync: boom as typeof fs.existsSync });
    assert.equal(s2.priv().acquireLock(), false);
  });

  it('releaseLock swallows faults (via releaseAllCronLocks)', () => {
    const s = new SeamScheduler(tmp(), 'sess-i');
    assert.equal(s.priv().acquireLock(), true);
    s.setFs({ existsSync: boom as typeof fs.existsSync });
    assert.doesNotThrow(() => releaseAllCronLocks());
    assert.equal(s.priv().holdsLock, false);
  });

  it('detectMissedTasks falls back to createdAt when never fired', () => {
    const s = new SeamScheduler(tmp(), 'sess-j');
    const j = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true });
    const job = s.get(j.id)!;
    job.lastFiredAt = undefined;
    job.createdAt = Date.now() - 3_600_000;
    assert.ok(s.detectMissedTasks().some(m => m.id === j.id));
  });

  it('expireOld skips one-shot jobs', () => {
    const s = new SeamScheduler(tmp(), 'sess-k');
    const j = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: false });
    s.get(j.id)!.createdAt = 0;
    s.priv().expireOld();
    assert.ok(s.get(j.id));
  });

  it('loadDurable: non-Error read fault, corrupt and non-array files with failing unlink', () => {
    const s = new SeamScheduler(tmp(), 'sess-l');
    s.setFs({ readFileSync: (() => { throw 'str-fault'; }) as typeof fs.readFileSync });
    s.priv().loadDurable();
    s.setFs({ unlinkSync: boom as typeof fs.unlinkSync });
    const p = writePersist(s, '{corrupt');
    s.priv().loadDurable();
    assert.ok(fs.existsSync(p));
    writePersist(s, '{"x":1}');
    s.priv().loadDurable();
    assert.ok(fs.existsSync(p));
    s.setFs({});
    s.priv().loadDurable();
    assert.equal(fs.existsSync(p), false);
  });

  it('isValidPersistedJob rejects bad field types and bad crons', () => {
    const s = new SeamScheduler(tmp(), 'sess-m');
    const v = s.priv().isValidPersistedJob as (e: unknown) => boolean;
    assert.equal(v.call(s, { ...validJob('a'), id: 1 }), false);
    assert.equal(v.call(s, { ...validJob('a'), cron: 1 }), false);
    assert.equal(v.call(s, { ...validJob('a'), prompt: 1 }), false);
    assert.equal(v.call(s, { ...validJob('a'), cron: 'nope' }), false);
    assert.equal(v.call(s, validJob('a')), true);
  });

  it('saveDurable: failed temp cleanup and failed mkdir are swallowed', () => {
    const s = new SeamScheduler(tmp(), 'sess-n');
    s.setFs({ renameSync: boom as typeof fs.renameSync, unlinkSync: boom as typeof fs.unlinkSync });
    assert.doesNotThrow(() => s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true, durable: true }));
    s.setFs({ mkdirSync: boom as typeof fs.mkdirSync });
    assert.doesNotThrow(() => s.create({ cron: '*/5 * * * *', prompt: 'y', recurring: true, durable: true }));
  });

  it('update persists a durable job', () => {
    const s = new SeamScheduler(tmp(), 'sess-o');
    const j = s.create({ cron: '*/5 * * * *', prompt: 'x', recurring: true, durable: true });
    s.update(j.id, { prompt: 'z' });
    const saved = JSON.parse(fs.readFileSync(s.priv().persistPath as unknown as string, 'utf-8'));
    assert.equal(saved[0].prompt, 'z');
  });

  it('acquireLock: failed pid rewrite and failed stale unlink are tolerated', () => {
    const s = new SeamScheduler(tmp(), 'sess-p');
    const lockPath = s.priv().lockPath as unknown as string;
    fs.mkdirSync(path.dirname(lockPath), { recursive: true });
    fs.writeFileSync(lockPath, JSON.stringify({ sessionId: 'sess-p', pid: 999999999, timestamp: Date.now() }));
    s.setFs({ writeFileSync: boom as typeof fs.writeFileSync });
    assert.equal(s.priv().acquireLock(), true);
    const s2 = new SeamScheduler(tmp(), 'sess-q');
    const lp2 = s2.priv().lockPath as unknown as string;
    fs.mkdirSync(path.dirname(lp2), { recursive: true });
    fs.writeFileSync(lp2, 'garbage');
    s2.setFs({ unlinkSync: boom as typeof fs.unlinkSync });
    // unlink fails, the exclusive create then fails too → not acquired
    assert.equal(s2.priv().acquireLock(), false);
  });

  it('the ticker interval runs tick()', () => {
    mock.timers.enable({ apis: ['setInterval'] });
    try {
      const s = new SeamScheduler(tmp(), 'sess-r');
      let ticks = 0;
      s.priv().tick = () => { ticks++; };
      s.startTicker(() => {});
      mock.timers.tick(5_000);
      assert.equal(ticks, 1);
      s.stopTicker();
    } finally {
      mock.timers.reset();
    }
  });

  it('getScheduler defaults cwd to process.cwd()', () => {
    resetScheduler();
    const s = getScheduler();
    assert.ok(s instanceof CronScheduler);
    assert.equal(getScheduler(), s);
  });
});
