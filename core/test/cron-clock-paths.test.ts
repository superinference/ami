/**
 * Cron paths that depend on the current time, run against a fixed clock so that
 * each one executes on every run and every day.
 */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { CronScheduler } from '../src/cron';

const dirs: string[] = [];
const NOW = new Date(2026, 0, 15, 10, 17, 20).getTime(); // a Thursday, mid-month
function scheduler() {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'cron-clock-'));
  dirs.push(cwd);
  return new CronScheduler(cwd, 'clock-test');
}
afterEach(() => {
  mock.timers.reset();
  for (const d of dirs.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});
const at = (ms: number) => mock.timers.enable({ apis: ['Date'], now: ms });

describe('next fire time from a fixed clock', () => {
  for (const utc of [false, true]) {
    const parts = (ms: number) => {
      const d = new Date(ms);
      return utc
        ? [d.getUTCMonth() + 1, d.getUTCDate(), d.getUTCHours(), d.getUTCMinutes()]
        : [d.getMonth() + 1, d.getDate(), d.getHours(), d.getMinutes()];
    };
    it(`skips months, days, hours and minutes in ${utc ? 'UTC' : 'local time'}`, () => {
      at(NOW);
      const s = scheduler();
      assert.deepEqual(parts(s.computeNextRun('45 23 3 4 *', undefined, utc)!), [4, 3, 23, 45]);
      assert.deepEqual(parts(s.computeNextRun('45 23 3 4 *', NOW, utc)!), [4, 3, 23, 45]);
    });
  }
});

describe('due jobs against a fixed clock', () => {
  it('fires a one-shot on a pinned minute exactly, and any other one up to its jitter early', () => {
    at(NOW);
    const s = scheduler();
    const pinned = s.create({ cron: '30 11 15 1 *', prompt: 'pinned', recurring: false });
    const loose = s.create({ cron: '47 11 15 1 *', prompt: 'loose', recurring: false });
    mock.timers.setTime(pinned.nextRun! - 1);
    assert.deepEqual(s.getDueJobs(), []);
    mock.timers.setTime(pinned.nextRun!);
    assert.deepEqual(s.getDueJobs().map((j) => j.prompt), ['pinned']);
    mock.timers.setTime(loose.nextRun!);
    assert.deepEqual(s.getDueJobs().map((j) => j.prompt).sort(), ['loose', 'pinned']);
  });

  it('fires a recurring job whose schedule has no later match without jitter', () => {
    at(NOW);
    const s = scheduler();
    const job = s.create({ cron: '0 * * * *', prompt: 'last time' });
    job.cron = '0 0 30 2 *';
    mock.timers.setTime(job.nextRun!);
    assert.deepEqual(s.getDueJobs().map((j) => j.prompt), ['last time']);
    s.markRun(job.id);
    assert.equal(s.get(job.id)!.nextRun, undefined);
  });

  it('counts runs of a budgeted job restored without a counter', () => {
    at(NOW);
    const s = scheduler();
    const job = s.create({ cron: '0 * * * *', prompt: 'twice', maxRuns: 2 });
    delete job.runCount;
    s.markRun(job.id);
    assert.equal(s.get(job.id)!.runCount, 1);
    s.markRun(job.id);
    assert.equal(s.get(job.id), undefined);
  });

  it('cancels pending runs only when a drain reports a positive count', () => {
    const s = scheduler();
    assert.equal(s.cancelPending('x'), 0);
    for (const [reported, expected] of [[2, 2], [-1, 0], [Number.NaN, 0]]) {
      s.setCancelDrain(() => reported);
      assert.equal(s.cancelPending('x'), expected);
    }
    s.setKillSwitch(() => true);
    assert.equal(s.isKilled(), true);
    s.setKillSwitch(null);
    assert.equal(s.isKilled(), false);
  });
});

describe('describing schedules', () => {
  it('describes an hour that is a range or step, and weekday-only schedules', () => {
    const s = scheduler();
    assert.match(s.formatSchedule('15 8-18 * * *'), /at hour 8-18/);
    assert.match(s.formatSchedule('15 8-18 * * 1-5'), /on Weekdays \(Mon to Fri\)/);
  });

});
