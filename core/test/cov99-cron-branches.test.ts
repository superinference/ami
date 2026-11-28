import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { CronScheduler } from '../src/cron';

let cwd = '';
let savedData: string | undefined;
let schedulers: CronScheduler[] = [];
const make = () => { const s = new CronScheduler(cwd, 'session-a'); schedulers.push(s); return s; };
beforeEach(() => {
  cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-cron-br-'));
  savedData = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = path.join(cwd, 'data');
});
afterEach(() => {
  for (const s of schedulers) s.stopTicker();
  schedulers = [];
  if (savedData === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = savedData;
  fs.rmSync(cwd, { recursive: true, force: true });
});

type Internals = {
  persistPath: string; watcher: unknown; jobs: Map<string, { id: string }>;
  reloadDurable(): void; startWatching(): void; saveDurable(): void;
};

describe('persisted job validation', () => {
  const base = { id: 'j', cron: '0 9 * * *', prompt: 'p', recurring: true, durable: true, createdAt: 1 };
  const corrupt: Array<[string, unknown]> = [
    ['not an object', 5], ['a null entry', null],
    ['non-boolean recurring', { ...base, recurring: 'yes' }], ['non-boolean durable', { ...base, durable: 1 }],
    ['missing creation time', { ...base, createdAt: 'now' }],
    ['zero run budget', { ...base, maxRuns: 0 }], ['fractional run budget', { ...base, maxRuns: 1.5 }],
    ['negative run count', { ...base, runCount: -1 }], ['fractional run count', { ...base, runCount: 0.5 }],
    ['negative age', { ...base, maxAgeDays: -1 }], ['fractional age', { ...base, maxAgeDays: 0.5 }],
    ['non-boolean utc', { ...base, utc: 'z' }],
    ['a session-only job', { ...base, durable: false }],
  ];
  for (const [label, entry] of corrupt) {
    it(`rejects ${label}`, () => {
      const s = make() as unknown as Internals;
      fs.mkdirSync(path.dirname(s.persistPath), { recursive: true });
      fs.writeFileSync(s.persistPath, JSON.stringify([entry, { ...base, id: 'ok', maxRuns: 2, runCount: 0, maxAgeDays: 0, utc: true }]));
      s.reloadDurable();
      assert.deepEqual([...s.jobs.keys()], ['ok']);
    });
  }
});

describe('schedule updates', () => {
  it('updates only the supplied fields and recomputes an impossible schedule as unscheduled', () => {
    const s = make();
    const job = s.create({ cron: '0 9 * * *', prompt: 'p', recurring: true, durable: false });
    s.update(job.id, { recurring: false });
    assert.equal(s.get(job.id)?.recurring, false);
    assert.equal(s.get(job.id)?.prompt, 'p');
    s.computeNextRun = () => null;
    s.update(job.id, { cron: '0 10 * * *' });
    assert.equal(s.get(job.id)?.nextRun, undefined);
  });

  it('leaves a recurring job unscheduled when no further match exists', () => {
    const s = make();
    const job = s.create({ cron: '0 9 * * *', prompt: 'p', recurring: true, durable: false });
    s.safeComputeNextRun = () => null;
    s.markRun(job.id);
    assert.equal(s.get(job.id)?.nextRun, undefined);
  });

  it('derives the missed fire time of a one-shot that was stored without one', () => {
    const s = make();
    const job = s.create({ cron: '0 9 * * *', prompt: 'p', recurring: false, durable: false });
    job.nextRun = undefined;
    job.createdAt = Date.now() - 3 * 86_400_000;
    assert.ok(s.detectMissedTasks().some((j) => j.id === job.id));
  });

  it('keeps one directory watcher and survives an unwatchable location', () => {
    const s = make() as unknown as Internals;
    s.startWatching();
    const first = s.watcher;
    s.startWatching();
    assert.equal(s.watcher, first);
    const blocked = make() as unknown as Internals;
    fs.writeFileSync(path.join(cwd, 'file'), '');
    blocked.persistPath = path.join(cwd, 'file', 'nested', 'cron.json');
    blocked.watcher = null;
    blocked.startWatching();
    assert.equal(blocked.watcher, null);
  });
});

describe('schedule prose', () => {
  it('names weekdays, ranges and out-of-table values', () => {
    const s = make();
    assert.match(s.formatSchedule('0 9 * * 1-5'), /Weekdays/);
    assert.match(s.formatSchedule('0 9 * * 2-4'), /Tue to Thu/);
    assert.match(s.formatSchedule('0 9 * * 7'), /Sun/);
    assert.match(s.formatSchedule('0 9 * * x'), /on x/);
    assert.match(s.formatSchedule('0 9 * * a-b'), /to/);
  });
});
