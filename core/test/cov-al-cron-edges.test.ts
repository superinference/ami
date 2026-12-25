// Cron tools: one-shot duplicate refusal, non-Error throws from the scheduler,
// and the permanent flag in the job summary. Temp dirs only; no job ever fires.
import { describe, it, beforeEach, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { cronCreateTool } from '../src/tools/cron-create';
import { cronRunTool } from '../src/tools/cron-run';
import { cronDeleteTool } from '../src/tools/cron-delete';
import { formatJobFlags } from '../src/tools/cron-list';
import { resetScheduler, getScheduler, type CronJob } from '../src/cron';
import { formatRelativeTime } from '../src/utils/format';
import type { ToolContext } from '../src/types';

let tmpDir = '';
const dirs: string[] = [];
beforeEach(() => {
  resetScheduler();
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-cron-'));
  dirs.push(tmpDir);
});
after(() => {
  mock.restoreAll();
  resetScheduler();
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});
const ctx = () => ({ cwd: tmpDir } as ToolContext);

describe('cron_create edges', () => {
  it('refuses an identical one-shot job', async () => {
    const input = { cron: '17 3 25 12 *', prompt: 'say hi', recurring: false };
    const first = await cronCreateTool.execute(input, ctx());
    assert.equal(first.isError, undefined);
    const again = await cronCreateTool.execute(input, ctx());
    assert.equal(again.isError, true);
    assert.match(again.output, /identical one-shot job/);
  });
  it('reports a non-Error thrown by the scheduler', async () => {
    const sched = getScheduler(tmpDir);
    const m = mock.method(sched, 'create', () => { throw 'cap reached'; });
    const r = await cronCreateTool.execute({ cron: '17 3 * * *', prompt: 'p' }, ctx());
    m.mock.restore();
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Error: cap reached');
  });
});

describe('cron_create Error throw', () => {
  it('reports an Error thrown by the scheduler', async () => {
    const sched = getScheduler(tmpDir);
    const m = mock.method(sched, 'create', () => { throw new Error('too many jobs'); });
    const r = await cronCreateTool.execute({ cron: '17 3 * * *', prompt: 'p' }, ctx());
    m.mock.restore();
    assert.equal(r.output, 'Error: too many jobs');
  });
});

describe('cron_run / cron_delete non-Error throws', () => {
  it('cron_run surfaces a thrown string', async () => {
    const sched = getScheduler(tmpDir);
    const job = sched.create({ cron: '17 3 * * *', prompt: 'p' });
    const m = mock.method(sched, 'runNow', () => { throw 'not yours'; });
    const r = await cronRunTool.execute({ id: job.id }, ctx());
    m.mock.restore();
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Error: not yours');
  });
  it('cron_delete surfaces a thrown string', async () => {
    const sched = getScheduler(tmpDir);
    const job = sched.create({ cron: '17 3 * * *', prompt: 'p' });
    const m = mock.method(sched, 'delete', () => { throw 'not yours'; });
    const r = await cronDeleteTool.execute({ id: job.id }, ctx());
    m.mock.restore();
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Error: not yours');
  });
});

it('formatJobFlags lists permanent', () => {
  const job = { id: 'j', cron: '* * * * *', prompt: 'p', recurring: true, durable: false, permanent: true, nextRun: Date.now() + 1000 } as unknown as CronJob;
  assert.match(formatJobFlags(job), /permanent/);
});

it('formatRelativeTime narrow sub-second gaps', () => {
  const now = new Date(1_000_000);
  assert.equal(formatRelativeTime(new Date(1_000_400), { now }), '0s ago');
  assert.equal(formatRelativeTime(new Date(999_600), { now }), '0s ago');
});
