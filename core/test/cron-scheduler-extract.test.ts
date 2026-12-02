/**
 * Behavioral coverage for cron-scheduler.ts (extracted from cron.ts).
 *
 * Run: cd core/core && node --import tsx --test test/cron-scheduler-extract.test.ts
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';

import { CronScheduler, resetScheduler } from '../src/cron';
import {
  DEFAULT_CRON_JITTER,
  buildMissedCronTaskNotification,
  computeCronNextRun,
  computeOneShotBackJitter,
  computeRecurringForwardJitter,
  cronRuntimeBehaviorNote,
  formatCronSchedule,
  resolveCronRuntimeJitter,
} from '../src/cron-scheduler';
import type { CronJob } from '../src/cron-match-field';

describe('cron-scheduler extraction', () => {
  afterEach(() => {
    resetScheduler();
    delete process.env.AMI_CRON_JITTER_FRAC;
    delete process.env.AMI_CRON_ONESHOT_JITTER_MS;
  });

  it('computeCronNextRun matches CronScheduler.computeNextRun', () => {
    const from = Date.parse('2026-06-01T08:00:00');
    assert.equal(computeCronNextRun('30 14 * * *', from, false), new CronScheduler('/tmp').computeNextRun('30 14 * * *', from, false));
    assert.equal(computeCronNextRun('0 0 30 2 *'), null);
    assert.throws(() => computeCronNextRun('* *'), /Invalid cron expression/);
  });

  it('formatCronSchedule matches CronScheduler.formatSchedule', () => {
    const s = new CronScheduler('/tmp');
    assert.equal(formatCronSchedule('0 9 * * *'), s.formatSchedule('0 9 * * *'));
    assert.equal(formatCronSchedule('0 9 * * 1-5'), s.formatSchedule('0 9 * * 1-5'));
    assert.equal(formatCronSchedule('bad'), 'bad');
  });

  it('jitter helpers are deterministic and env-aware', () => {
    assert.equal(computeRecurringForwardJitter(null, 'cron_1'), 0);
    const forward = computeRecurringForwardJitter(3_600_000, 'cron_abc', DEFAULT_CRON_JITTER);
    assert.ok(forward >= 0 && forward <= DEFAULT_CRON_JITTER.recurringCapMs);
    assert.equal(computeRecurringForwardJitter(3_600_000, 'cron_abc', DEFAULT_CRON_JITTER), forward);

    const back = computeOneShotBackJitter('cron_xyz', DEFAULT_CRON_JITTER);
    assert.ok(back >= 0 && back <= DEFAULT_CRON_JITTER.oneShotMaxMs);

    process.env.AMI_CRON_JITTER_FRAC = '0.2';
    const resolved = resolveCronRuntimeJitter(DEFAULT_CRON_JITTER);
    assert.equal(resolved.recurringFrac, 0.2);
    assert.match(cronRuntimeBehaviorNote(resolved), /20%/);
  });

  it('buildMissedCronTaskNotification matches scheduler wrapper', () => {
    const sched = new CronScheduler('/tmp');
    const job: CronJob = {
      id: 'cron_1',
      cron: '0 9 * * *',
      prompt: 'hello',
      recurring: false,
      durable: false,
      createdAt: Date.UTC(2026, 5, 1, 12, 0, 0),
    };
    const direct = buildMissedCronTaskNotification([job]);
    const viaClass = sched.buildMissedTaskNotification([job]);
    assert.equal(direct, viaClass);
    assert.match(direct, /AskUserQuestion/);
    assert.equal(buildMissedCronTaskNotification([]), '');
  });
});