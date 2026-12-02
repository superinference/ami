// Split from cron.ts — schedule computation, jitter, and missed-task copy.

import {
  fieldCoversFullRange,
  formatClockTime,
  fenceFor,
  localWeekdayForUtc,
  matchField,
} from './cron-match-field';
import type { CronJitterConfig, CronJob } from './cron-match-field';

/** Minute-resolution scan horizon for next-fire computation. Covers a full leap
 *  cycle (~4 years) so valid-but-rare schedules like "0 0 29 2 *" (Feb 29) resolve
 *  instead of being wrongly reported as unsatisfiable when the next leap day is more
 *  than a year out. Truly impossible dates (e.g. Feb 30) still fall through to null.
 *  (Century non-leap boundaries like 2100, which make the gap 8 years, are out of
 *  scope — they'd read as unsatisfiable, the same conservative behavior as before.) */
const SCAN_HORIZON_MIN = 4 * 366 * 24 * 60;

export const DEFAULT_CRON_JITTER: CronJitterConfig = {
  recurringFrac: 0.1,
  recurringCapMs: 15 * 60 * 1000,
  oneShotMaxMs: 30 * 1000,
  oneShotFloorMs: 0,
  oneShotMinuteMod: 30,
};

/**
 * One-line human description of the scheduler's runtime firing behavior (idle-gated
 * + deterministic jitter), derived from the jitter config so it can NEVER drift from
 * the jitter actually applied in tick()/computeRecurringForwardJitter().
 */
export function cronRuntimeBehaviorNote(cfg: CronJitterConfig = DEFAULT_CRON_JITTER): string {
  const pct = Math.round(cfg.recurringFrac * 100);
  const capMin = Math.round(cfg.recurringCapMs / 60000);
  const oneShotSec = Math.round(cfg.oneShotMaxMs / 1000);
  return (
    'Runtime behavior: jobs fire ONLY while the session is idle (never mid-query). ' +
    'The scheduler adds a small deterministic jitter on top of your schedule: ' +
    `recurring jobs fire up to ${pct}% of their period late (max ${capMin} min); ` +
    `one-shot jobs landing on a :00 or :30 minute fire up to ${oneShotSec}s early. ` +
    'Picking an off-minute is still the bigger lever.'
  );
}

/** Deterministic per-job forward jitter for a recurring fire, proportional to the
 *  ACTUAL gap between its next two fires — capped by cfg.recurringCapMs. */
export function computeRecurringForwardJitter(
  gapMs: number | null,
  jobId: string,
  cfg: CronJitterConfig = DEFAULT_CRON_JITTER,
): number {
  if (gapMs === null || gapMs <= 0) return 0;
  const hash = jobId.split('').reduce((a, c) => ((a << 5) - a + c.charCodeAt(0)) | 0, 0);
  const normalizedHash = Math.abs(hash) / 2147483647;
  const maxJitterMs = Math.min(gapMs * cfg.recurringFrac, cfg.recurringCapMs);
  return Math.floor(normalizedHash * maxJitterMs);
}

/** Deterministic backward (early) jitter for a non-pinned one-shot job. */
export function computeOneShotBackJitter(jobId: string, cfg: CronJitterConfig): number {
  const hash = jobId.split('').reduce((a, c) => ((a << 5) - a + c.charCodeAt(0)) | 0, 0);
  const norm = Math.abs(hash) / 2147483647;
  const { oneShotFloorMs: floor, oneShotMaxMs: max } = cfg;
  return floor + Math.floor(norm * (max - floor));
}

/** Resolve the effective jitter config for a tick from env overrides over a baseline. */
export function resolveCronRuntimeJitter(
  base: CronJitterConfig,
  env: NodeJS.ProcessEnv = process.env,
): CronJitterConfig {
  const num = (raw: string | undefined, fallback: number): number => {
    if (raw === undefined) return fallback;
    const n = Number(raw);
    return Number.isFinite(n) && n >= 0 ? n : fallback;
  };
  const oneShotMaxMs = num(env.AMI_CRON_ONESHOT_JITTER_MS, base.oneShotMaxMs);
  const oneShotFloorMs = Math.min(num(env.AMI_CRON_ONESHOT_FLOOR_MS, base.oneShotFloorMs), oneShotMaxMs);
  return {
    recurringFrac: num(env.AMI_CRON_JITTER_FRAC, base.recurringFrac),
    recurringCapMs: num(env.AMI_CRON_JITTER_CAP_MS, base.recurringCapMs),
    oneShotMaxMs,
    oneShotFloorMs,
    oneShotMinuteMod: num(env.AMI_CRON_ONESHOT_MINUTE_MOD, base.oneShotMinuteMod) || base.oneShotMinuteMod,
  };
}

export function computeCronNextRun(cron: string, fromTime?: number, utc = false): number | null {
  const parts = cron.trim().split(/\s+/);
  if (parts.length !== 5) {
    throw new Error(`Invalid cron expression: ${cron}`);
  }
  const [minSpec, hourSpec, domSpec, monSpec, dowSpec] = parts;
  const now = fromTime ? new Date(fromTime) : new Date();
  const check = new Date(now);
  check.setSeconds(0, 0);
  check.setMinutes(check.getMinutes() + 1);

  const getMonth = utc ? (d: Date) => d.getUTCMonth() : (d: Date) => d.getMonth();
  const toNextMonth = utc
    ? (d: Date) => { d.setUTCMonth(d.getUTCMonth() + 1, 1); d.setUTCHours(0, 0, 0, 0); }
    : (d: Date) => { d.setMonth(d.getMonth() + 1, 1); d.setHours(0, 0, 0, 0); };
  const getDate = utc ? (d: Date) => d.getUTCDate() : (d: Date) => d.getDate();
  const getDay = utc ? (d: Date) => d.getUTCDay() : (d: Date) => d.getDay();
  const toNextDay = utc
    ? (d: Date) => { d.setUTCDate(d.getUTCDate() + 1); d.setUTCHours(0, 0, 0, 0); }
    : (d: Date) => { d.setDate(d.getDate() + 1); d.setHours(0, 0, 0, 0); };
  const getHours = utc ? (d: Date) => d.getUTCHours() : (d: Date) => d.getHours();
  const toNextHour = utc
    ? (d: Date) => d.setUTCHours(d.getUTCHours() + 1, 0, 0, 0)
    : (d: Date) => d.setHours(d.getHours() + 1, 0, 0, 0);
  const getMinutes = utc ? (d: Date) => d.getUTCMinutes() : (d: Date) => d.getMinutes();
  const toNextMinute = utc
    ? (d: Date) => d.setUTCMinutes(d.getUTCMinutes() + 1, 0, 0)
    : (d: Date) => d.setMinutes(d.getMinutes() + 1, 0, 0);

  const domRestricted = !fieldCoversFullRange(domSpec, 1, 31);
  const dowRestricted = !fieldCoversFullRange(dowSpec, 0, 6);

  const horizonMs = check.getTime() + (SCAN_HORIZON_MIN - 1) * 60_000;
  while (check.getTime() <= horizonMs) {
    if (!matchField(getMonth(check) + 1, monSpec, 1, 12)) {
      toNextMonth(check);
      continue;
    }
    const domMatch = matchField(getDate(check), domSpec, 1, 31);
    const dowMatch = matchField(getDay(check), dowSpec, 0, 6);
    const dayMatch = (domRestricted && dowRestricted) ? (domMatch || dowMatch) : (domMatch && dowMatch);
    if (!dayMatch) {
      toNextDay(check);
      continue;
    }
    if (!matchField(getHours(check), hourSpec, 0, 23)) {
      toNextHour(check);
      continue;
    }
    if (!matchField(getMinutes(check), minSpec, 0, 59)) {
      toNextMinute(check);
      continue;
    }
    return check.getTime();
  }
  return null;
}

export function formatCronSchedule(cron: string, opts?: { utc?: boolean }): string {
  const utc = opts?.utc ?? false;
  const parts = cron.trim().split(/\s+/);
  if (parts.length !== 5) return cron;
  const [min, hour, dom, mon, dow] = parts;
  const pieces: string[] = [];

  const minPlain = min !== '*' && !min.includes('/') && !min.includes(',') && !min.includes('-');
  const hourStepMatch = /^\*\/(\d+)$/.exec(hour);
  const hourPlain = hour !== '*' && !hour.includes('/') && !hour.includes(',') && !hour.includes('-');

  if (minPlain && hourPlain) {
    const timeStr = formatClockTime(parseInt(hour, 10), parseInt(min, 10), utc);
    if (dom === '*' && mon === '*') {
      if (dow === '*') return `every day at ${timeStr}`;
      if (dow === '1-5') return `Weekdays at ${timeStr} (Mon to Fri)`;
      const singleDow = /^[0-6]$/.exec(dow);
      if (singleDow) {
        const names = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
        const dowIndex = parseInt(singleDow[0], 10);
        const dayName = utc ? localWeekdayForUtc(dowIndex, parseInt(hour, 10), parseInt(min, 10), names) : names[dowIndex];
        return `every ${dayName} at ${timeStr}`;
      }
    }
    pieces.push(`at ${timeStr}`);
  } else if (hourStepMatch && minPlain) {
    const n = parseInt(hourStepMatch[1], 10);
    const m = parseInt(min, 10);
    const suffix = m === 0 ? '' : ` at :${String(m).padStart(2, '0')}`;
    pieces.push((n === 1 ? 'every hour' : `every ${n} hours`) + suffix);
  } else {
    if (min.startsWith('*/')) {
      const n = min.slice(2);
      pieces.push(n === '1' ? 'every minute' : `every ${n} minutes`);
    } else if (min !== '*') pieces.push(`at minute ${min}`);
    if (hour.startsWith('*/')) {
      const n = hour.slice(2);
      pieces.push(n === '1' ? 'every hour' : `every ${n} hours`);
    } else if (hour !== '*') pieces.push(`at hour ${hour}`);
  }
  if (dom !== '*') pieces.push(`on day ${dom}`);
  if (mon !== '*') pieces.push(`in month ${mon}`);
  if (dow !== '*') {
    const days = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
    if (dow === '1-5') {
      pieces.push('on Weekdays (Mon to Fri)');
      return pieces.join(', ') || 'every minute';
    }
    const dayNames = dow.split(',').map(d => {
      if (d.includes('-')) {
        const [lo, hi] = d.split('-').map(Number);
        return `${days[lo % 7] || lo} to ${days[hi % 7] || hi}`;
      }
      return days[parseInt(d) % 7] || d;
    }).join(', ');
    pieces.push(`on ${dayNames}`);
  }
  return pieces.join(', ') || 'every minute';
}

/** User-facing notification for missed scheduled tasks (ask-before-run wording). */
export function buildMissedCronTaskNotification(jobs: CronJob[]): string {
  if (jobs.length === 0) return '';
  const plural = jobs.length > 1;
  const header = plural
    ? `${jobs.length} scheduled tasks were missed while AMI was not running and have been removed from the schedule.`
    : `A scheduled task was missed while AMI was not running and has been removed from the schedule.`;
  const guidance = `Do NOT execute ${plural ? 'these prompts' : 'this prompt'} yet. First use the AskUserQuestion tool to ask whether to run ${plural ? 'each one' : 'it'} now. Only execute if the user confirms.`;
  const blocks = jobs.map(job => {
    const fence = fenceFor(job.prompt);
    const schedule = formatCronSchedule(job.cron, { utc: job.utc });
    const created = new Date(job.createdAt).toLocaleString();
    return `[${schedule}, created ${created}]\n${fence}\n${job.prompt}\n${fence}`;
  });
  return `${header}\n\n${guidance}\n\n${blocks.join('\n\n')}`;
}