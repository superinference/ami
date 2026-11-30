/** Reset-time wording and proactive warnings against a fixed clock. */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { formatResetTime } from '../src/rate-limit-parser';
import { RateLimitTracker } from '../src/rate-limiter';

const NOW = new Date(2026, 5, 10, 12, 0, 0).getTime();
const secs = (ms: number) => Math.floor(ms / 1000);
const at = () => mock.timers.enable({ apis: ['Date'], now: NOW });
afterEach(() => mock.timers.reset());

describe('formatResetTime', () => {
  it('shows minutes only when they matter, and the year only when it differs', () => {
    at();
    assert.equal(formatResetTime(secs(new Date(2026, 5, 10, 15, 0).getTime())), '3pm');
    assert.equal(formatResetTime(secs(new Date(2026, 5, 10, 15, 30).getTime())), '3:30pm');
    assert.equal(formatResetTime(secs(new Date(2026, 5, 20, 15, 0).getTime())), 'Jun 20, 3pm');
    assert.equal(formatResetTime(secs(new Date(2026, 5, 20, 15, 30).getTime())), 'Jun 20, 3:30pm');
    assert.equal(formatResetTime(secs(new Date(2026, 5, 20, 15, 30).getTime()), false, false), 'Jun 20');
    assert.equal(formatResetTime(secs(new Date(2027, 5, 20, 15, 0).getTime())), 'Jun 20, 2027, 3pm');
  });
});

describe('proactive early warnings', () => {
  const window = (headers: Record<string, string>) => {
    const tracker = new RateLimitTracker({
      earlyWarningConfigs: [{ claimAbbrev: '5h', rateLimitType: 'five_hour', windowSeconds: 18_000, thresholds: [{ utilization: 0.5, timePct: 1 }] }],
    });
    tracker.update(headers);
    return tracker.getStatus();
  };

  it('names the usage and the reset time when both are known', () => {
    at();
    const s = window({
      'anthropic-ratelimit-unified-5h-utilization': '0.99',
      'anthropic-ratelimit-unified-5h-reset': String(secs(new Date(2026, 5, 10, 15, 0).getTime())),
    });
    assert.equal(s.severity, 'error');
    assert.match(s.warnMessage ?? '', /you've used 99% of your .* — resets 3pm\.$/);
  });

  it('still warns when the server only says a threshold was passed', () => {
    at();
    const s = window({ 'anthropic-ratelimit-unified-5h-surpassed-threshold': '0.75' });
    assert.equal(s.proactive, true);
    assert.equal(s.severity, 'warning');
    assert.match(s.warnMessage ?? '', /you've nearly reached your [^—]+\.$/);
  });

  it('omits a reset time that has already passed', () => {
    at();
    const s = window({
      'anthropic-ratelimit-unified-5h-surpassed-threshold': '0.75',
      'anthropic-ratelimit-unified-5h-reset': String(secs(NOW - 60_000)),
    });
    assert.doesNotMatch(s.warnMessage ?? '', /resets/);
  });
});
