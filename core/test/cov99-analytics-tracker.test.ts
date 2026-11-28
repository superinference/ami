import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  AnalyticsTracker, extractToolInputForTelemetry, getFileExtensionsFromBashCommand, toOtlpMetricsPayload,
  toOtlpTracePayload, shouldBypassProxy,
} from '../src/analytics';

describe('analytics helpers', () => {
  it('serialises an unserialisable tool input as null', () => {
    assert.equal(extractToolInputForTelemetry(undefined, { AMI_OTEL_LOG_TOOL_DETAILS: '1', OTEL_LOG_TOOL_DETAILS: '1' }), 'null');
  });

  it('collects extensions across leading separators', () => {
    assert.deepEqual(getFileExtensionsFromBashCommand('  cat   a.ts  '), ['ts']);
  });

  it('omits non-finite metrics', () => {
    const payload = JSON.stringify(toOtlpMetricsPayload({ gauges: { g: NaN, ok: 1 }, counters: { c: Infinity, yes: 2 } } as never));
    assert.ok(payload.includes('"ok"') && payload.includes('"yes"'));
    assert.ok(!payload.includes('"g"') && !payload.includes('"c"'));
  });

  it('links a span to its parent agent', () => {
    const node = { id: 'n', type: 'tool', agentId: 'a', parentAgentId: 'root', startMs: 1, name: 'x', attrs: {}, children: [] };
    assert.match(JSON.stringify(toOtlpTracePayload([node] as never, 's')), /parent\.agent\.id/);
  });

  it('ignores empty proxy exclusion entries', () => {
    assert.equal(shouldBypassProxy('http://a.example.test', ' , *. , :80 '), false);
    assert.equal(shouldBypassProxy('http://a.example.test', ',example.test'), true);
  });
});

describe('tracker lifecycle', () => {
  // A private env means no ambient telemetry opt-out or endpoint can change the result.
  const make = (extra: Record<string, unknown> = {}, env: NodeJS.ProcessEnv = {}) => {
    const posts: string[] = [];
    const tracker = new AnalyticsTracker(undefined, {
      env, otlpEndpoint: 'http://collector.example.test', otlpFetch: (async (url: string) => { posts.push(url); return new Response('', { status: 200 }); }) as never,
      sleepImpl: async () => {}, ...extra,
    } as never);
    return { tracker, posts };
  };

  it('reports no pending telemetry without a sender and resets cleanly', () => {
    const tracker = new AnalyticsTracker(undefined, { env: {} } as never);
    tracker.reset();
    assert.equal(tracker.getPendingTelemetryCount(), 0);
  });

  it('shuts down once and recovers nothing afterwards', async () => {
    const { tracker } = make();
    await tracker.shutdown();
    await tracker.shutdown();
    assert.equal(await tracker.recoverPersistedBatches(), 0);
  });

  it('drops queued events once the user has opted out', async () => {
    const env: NodeJS.ProcessEnv = {};
    const { tracker, posts } = make({}, env);
    tracker.log('session_start', {});
    env.DISABLE_TELEMETRY = '1';
    await tracker.flushOtlp();
    assert.deepEqual(posts, []);
  });

  it('accepts a cleared batch byte limit on reconfiguration', () => {
    const { tracker } = make();
    assert.doesNotThrow(() => tracker.reconfigureTelemetry({ maxBatchBytes: null as never, immediateMode: true, maxBatchSize: 5, flushIntervalMs: 10 }));
  });

  it('keeps a mid-session batch queued while the exporter is killed', async () => {
    let killed = false;
    const { tracker, posts } = make({ isKilled: () => killed, telemetryImmediateMode: true });
    killed = true;
    tracker.log('session_start', {});
    await tracker.whenSent();
    assert.deepEqual(posts, []);
  });
});
