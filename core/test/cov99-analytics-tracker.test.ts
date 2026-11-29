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
    tracker.reconfigureTelemetry({ maxBatchBytes: null as never, immediateMode: true, maxBatchSize: 5, flushIntervalMs: 10 });
    const state = tracker as unknown as { _telemetryMaxBatchBytes?: number; _telemetryMaxBatchSize?: number; _immediate: boolean };
    assert.deepEqual([state._telemetryMaxBatchBytes, state._telemetryMaxBatchSize, state._immediate], [undefined, 5, true]);
    assert.equal(tracker.getExportIntervalMs(), 10);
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

describe('signal export guards and retries', () => {
  const span = { id: 'n', type: 'tool', agentId: 'a', startMs: 1, name: 'x', attrs: {}, children: [] } as never;
  const make = (env: NodeJS.ProcessEnv, statuses: number[], extra: Record<string, unknown> = {}) => {
    const sent: number[] = [];
    const waits: number[] = [];
    const tracker = new AnalyticsTracker(undefined, {
      env, otlpEndpoint: 'http://collector.example.test', sleepImpl: async (ms: number) => { waits.push(ms); },
      otlpFetch: (async () => { const status = statuses.shift() ?? 200; sent.push(status); return new Response('', { status }); }) as never,
      ...extra,
    } as never);
    return { tracker, sent, waits };
  };

  it('retries a retryable failure and gives up on a permanent one', async () => {
    const flaky = make({}, [503, 200], { otlpBaseBackoffMs: 10 });
    assert.equal(await flaky.tracker.exportTrace([span]), true);
    assert.deepEqual(flaky.sent, [503, 200]);
    const refused = make({}, [400]);
    assert.equal(await refused.tracker.exportTrace([span]), false);
    assert.deepEqual(refused.sent, [400]);
    const instant = make({}, [503, 503], { otlpBaseBackoffMs: 0, otlpMaxAttempts: 2 });
    assert.equal(await instant.tracker.exportTrace([span]), false);
    assert.deepEqual(instant.waits, []);
  });

  it('sends nothing when export is not permitted', async () => {
    for (const [env, extra] of [[{ DISABLE_TELEMETRY: '1' }, {}], [{ NODE_ENV: 'test' }, {}], [{}, { isKilled: () => true }]] as const) {
      const guarded = make({ ...env }, [], { ...extra });
      assert.equal(await guarded.tracker.exportTrace([span]), false);
      assert.deepEqual(guarded.sent, []);
    }
    assert.equal(await make({}, []).tracker.exportTrace([]), false);
  });

  it('warns about an unsupported protocol once', () => {
    const messages: string[] = [];
    const { tracker } = make({ OTEL_EXPORTER_OTLP_PROTOCOL: 'grpc' }, [], { onDiagnostic: (m: string) => messages.push(m) });
    (tracker as unknown as { _warnProtocol(m: string): void })._warnProtocol('again');
    assert.equal(messages.filter((m) => /protocol|again/i.test(m)).length, 1);
  });

  it('re-checks the kill switch when a scheduled batch is about to be sent', async () => {
    let killed = false;
    const queued = make({}, [], { isKilled: () => killed, telemetryImmediateMode: true });
    queued.tracker.log('session_start', {});
    killed = true;
    await queued.tracker.whenSent();
    assert.deepEqual(queued.sent, []);
  });

  it('forgets de-duplicated content on reset', () => {
    const { tracker } = make({}, [], { dedupeContent: true });
    (tracker as unknown as { _incrementalContext: { reset(): void } })._incrementalContext = { reset() {} };
    assert.doesNotThrow(() => tracker.reset());
    assert.equal(tracker.getEvents().length, 0);
  });
});
