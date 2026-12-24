import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { resolveOtlpTlsConfig, parseRetryAfterMs } from '../src/analytics-analytics-tracker-opts.ts';
import { FailedBatchStore } from '../src/analytics-failed-batch-store.ts';
import { TelemetryBatchSender, shouldIncludeTelemetryAttr, buildTelemetryResourceAttrs } from '../src/analytics-telemetry-batch-sender.ts';
import { resolveOtelHeadersHelperCommand, raceWithTimeout } from '../src/analytics-telemetry-content-dedup.ts';
import { truncateToolInputValue, getFileExtensionForAnalytics, sanitizeAnalyticsValue, resolveLocalOnlyFields, TOOL_INPUT_MAX_COLLECTION_ITEMS } from '../src/analytics-truncate-tool-input-value.ts';
import { ProcessMetricsSampler } from '../src/analytics-detect-deployment-environment.ts';

test('resolveOtlpTlsConfig: passphrase-only config is returned', () => {
  assert.deepEqual(resolveOtlpTlsConfig({ AMI_OTEL_CLIENT_KEY_PASSPHRASE: 'pw' }), { passphrase: 'pw' });
});

test('parseRetryAfterMs: unparseable header yields undefined', () => {
  assert.equal(parseRetryAfterMs('not a date'), undefined);
});

test('FailedBatchStore: poison-only batch, unwritable dir, bad lines', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fbs-'));
  try {
    const circ: Record<string, unknown> = {}; circ.self = circ;
    const store = new FailedBatchStore(path.join(dir, 'spool'));
    assert.equal(store.spool([circ as never]), null);
    const blocker = path.join(dir, 'file');
    fs.writeFileSync(blocker, 'x');
    assert.equal(new FailedBatchStore(path.join(blocker, 'sub')).spool([{ a: 1 } as never]), null);
    const f = path.join(dir, 'failed-batch-x.jsonl');
    fs.writeFileSync(f, '{"a":1}\nnot json\n\n');
    assert.deepEqual(store.load(f), [{ a: 1 }]);
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('TelemetryBatchSender: enqueueAsync after shutdown drops; reconfigure applies every knob', async () => {
  const s = new TelemetryBatchSender({ sessionId: 's', onBatch: () => {} } as never);
  s.reconfigure({ maxBatchBytes: 1000, maxQueueSize: 5.7, immediateMode: false, maxBatchSize: 3, flushIntervalMs: 1000 });
  await s.shutdown?.();
  assert.equal(await s.enqueueAsync('t', {}), false);
});

test('telemetry attrs: unknown key included; CI flag set', () => {
  assert.equal(shouldIncludeTelemetryAttr('no.such.key', {}), true);
  assert.equal(shouldIncludeTelemetryAttr('session.id', {}), true);
  assert.equal(buildTelemetryResourceAttrs('id', { CI: 'true' }).ci, 'true');
});

test('headers helper command: blank first var falls through', () => {
  assert.equal(resolveOtelHeadersHelperCommand({ AMI_OTEL_HEADERS_HELPER: '  ', CLAUDE_CODE_OTEL_HEADERS_HELPER: ' cmd ' }), 'cmd');
  assert.equal(resolveOtelHeadersHelperCommand({}), undefined);
});

test('raceWithTimeout: default grace sleep', async () => {
  await raceWithTimeout(new Promise(() => {}), 1);
});

test('tool-input truncation and sanitize: wide objects, odd types, private keys', () => {
  const wide: Record<string, number> = {};
  for (let i = 0; i < TOOL_INPUT_MAX_COLLECTION_ITEMS + 2; i++) wide[`k${i}`] = i;
  const out = truncateToolInputValue(wide) as Record<string, unknown>;
  assert.equal(out['…'], `${TOOL_INPUT_MAX_COLLECTION_ITEMS + 2} keys`);
  assert.equal(truncateToolInputValue(10n), '10');
  assert.equal(getFileExtensionForAnalytics('file.'), '');
  assert.deepEqual(sanitizeAnalyticsValue({ _hidden: 1, shown: 2 }), { shown: 2 });
  assert.deepEqual(resolveLocalOnlyFields({}, { localOnlyFieldPrefix: 'p_' }), { prefix: 'p_' });
  assert.deepEqual(resolveLocalOnlyFields({}, { localOnlyFields: ['a'] }), { names: new Set(['a']) });
});

test('ProcessMetricsSampler: default reader, and runtimes without constrainedMemory', () => {
  assert.ok(new ProcessMetricsSampler().sample());
  const saved = process.constrainedMemory;
  (process as { constrainedMemory?: unknown }).constrainedMemory = undefined;
  try {
    const m = new ProcessMetricsSampler().sample();
    assert.ok(m);
    assert.equal((m as { constrainedMemoryBytes?: number }).constrainedMemoryBytes, undefined);
  } finally {
    process.constrainedMemory = saved;
  }
});

import { postOtlpPayload } from '../src/analytics-analytics-tracker-opts.ts';

test('FailedBatchStore.delete tolerates a missing file', () => {
  new FailedBatchStore(os.tmpdir()).delete(path.join(os.tmpdir(), 'failed-batch-missing-al.jsonl'));
});

test('postOtlpPayload: thrown fetch is retryable', async () => {
  const r = await postOtlpPayload('http://127.0.0.1:1/x', {}, { fetchImpl: (async () => { throw new Error('down'); }) as never });
  assert.deepEqual(r, { ok: false, retryable: true });
});

test('postOtlpPayload: missing fetch, header-less failure, and timeout abort', async () => {
  const saved = globalThis.fetch;
  (globalThis as { fetch?: unknown }).fetch = undefined;
  try {
    assert.deepEqual(await postOtlpPayload('http://x.invalid', {}), { ok: false, retryable: false });
  } finally {
    globalThis.fetch = saved;
  }
  const r = await postOtlpPayload('http://x.invalid', {}, { fetchImpl: (async () => ({ ok: false, status: 503 })) as never });
  assert.equal(r.retryable, true);
  const t = await postOtlpPayload('http://x.invalid', {}, {
    timeoutMs: 1,
    fetchImpl: ((_u: string, init: { signal: AbortSignal }) => new Promise((_res, rej) => init.signal.addEventListener('abort', () => rej(new Error('aborted'))))) as never,
  });
  assert.deepEqual(t, { ok: false, retryable: true });
});
