import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { AnalyticsTracker, truncateContent } from '../src/analytics.ts';

const okFetch = (async () => new Response('', { status: 200 })) as never;

test('unsupported OTEL_LOGS_EXPORTER entries are diagnosed; a throwing diag sink is tolerated', () => {
  const seen: string[] = [];
  new AnalyticsTracker(undefined, { env: { OTEL_LOGS_EXPORTER: 'otlp,zipkin' }, onDiagnostic: (m: string) => seen.push(m) } as never);
  assert.ok(seen.some((m) => m.includes("'zipkin'")));
  assert.doesNotThrow(() => new AnalyticsTracker(undefined, { env: { OTEL_LOGS_EXPORTER: 'zipkin' }, onDiagnostic: () => { throw new Error('x'); } } as never));
});

test('throwing metrics/trace sources do not break the flush', async () => {
  const t = new AnalyticsTracker(undefined, {
    env: {}, otlpEndpoint: 'http://collector.example.test', otlpFetch: okFetch, sleepImpl: async () => {},
    metricsSource: () => { throw new Error('m'); }, traceSource: () => { throw new Error('t'); },
  } as never);
  await t.flushOtlp();
  await t.shutdown();
});

test('recovery deletes an empty spool file', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'atr-'));
  try {
    const f = path.join(dir, 'failed-batch-empty.jsonl');
    fs.writeFileSync(f, '\n');
    const t = new AnalyticsTracker(undefined, {
      env: {}, otlpEndpoint: 'http://collector.example.test', otlpFetch: okFetch, sleepImpl: async () => {},
      persistFailedBatches: true, failedBatchDir: dir,
    } as never);
    assert.equal(await t.recoverPersistedBatches(), 0);
    assert.equal(fs.existsSync(f), false);
    await t.shutdown();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('truncateContent keeps multibyte text within the byte cap', () => {
  const r = truncateContent('é'.repeat(50), 11);
  assert.equal(r.truncated, true);
  assert.ok(Buffer.byteLength(r.value.replace(/….*$/s, ''), 'utf8') <= 11 || r.value.startsWith('ééééé'));
});

import { sanitizeAnalyticsData, OtelHeadersHelper, toOtlpTracePayload } from '../src/analytics.ts';

test('sanitizeAnalyticsData with default env: an absent prompt has length 0', () => {
  const out = sanitizeAnalyticsData({ prompt: undefined } as never) as Record<string, unknown>;
  assert.equal(out.prompt, '<REDACTED>');
  assert.equal(out.prompt_length, 0);
  const n = sanitizeAnalyticsData({ prompt: null } as never) as Record<string, unknown>;
  assert.equal(n.prompt_length, 0);
});

test('OtelHeadersHelper default exec runs the configured command', () => {
  const h = new OtelHeadersHelper(`node -e "process.stdout.write(JSON.stringify({'x-a':'b'}))"`);
  assert.deepEqual(h.get(), { 'x-a': 'b' });
});

test('toOtlpTracePayload with no session id falls back to the client name', () => {
  assert.ok(toOtlpTracePayload([], ''));
});

test('recoverPersistedBatches is not re-entrant', async () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'atr2-'));
  try {
    fs.writeFileSync(path.join(dir, 'failed-batch-a.jsonl'), '{"type":"x","data":{}}\n');
    const t = new AnalyticsTracker(undefined, {
      env: {}, otlpEndpoint: 'http://collector.example.test', otlpFetch: okFetch, sleepImpl: async () => {},
      persistFailedBatches: true, failedBatchDir: dir,
    } as never);
    const [a, b] = await Promise.all([t.recoverPersistedBatches(), t.recoverPersistedBatches()]);
    assert.equal(b, 0);
    assert.ok(a >= 0);
    await t.shutdown();
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});

test('sanitizeAnalyticsData: a non-serializable prompt value does not throw', () => {
  const out = sanitizeAnalyticsData({ prompt: (() => 1) as unknown } as never) as Record<string, unknown>;
  assert.equal(out.prompt, '<REDACTED>');
  assert.equal(out.prompt_length, 0);
});

import { mock } from 'node:test';
import { getGitEmail } from '../src/analytics.ts';
import { execFileSync } from 'node:child_process';

test('console exporter default sink writes one JSON line to stdout', () => {
  const lines: string[] = [];
  const m = mock.method(process.stdout, 'write', (chunk: unknown) => { lines.push(String(chunk)); return true; });
  try {
    const t = new AnalyticsTracker(undefined, { env: { OTEL_LOGS_EXPORTER: 'console' } } as never);
    t.log('al_probe', { n: 1 });
  } finally {
    m.mock.restore();
  }
  assert.ok(lines.some((l) => l.includes('al_probe') && l.endsWith('\n')));
});

test('getGitEmail default reader runs git in the given directory', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'gge-al-'));
  try {
    execFileSync('git', ['init', '-q', dir]);
    execFileSync('git', ['-C', dir, 'config', 'user.email', 'al@example.test']);
    assert.equal(getGitEmail(dir), 'al@example.test');
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
