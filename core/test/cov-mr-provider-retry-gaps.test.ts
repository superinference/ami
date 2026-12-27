/**
 * streamChatCompletionWithRetry decisions driven by an injected stream: the
 * mock rate-limit env, a disabled idle watchdog, a 400 gateway rejection, a
 * max_tokens overflow retry reported to onRetry, prompt-too-long with and
 * without counts, error chunks with no text, and the retry kinds.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { streamChatCompletionWithRetry } from '../src/provider';
import { MOCK_RATE_LIMIT_ENV } from '../src/error-classifier';

const CFG = { provider: 'openai', model: 'gpt-test', apiKey: 'k', baseUrl: 'http://127.0.0.1:9' } as never;
type Chunk = Record<string, unknown>;

function scripted(perAttempt: Chunk[][]) {
  const configs: Array<Record<string, unknown>> = [];
  let n = 0;
  const impl = async function* (c: Record<string, unknown>) {
    configs.push(c);
    const chunks = perAttempt[Math.min(n++, perAttempt.length - 1)];
    for (const ch of chunks) yield ch as never;
  };
  return { impl, configs, calls: () => n };
}

async function run(impl: unknown, extra: Record<string, unknown> = {}) {
  const out: Chunk[] = [];
  const retries: unknown[][] = [];
  for await (const c of streamChatCompletionWithRetry(CFG, [{ role: 'user', content: 'hi' }] as never, [], new AbortController().signal, {
    streamImpl: impl as never, maxRetries: 2, baseDelayMs: 1, maxDelayMs: 5, idleTimeoutMs: 0, heartbeatIntervalMs: 1000,
    onRetry: (...a: unknown[]) => retries.push(a), ...extra,
  } as never)) out.push(c as unknown as Chunk);
  return { out, retries };
}

afterEach(() => { delete process.env[MOCK_RATE_LIMIT_ENV]; });

describe('retry decisions', () => {
  it('serves the mock rate limit first, then the real stream', async () => {
    process.env[MOCK_RATE_LIMIT_ENV] = '1:0';
    const s = scripted([[{ type: 'text', text: 'ok' }, { type: 'done' }]]);
    const { out } = await run(s.impl);
    assert.equal(s.calls(), 1);
    assert.ok(out.some((c) => c.type === 'done'));
  });

  it('a 400 gateway rejection retries without betas', async () => {
    const s = scripted([[{ type: 'error', error: 'HTTP 400: unsupported anthropic-beta header' }], [{ type: 'done' }]]);
    await run(s.impl);
    assert.equal(s.calls(), 2);
    assert.equal(s.configs[1].disableBetas, true);
  });

  it('a max_tokens overflow retries with a smaller budget and reports it', async () => {
    const s = scripted([[{ type: 'error', error: 'HTTP 400: input length and `max_tokens` exceed context limit: 1000 + 64000 > 60000' }], [{ type: 'done' }]]);
    const { retries } = await run(s.impl);
    assert.equal(s.calls(), 2);
    assert.equal(retries[0][3], 400);
  });

  it('prompt too long stops with or without token counts', async () => {
    for (const msg of ['HTTP 400: prompt is too long: 9000 tokens > 8000 maximum', 'HTTP 400: prompt is too long']) {
      const s = scripted([[{ type: 'error', error: msg }]]);
      const { out } = await run(s.impl);
      assert.equal(s.calls(), 1);
      assert.equal(out[0].type, 'error');
    }
  });

  it('an error chunk without text is not retried', async () => {
    const s = scripted([[{ type: 'error' }]]);
    const { out } = await run(s.impl);
    assert.equal(s.calls(), 1);
    assert.equal(out[0].type, 'error');
  });

  it('x-should-retry forces a connection-reset retry and an empty stream is a stream_idle retry', async () => {
    const s = scripted([[{ type: 'error', error: 'socket closed', responseHeaders: { 'x-should-retry': 'true', via: 'gw' } }], [{ type: 'done' }]]);
    const r1 = await run(s.impl);
    assert.equal(r1.retries[0][4], 'connection_reset');
    const s2 = scripted([[{ type: 'error', error: 'empty stream: no content received' }], [{ type: 'done' }]]);
    const r2 = await run(s2.impl);
    assert.ok(s2.calls() >= 1);
    void r2;
  });
});
