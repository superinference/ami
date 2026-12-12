/**
 * A Retry-After longer than the retry loop's maximum backoff is returned to the
 * caller instead of being slept through. A 429 that says "retry in a day" used to
 * park the request for a day, so the engine's own long-limit handling (key
 * rotation, the detached usage-limit watchdog, the "resets at" notice) never ran.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { streamChatCompletionWithRetry, streamChatCompletion } from '../src/provider';
import type { ProviderConfig, Message, StreamChunk } from '../src/types';

const config: ProviderConfig = { baseUrl: 'http://127.0.0.1:1', apiKey: 'k', model: 'm' };
const messages: Message[] = [{ role: 'user', content: 'hi' }];

function limited(retryAfter: number) {
  let attempts = 0;
  const impl = (async function* () {
    attempts++;
    if (attempts === 1) {
      yield { type: 'error', error: 'HTTP 429: usage limit reached', retryAfter } as StreamChunk;
      return;
    }
    yield { type: 'done', finishReason: 'stop' } as StreamChunk;
  }) as typeof streamChatCompletion;
  return { impl, attempts: () => attempts };
}

async function run(retryAfter: number) {
  const s = limited(retryAfter);
  const delays: number[] = [];
  const started = Date.now();
  const out: StreamChunk[] = [];
  const ac = new AbortController();
  const guard = setTimeout(() => ac.abort(), 3000);
  const gen = streamChatCompletionWithRetry(config, messages, [], ac.signal, {
    maxRetries: 3, baseDelayMs: 1, maxDelayMs: 50, streamImpl: s.impl,
    onRetry: (_a, _m, d) => { delays.push(d); },
  });
  for await (const c of gen) out.push(c);
  clearTimeout(guard);
  return { out, delays, attempts: s.attempts(), elapsed: Date.now() - started };
}

describe('streamChatCompletionWithRetry: Retry-After beyond the backoff cap', () => {
  it('returns the error at once when Retry-After exceeds the maximum backoff', async () => {
    const r = await run(86_400);
    assert.ok(r.elapsed < 3000, `returned without sleeping (took ${r.elapsed}ms)`);
    assert.equal(r.attempts, 1, 'no second attempt');
    assert.deepEqual(r.delays, [], 'no retry was scheduled');
    const err = r.out.find((c) => c.type === 'error');
    assert.ok(err, 'the 429 reaches the caller');
    assert.equal(err!.retryAfter, 86_400, 'with its Retry-After, so the caller can apply its policy');
  });

  it('still waits out a Retry-After within the cap and retries', async () => {
    const r = await run(0.02);
    assert.equal(r.attempts, 2);
    assert.equal(r.delays.length, 1);
    assert.ok(r.out.some((c) => c.type === 'done'));
  });
});
