/**
 * An error handed back after the retry budget is spent says so, so a caller with a
 * retry loop of its own does not multiply the budget by sending the request again.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { streamChatCompletionWithRetry, streamChatCompletion } from '../src/provider';
import type { ProviderConfig, Message, StreamChunk } from '../src/types';

const config: ProviderConfig = { baseUrl: 'http://127.0.0.1:1', apiKey: 'k', model: 'm' };
const messages: Message[] = [{ role: 'user', content: 'hi' }];

/** A request that fails the way `failure(attempt)` says, every time. */
async function run(maxRetries: number, failure: (attempt: number) => string | Error) {
  let attempts = 0;
  const streamImpl = (async function* () {
    const f = failure(++attempts);
    if (typeof f !== 'string') throw f;
    yield { type: 'error', error: f } as StreamChunk;
  }) as typeof streamChatCompletion;
  const errors: StreamChunk[] = [];
  let thrown: (Error & { retriesExhausted?: boolean }) | undefined;
  try {
    for await (const c of streamChatCompletionWithRetry(config, messages, [], new AbortController().signal, {
      maxRetries, baseDelayMs: 1, maxDelayMs: 2, streamImpl,
    })) if (c.type === 'error') errors.push(c);
  } catch (err) { thrown = err as Error; }
  return { attempts, error: errors.at(-1), thrown };
}

const reset = () => Object.assign(new Error('socket hang up'), { code: 'ECONNRESET' });

describe('streamChatCompletionWithRetry: a spent retry budget is reported', () => {
  it('marks the error after retrying to the limit', async () => {
    const r = await run(2, () => 'HTTP 500: zeta is down');
    assert.equal(r.attempts, 3);
    assert.equal(r.error?.retriesExhausted, true);
  });

  it('marks a connection that kept dropping', async () => {
    const r = await run(1, reset);
    assert.equal(r.attempts, 2);
    assert.equal(r.thrown?.retriesExhausted, true);
  });

  it('leaves unmarked what it did not retry: no budget, or an error retrying cannot fix', async () => {
    const none = await run(0, () => 'HTTP 500: zeta is down');
    assert.equal(none.attempts, 1);
    assert.equal(none.error?.retriesExhausted, undefined);
    const refused = await run(2, (attempt) => (attempt === 1 ? 'HTTP 500: zeta is down' : 'HTTP 401: zeta says no'));
    assert.equal(refused.attempts, 2);
    assert.equal(refused.error?.retriesExhausted, undefined);
  });
});
