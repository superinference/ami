/**
 * Non-streaming fallback: the request's signal is aborted when the caller aborts
 * mid-request and when the per-attempt timeout elapses.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { runNonStreamingFallback } from '../src/provider';
import type { ProviderConfig, Message, StreamChunk } from '../src/types';

const CFG: ProviderConfig = { baseUrl: 'http://127.0.0.1:1', apiKey: 'test-key', model: 'zeta-test-model' };
const MSG: Message[] = [{ role: 'user', content: 'hi' }];

afterEach(() => { delete process.env.SUPERINFERENCE_NONSTREAMING_FALLBACK_TIMEOUT_MS; });

/** A generateText stand-in that reports when it starts and settles only on abort. */
function waitsForAbort(onStart: () => void, seen: { aborted?: boolean }) {
  return (async (params: { abortSignal?: AbortSignal }) => {
    onStart();
    await new Promise<void>((resolve) => {
      if (params.abortSignal?.aborted) return resolve();
      params.abortSignal?.addEventListener('abort', () => resolve(), { once: true });
    });
    seen.aborted = params.abortSignal?.aborted === true;
    throw Object.assign(new Error('The operation was aborted'), { name: 'AbortError' });
  }) as never;
}

async function drain(gen: AsyncGenerator<StreamChunk>): Promise<StreamChunk[]> {
  const out: StreamChunk[] = [];
  try { for await (const c of gen) out.push(c); } catch { /* an abort may surface as a throw */ }
  return out;
}

describe('runNonStreamingFallback abort wiring', () => {
  it('aborts the request when the caller aborts mid-flight', async () => {
    const caller = new AbortController();
    const seen: { aborted?: boolean } = {};
    await drain(runNonStreamingFallback(CFG, MSG, [], caller.signal, {
      generateTextImpl: waitsForAbort(() => setImmediate(() => caller.abort()), seen),
    }));
    assert.equal(seen.aborted, true);
  });

  it('aborts the request when the per-attempt timeout elapses', async () => {
    process.env.SUPERINFERENCE_NONSTREAMING_FALLBACK_TIMEOUT_MS = '20';
    const seen: { aborted?: boolean } = {};
    const caller = new AbortController();
    await drain(runNonStreamingFallback(CFG, MSG, [], caller.signal, { generateTextImpl: waitsForAbort(() => {}, seen) }));
    assert.equal(seen.aborted, true);
    assert.equal(caller.signal.aborted, false);
  });
});
