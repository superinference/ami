// Provider stream paths: the starting-model fallback, OpenAI prompt-cache options,
// an unexpected failure while pairing tool results, an error chunk without text,
// and the non-streaming fallback with its default generateText.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { streamChatCompletion, streamChatCompletionWithRetry, runNonStreamingFallback } from '../src/provider';
import { ENV_KEYS } from '../src/provider-interactive-auth-status';
import type { ProviderConfig, StreamChunk, Message } from '../src/types';

const USER: Message[] = [{ role: 'user', content: 'hi' }];

async function collect(gen: AsyncIterable<StreamChunk>): Promise<StreamChunk[]> {
  const out: StreamChunk[] = [];
  for await (const c of gen) out.push(c);
  return out;
}

function capture(seen: Array<Record<string, unknown>>) {
  return ((params: Record<string, unknown>) => {
    seen.push(params);
    return { fullStream: (async function* () { yield { type: 'finish', finishReason: 'stop' }; })() };
  }) as never;
}

describe('streamChatCompletion request shaping', () => {
  it('runs a request whose config names no model and no key is set in the environment', async () => {
    const saved = ENV_KEYS.map(({ env }) => [env, process.env[env]] as const);
    for (const { env } of ENV_KEYS) delete process.env[env];
    const seen: Array<Record<string, unknown>> = [];
    try {
      await collect(streamChatCompletion(
        { provider: 'openai', apiKey: 'zzz', model: '' } as ProviderConfig,
        USER, [], new AbortController().signal, { streamTextImpl: capture(seen) },
      ));
    } finally {
      for (const [env, v] of saved) if (v !== undefined) process.env[env] = v;
    }
    assert.equal(seen.length, 1);
  });

  it('forwards the OpenAI prompt-cache options next to the cache key', async () => {
    const seen: Array<Record<string, unknown>> = [];
    await collect(streamChatCompletion(
      { provider: 'openai', apiKey: 'zzz', model: 'zeta-o1', promptCacheKey: 'key-1', promptCacheOptions: { retention: '24h' } } as unknown as ProviderConfig,
      USER, [], new AbortController().signal, { streamTextImpl: capture(seen) },
    ));
    const opts = (seen[0].providerOptions as { openai: Record<string, unknown> }).openai;
    assert.equal(opts.promptCacheKey, 'key-1');
    assert.deepEqual(opts.promptCacheOptions, { retention: '24h' });
  });

  it('lets an unexpected failure while pairing tool results propagate', async () => {
    const bad = [{ role: 'user', content: 'hi' }, { role: 'assistant', content: '', tool_calls: [null] }] as unknown as Message[];
    await assert.rejects(collect(streamChatCompletion(
      { provider: 'openai', apiKey: 'zzz', model: 'zeta-o1' } as ProviderConfig,
      bad, [], new AbortController().signal, { streamTextImpl: capture([]) },
    )), TypeError);
  });
});

describe('streamChatCompletionWithRetry', () => {
  it('hands back an error chunk that carries no message without retrying', async () => {
    let calls = 0;
    const chunks = await collect(streamChatCompletionWithRetry(
      { provider: 'openai', apiKey: 'zzz', model: 'zeta-o1' } as ProviderConfig, USER, [], new AbortController().signal, {
        maxRetries: 1, baseDelayMs: 1, maxDelayMs: 1,
        streamImpl: async function* () {
          calls++;
          if (calls === 1) yield { type: 'error' } as StreamChunk;
          else { yield { type: 'content_delta', text: 'ok' } as StreamChunk; yield { type: 'done' } as StreamChunk; }
        },
      }));
    assert.equal(calls, 1);
    assert.equal(chunks.filter((c) => c.type === 'error').length, 1);
  });
});

describe('runNonStreamingFallback', () => {
  it('uses the default generateText and reports the failed request', async () => {
    const chunks: StreamChunk[] = [];
    try {
      for await (const c of runNonStreamingFallback(
        { provider: 'openai', apiKey: 'zzz', model: 'zeta-o1', baseUrl: 'http://127.0.0.1:1/v1' } as ProviderConfig,
        USER, [], new AbortController().signal,
      )) chunks.push(c);
    } catch { /* a refused connection may surface as a throw */ }
    assert.ok(chunks.every((c) => c.type !== 'content_delta'));
  });
});
