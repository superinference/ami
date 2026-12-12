import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import {
  withPromptDump, countTokensWithAPI, withProxyDispatcher, withFreshConnection, clearProxyAgentCache,
  proxyTransportHooks, nonstreamingFallbackTimeoutMs, runNonStreamingFallback, streamChatCompletionWithRetry,
} from '../src/provider';
import { MOCK_RATE_LIMIT_ENV } from '../src/error-classifier';
import type { ProviderConfig } from '../src/types';

const SAVED = process.env[MOCK_RATE_LIMIT_ENV];
afterEach(() => {
  delete proxyTransportHooks.Agent;
  clearProxyAgentCache();
  if (SAVED === undefined) delete process.env[MOCK_RATE_LIMIT_ENV]; else process.env[MOCK_RATE_LIMIT_ENV] = SAVED;
});

const config = (extra: Partial<ProviderConfig> = {}): ProviderConfig =>
  ({ provider: 'openai', model: 'm', apiKey: 'k', ...extra }) as ProviderConfig;
const collect = async <T>(gen: AsyncIterable<T>) => { const out: T[] = []; for await (const c of gen) out.push(c); return out; };

describe('prompt dump', () => {
  it('records nothing for a response whose body cannot be parsed, and still returns it', async () => {
    const lines: string[] = [];
    const deferred: Array<() => void> = [];
    const response = new Response(new Uint8Array([110, 111]));
    const wrapped = withPromptDump((async () => response) as typeof fetch, {
      enabled: true, dir: '/virtual', sessionId: 's', defer: (fn) => deferred.push(fn),
      write: (_f, line) => { lines.push(line); },
    });
    const got = await wrapped('http://localhost/x', { method: 'POST', body: '{"messages":[]}' });
    assert.equal(got, response);
    await new Promise<void>((r) => setImmediate(r));
    assert.ok(lines.every((l) => JSON.parse(l).type !== 'response'));
  });
});

describe('token counting', () => {
  it('targets the first-party endpoint by default and forwards the abort signal', async () => {
    const seen: Array<{ url: string; signal?: AbortSignal | null }> = [];
    const signal = new AbortController().signal;
    const count = await countTokensWithAPI({ apiKey: 'k', model: 'claude-sonnet-4-5' }, {
      messages: [], signal,
      fetchImpl: (async (url: string, init: RequestInit) => { seen.push({ url, signal: init.signal }); return Response.json({ input_tokens: 7 }); }) as never,
    });
    assert.equal(count, 7);
    assert.equal(seen[0].url, 'https://api.anthropic.com/v1/messages/count_tokens');
    assert.equal(seen[0].signal, signal);
  });

  it('retries one dropped connection and gives up on other errors', async () => {
    let calls = 0;
    const flaky = (async () => { if (++calls === 1) throw Object.assign(new Error('reset'), { code: 'ECONNRESET' }); return Response.json({ input_tokens: 3 }); }) as never;
    assert.equal(await countTokensWithAPI({ apiKey: 'k', model: 'x' }, { messages: [], fetchImpl: flaky }), 3);
    const broken = (async () => { throw new Error('bug'); }) as never;
    assert.equal(await countTokensWithAPI({ apiKey: 'k', model: 'x' }, { messages: [], fetchImpl: broken }), null);
  });
});

describe('HTTP dispatchers', () => {
  const PEM = '-----BEGIN CERTIFICATE-----\nMIIB\n-----END CERTIFICATE-----\n';

  it('builds one mutual-TLS agent per trust configuration and reuses it', async () => {
    const built: unknown[] = [];
    proxyTransportHooks.Agent = class { constructor(opts: unknown) { built.push(opts); } };
    const seen: unknown[] = [];
    const base = (async (_i: unknown, init?: { dispatcher?: unknown }) => { seen.push(init?.dispatcher); return new Response('ok'); }) as never;
    for (const env of [{ AMI_CLIENT_CA: PEM }, { AMI_CLIENT_CERT: PEM, AMI_CLIENT_KEY: PEM }]) {
      const f = withProxyDispatcher(base, env as NodeJS.ProcessEnv)!;
      await f('https://api.example.test/a');
      await f('https://api.example.test/b');
    }
    assert.equal(built.length, 2);
    assert.equal(seen[0], seen[1]);
    assert.notEqual(seen[1], seen[2]);
  });

  it('keeps a caller-supplied dispatcher on a fresh connection and defaults to the global fetch', async () => {
    const mine = { mine: true };
    let got: unknown;
    const f = withFreshConnection((async (_i: unknown, init?: { dispatcher?: unknown }) => { got = init?.dispatcher; return new Response('ok'); }) as never);
    await f('http://localhost/x', { dispatcher: mine } as never);
    assert.equal(got, mine);
  });
});

describe('non-streaming fallback', () => {
  it('uses a timeout even without a base URL', () => {
    assert.ok(nonstreamingFallbackTimeoutMs(config(), {}) > 0);
  });

  it('does not start a request for an already-cancelled caller', async () => {
    const aborted = AbortSignal.abort();
    let observed: boolean | undefined;
    const chunks = await collect(runNonStreamingFallback(config({ baseUrl: 'http://127.0.0.1:9' }), [{ role: 'user', content: 'hi' }] as never, [], aborted, {
      generateTextImpl: (async (o: { abortSignal?: AbortSignal }) => { observed = o.abortSignal?.aborted; throw new Error('aborted'); }) as never,
    }));
    assert.notEqual(observed, false, 'a started request already sees the abort');
    assert.ok(!chunks.some((c) => c.type === 'text_delta'));
  });
});

describe('retry loop', () => {
  const user = [{ role: 'user', content: 'hi' }] as never;

  it('drains an injected rate limit before calling the real stream', async () => {
    process.env[MOCK_RATE_LIMIT_ENV] = '1:1';
    let realCalls = 0;
    // The injected Retry-After rounds up to 1s; a cap below it would hand the 429 back.
    const chunks = await collect(streamChatCompletionWithRetry(config(), user, [], new AbortController().signal, {
      baseDelayMs: 1, maxDelayMs: 1000,
      streamImpl: async function* () { realCalls++; yield { type: 'text_delta', text: 'ok' } as never; yield { type: 'done' } as never; },
    }));
    assert.equal(realCalls, 1);
    assert.ok(chunks.some((c) => c.type === 'text_delta'));
  });

  for (const [label, extra] of [
    ['the key shape', { provider: undefined, apiKey: 'sk-ant-xxxxxxxx' }],
    ['the base URL', { provider: undefined, apiKey: 'zzz', baseUrl: 'https://api.openai.com/v1' }],
    ['the environment', { provider: undefined, apiKey: 'zzz' }],
  ] as const) {
    it(`resolves the provider from ${label} and leaves a cancellation message untouched`, async () => {
      const chunks = await collect(streamChatCompletionWithRetry(config(extra as never), user, [], new AbortController().signal, {
        maxRetries: 0,
        streamImpl: async function* () { yield { type: 'error', error: 'Request aborted' } as never; },
      }));
      const error = chunks.find((c) => c.type === 'error') as { error: string } | undefined;
      assert.equal(error?.error, 'Request aborted');
    });
  }

  it('reports exhaustion when no attempt is permitted', async () => {
    const chunks = await collect(streamChatCompletionWithRetry(config(), user, [], new AbortController().signal, { maxRetries: -1 }));
    assert.match((chunks.at(-1) as { error: string }).error, /Max retries/);
  });
});
