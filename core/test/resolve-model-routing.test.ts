// Which SDK and endpoint resolveModel picks per provider, and the transport
// dispatchers it wraps around them. Every env input is set here, so the result
// does not depend on the developer's shell.
import { after, afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { clearProxyAgentCache, proxyAgentCacheSize, resolveModel, withFreshConnection, withProxyDispatcher } from '../src/provider-resolve-model';
import { proxyTransportHooks } from '../src/provider-record-network-trust-diagnostics';
import { MTLS_ENV } from '../src/utils/mtls';

const KEYS = [
  'AZURE_AI_FOUNDRY_BASE_URL', 'AMI_VERTEX_PROMPT_CACHE', 'ANTHROPIC_VERTEX_PROJECT_ID', 'GOOGLE_VERTEX_PROJECT',
  'CLOUD_ML_REGION', 'HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'NO_PROXY', 'no_proxy',
];
const saved = new Map(KEYS.map((k) => [k, process.env[k]]));

beforeEach(() => { for (const k of KEYS) delete process.env[k]; });
afterEach(() => {
  delete proxyTransportHooks.ProxyAgent;
  delete proxyTransportHooks.Agent;
  clearProxyAgentCache();
});
after(() => {
  for (const [k, v] of saved) {
    if (v === undefined) delete process.env[k];
    else process.env[k] = v;
  }
});

type Resolved = { provider: string; modelId: string };
const resolve = (provider: string, model: string, extra: Record<string, unknown> = {}) =>
  resolveModel({ provider, model, apiKey: 'k', baseUrl: '', ...extra } as never) as unknown as Resolved;

describe('resolveModel routing', () => {
  it('takes the Foundry base URL from config, then the environment, then none', () => {
    assert.match(resolve('azure-foundry', 'claude-x', { baseUrl: 'https://r.example/openai/v1' }).provider, /openai/);
    process.env.AZURE_AI_FOUNDRY_BASE_URL = 'https://env.example/openai/v1';
    assert.match(resolve('azure-foundry', 'claude-x').provider, /openai/);
    delete process.env.AZURE_AI_FOUNDRY_BASE_URL;
    assert.match(resolve('azure-foundry', 'claude-x').provider, /openai/);
  });

  it('builds a Vertex Anthropic model with and without betas and prompt caching', () => {
    process.env.GOOGLE_VERTEX_PROJECT = 'p';
    process.env.CLOUD_ML_REGION = 'us-east5';
    for (const cache of ['', '1']) {
      process.env.AMI_VERTEX_PROMPT_CACHE = cache;
      for (const disableBetas of [false, true]) {
        assert.match(resolve('anthropic-vertex', 'claude-opus-4-6', { disableBetas }).provider, /vertex/i);
        assert.match(
          resolve('anthropic-vertex', 'claude-opus-4-6', { disableBetas, extraHeaders: { 'x-a': '1' } }).provider,
          /vertex/i,
        );
      }
    }
  });

  it('routes each native provider to its own adapter', () => {
    const expected: Record<string, RegExp> = {
      anthropic: /anthropic/, google: /google/, 'google-vertex': /google/, xai: /xai/, mistral: /mistral/,
      cohere: /cohere/, deepseek: /deepseek/, groq: /groq/, togetherai: /togetherai/, fireworks: /fireworks/,
      alibaba: /alibaba/, deepinfra: /deepinfra/, cerebras: /cerebras/, huggingface: /huggingface/,
      openai: /openai/, ollama: /openai/,
    };
    for (const [provider, adapter] of Object.entries(expected)) {
      assert.match(resolve(provider, 'some-model').provider, adapter, provider);
      assert.match(resolve(provider, 'some-model', { baseUrl: 'https://gw.example/v1' }).provider, /./, provider);
    }
    assert.match(resolve('azure-openai', 'some-model', { baseUrl: 'https://r.openai.azure.com/openai' }).provider, /openai/);
  });
});

describe('transport dispatchers', () => {
  const seen: Array<{ dispatcher?: unknown }> = [];
  const base = (async (_input: unknown, init?: { dispatcher?: unknown }) => {
    seen.push({ dispatcher: init?.dispatcher });
    return new Response('ok');
  }) as unknown as typeof fetch;
  class Agent { constructor(readonly opts: unknown) {} }

  beforeEach(() => { seen.length = 0; });

  it('reuses one proxy agent and keeps a caller dispatcher', async () => {
    proxyTransportHooks.ProxyAgent = Agent;
    const fetchVia = withProxyDispatcher(base, { HTTPS_PROXY: 'http://proxy.example:3128' })!;
    await fetchVia('https://api.example/x');
    await fetchVia('https://api.example/y');
    assert.ok(seen[0]!.dispatcher instanceof Agent);
    assert.equal(seen[1]!.dispatcher, seen[0]!.dispatcher);
    assert.equal(proxyAgentCacheSize(), 1);
    await fetchVia('https://api.example/z', { dispatcher: 'mine' } as never);
    assert.equal(seen[2]!.dispatcher, 'mine');
    await fetchVia('not a url');
    assert.equal(seen[3]!.dispatcher, undefined);
  });

  it('presents a client certificate through one cached direct agent', async () => {
    proxyTransportHooks.Agent = Agent;
    const pem = '-----BEGIN CERTIFICATE-----\nAA==\n-----END CERTIFICATE-----\n';
    const fetchVia = withProxyDispatcher(base, { [MTLS_ENV.cert]: pem, [MTLS_ENV.key]: pem })!;
    await fetchVia('https://api.example/x');
    await fetchVia('https://api.example/y');
    assert.ok(seen[0]!.dispatcher instanceof Agent);
    assert.equal(seen[1]!.dispatcher, seen[0]!.dispatcher);
  });

  it('opens a fresh connection unless the caller set a dispatcher', async () => {
    proxyTransportHooks.Agent = Agent;
    const original = globalThis.fetch;
    globalThis.fetch = base;
    try {
      const viaGlobal = withFreshConnection(undefined);
      await viaGlobal('https://api.example/x');
      await viaGlobal('https://api.example/y', { dispatcher: 'mine' } as never);
    } finally {
      globalThis.fetch = original;
    }
    assert.ok(seen[0]!.dispatcher);
    assert.equal(seen[1]!.dispatcher, 'mine');
  });
});
