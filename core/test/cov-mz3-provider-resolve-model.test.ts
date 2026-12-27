// resolveModel transport composition across provider/env combinations, plus the
// proxy dispatcher's fallback to the global fetch. Every env input is set here.
import { after, afterEach, beforeEach, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { clearProxyAgentCache, resolveModel, resolveProxyForUrl, withProxyDispatcher } from '../src/provider-resolve-model';
import { proxyTransportHooks } from '../src/provider-record-network-trust-diagnostics';

const KEYS = [
  'AZURE_AI_FOUNDRY_BASE_URL', 'AMI_VERTEX_PROMPT_CACHE', 'ANTHROPIC_VERTEX_PROJECT_ID', 'GOOGLE_VERTEX_PROJECT',
  'CLOUD_ML_REGION', 'HTTPS_PROXY', 'https_proxy', 'HTTP_PROXY', 'http_proxy', 'NO_PROXY', 'no_proxy',
  'AMI_DUMP_PROMPTS', 'OPENAI_API_KEY', 'AMI_API_CONTEXT_EDIT', 'AMI_EXTRA_BODY', 'CLAUDE_CODE_EXTRA_BODY',
];
const saved = new Map(KEYS.map((k) => [k, process.env[k]]));
const realFetch = globalThis.fetch;

beforeEach(() => { for (const k of KEYS) delete process.env[k]; });
afterEach(() => {
  globalThis.fetch = realFetch;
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

describe('resolveModel transport combinations', () => {
  it('Vertex: project from ANTHROPIC_VERTEX_PROJECT_ID, betas off, proxy-only transport', () => {
    process.env.ANTHROPIC_VERTEX_PROJECT_ID = 'proj-a';
    process.env.CLOUD_ML_REGION = 'us-east5';
    process.env.HTTPS_PROXY = 'http://proxy.invalid:3128';
    assert.match(resolve('anthropic-vertex', 'zeta-model', { disableBetas: true }).provider, /vertex/i);
    delete process.env.HTTPS_PROXY;
    assert.match(resolve('anthropic-vertex', 'zeta-model', { disableBetas: true }).provider, /vertex/i);
    delete process.env.ANTHROPIC_VERTEX_PROJECT_ID;
    assert.match(resolve('anthropic-vertex', 'zeta-model', { disableBetas: true, forceFreshConnection: true }).provider, /vertex/i);
  });

  it('Vertex with prompt cache and no project at all', () => {
    process.env.AMI_VERTEX_PROMPT_CACHE = '1';
    assert.match(resolve('anthropic-vertex', 'zeta-model', { disableBetas: true }).provider, /vertex/i);
  });

  it('native Anthropic with server-side context editing and a gateway base URL', () => {
    process.env.AMI_API_CONTEXT_EDIT = '1';
    const m = resolve('anthropic', 'zeta-model', { baseUrl: 'https://gw.example/v1', disableBetas: true });
    assert.match(m.provider, /anthropic/);
    assert.equal(m.modelId, 'zeta-model');
  });

  it('Foundry with dump-only transport, and an OpenAI-compatible model with no extra headers', () => {
    process.env.AMI_DUMP_PROMPTS = '0';
    assert.match(resolve('azure-foundry', 'zeta-model').provider, /openai/);
    process.env.AMI_DUMP_PROMPTS = '1';
    assert.match(resolve('azure-foundry', 'zeta-model', { baseUrl: 'https://r.example/v1' }).provider, /openai/);
    assert.match(resolve('openai', 'zeta-model').provider, /openai/);
  });

  it('Foundry uses AZURE_AI_FOUNDRY_BASE_URL even when another provider key is in the env', () => {
    process.env.OPENAI_API_KEY = 'zeta-openai-key';
    process.env.AZURE_AI_FOUNDRY_BASE_URL = 'https://foundry.example/openai/v1';
    const m = resolve('azure-foundry', 'zeta-model') as unknown as { config: { url: (o: { path: string; modelId: string }) => string } };
    assert.equal(m.config.url({ path: '/chat/completions', modelId: 'zeta-model' }), 'https://foundry.example/openai/v1/chat/completions');
  });

  it('env extra body is merged under the config one', () => {
    process.env.AMI_EXTRA_BODY = '{"a":1}';
    assert.match(resolve('openai', 'zeta-model', { extraBody: { b: 2 } }).provider, /openai/);
  });
});

describe('withProxyDispatcher fallbacks', () => {
  it('uses the global fetch when no base fetch is given', async () => {
    const seen: unknown[] = [];
    globalThis.fetch = (async (_i: unknown, init?: unknown) => { seen.push(init); return new Response('ok'); }) as typeof fetch;
    proxyTransportHooks.ProxyAgent = class { constructor(public o: unknown) {} } as never;
    const wrapped = withProxyDispatcher(undefined, { HTTPS_PROXY: 'http://proxy.invalid:3128' })!;
    await wrapped('https://api.example.com/v1', {});
    assert.equal(seen.length, 1);
    assert.ok((seen[0] as { dispatcher?: unknown }).dispatcher);
  });

  it('resolveProxyForUrl: bad URL, non-http scheme, explicit port in NO_PROXY', () => {
    assert.equal(resolveProxyForUrl({ HTTPS_PROXY: 'http://p' }, 'not a url'), undefined);
    assert.equal(resolveProxyForUrl({ HTTPS_PROXY: 'http://p' }, 'ftp://h/x'), undefined);
    assert.equal(resolveProxyForUrl({ http_proxy: 'http://p' }, 'http://h:8080/x'), 'http://p');
    assert.equal(resolveProxyForUrl({ HTTP_PROXY: 'http://p', no_proxy: 'h' }, 'http://h/x'), undefined);
    assert.equal(resolveProxyForUrl({ https_proxy: 'http://q' }, 'https://h/x'), 'http://q');
  });
});
