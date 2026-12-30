/** Claude on Bedrock is served by the Messages API, not the OpenAI-compatible one, and is cached there. */
import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { streamChatCompletion } from '../src/provider';
import type { ProviderConfig } from '../src/types';

const realFetch = globalThis.fetch;

async function send(extra: Partial<ProviderConfig> = {}): Promise<{ url: string; key: string | null; body: Record<string, any> }> {
  let seen = { url: '', key: null as string | null, body: {} as Record<string, any> };
  globalThis.fetch = (async (input: Parameters<typeof fetch>[0], init?: RequestInit) => {
    const request = new Request(input, init);
    if (request.method === 'POST') {
      let bytes = Buffer.from(await request.arrayBuffer());
      if (request.headers.get('content-encoding') === 'gzip') bytes = (await import('node:zlib')).gunzipSync(bytes);
      seen = { url: request.url, key: request.headers.get('x-api-key'), body: JSON.parse(bytes.toString('utf8')) };
    }
    return new Response('{"error":{"message":"captured"}}', { status: 400, headers: { 'content-type': 'application/json' } });
  }) as typeof fetch;
  const config: ProviderConfig = { provider: 'amazon-bedrock', apiKey: 'test-key', baseUrl: '', model: 'eu.anthropic.claude-zeta-1', maxTokens: 100, contextWindow: 100_000, ...extra };
  try {
    for await (const _ of streamChatCompletion(config, [{ role: 'system', content: 'be brief' }, { role: 'user', content: 'hi' }], [], new AbortController().signal)) { /* drain */ }
  } catch { /* the 400 is the point */ }
  return seen;
}

describe('Claude on Amazon Bedrock', () => {
  const region = process.env.AWS_REGION;
  process.env.AWS_REGION = 'eu-west-1';
  afterEach(() => { globalThis.fetch = realFetch; });

  it('is sent to the regional Messages endpoint under its Bedrock name', async () => {
    const { url, key, body } = await send();
    assert.equal(url, 'https://bedrock-mantle.eu-west-1.api.aws/anthropic/v1/messages');
    assert.equal(key, 'test-key');
    assert.equal(body.model, 'anthropic.claude-zeta-1');
  });

  it('asks for the system prompt to be cached', async () => {
    const { body } = await send();
    assert.deepEqual(body.system.at(-1).cache_control, { type: 'ephemeral' });
  });

  it('drops the version suffix only the runtime API uses', async () => {
    assert.equal((await send({ model: 'anthropic.claude-zeta-1-20260101-v1:0' })).body.model, 'anthropic.claude-zeta-1');
  });

  it('follows a base URL that names a Messages gateway', async () => {
    assert.equal((await send({ baseUrl: 'https://gw.zeta.invalid/anthropic' })).url, 'https://gw.zeta.invalid/anthropic/v1/messages');
  });

  it('keeps an OpenAI-compatible gateway on its own wire', async () => {
    assert.equal((await send({ baseUrl: 'https://gw.zeta.invalid/v1' })).url, 'https://gw.zeta.invalid/v1/chat/completions');
  });

  it('keeps other makers on the OpenAI-compatible endpoint', async () => {
    const { url } = await send({ model: 'openai.zeta-oss' });
    assert.match(url, /^https:\/\/bedrock-runtime\.eu-west-1\.amazonaws\.com\/openai\/v1\//);
    if (region === undefined) delete process.env.AWS_REGION; else process.env.AWS_REGION = region;
  });
});
