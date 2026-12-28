/** OpenRouter caches a Claude conversation only when asked, with a top-level cache_control. */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'node:http';
import * as zlib from 'node:zlib';
import type { AddressInfo } from 'node:net';
import { streamChatCompletion } from '../src/provider';
import { replaceCatalogModelMakers } from '../src/catalog-model-maker';
import type { ProviderConfig } from '../src/types';

async function send(extra: Partial<ProviderConfig>): Promise<Record<string, unknown>> {
  let seen: Record<string, unknown> = {};
  const server = http.createServer((req, res) => {
    const parts: Buffer[] = [];
    req.on('data', (c: Buffer) => parts.push(c));
    req.on('end', () => {
      const raw = Buffer.concat(parts);
      seen = JSON.parse((req.headers['content-encoding'] === 'gzip' ? zlib.gunzipSync(raw) : raw).toString('utf8'));
      res.writeHead(400, { 'content-type': 'application/json' });
      res.end('{"error":{"message":"captured"}}');
    });
  });
  await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
  const config: ProviderConfig = { provider: 'openrouter', apiKey: 'test-key', baseUrl: `http://127.0.0.1:${(server.address() as AddressInfo).port}/v1`, model: 'anthropic/zeta-model', maxTokens: 100, contextWindow: 100_000, ...extra };
  try {
    for await (const _ of streamChatCompletion(config, [{ role: 'user', content: 'hi' }], [], new AbortController().signal)) { /* drain */ }
  } finally {
    server.closeAllConnections();
    await new Promise<void>((r) => server.close(() => r()));
  }
  return seen;
}

describe('prompt caching through OpenRouter', () => {
  replaceCatalogModelMakers({ 'zeta-other': 'zeta' }, ['openrouter'], { anthropic: 'anthropic' });

  it('asks for it on a Claude model', async () => {
    assert.deepEqual((await send({})).cache_control, { type: 'ephemeral' });
  });

  it('asks for the hour-long cache when configured', async () => {
    assert.deepEqual((await send({ cacheTtl: '1h' })).cache_control, { type: 'ephemeral', ttl: '1h' });
  });

  it('does not ask for another maker’s model, which caches by itself', async () => {
    assert.equal((await send({ model: 'zeta-other' })).cache_control, undefined);
  });

  it('does not ask when caching is off for the request', async () => {
    assert.equal((await send({ skipCacheWrite: true })).cache_control, undefined);
  });

  it('leaves a configured value alone', async () => {
    assert.deepEqual((await send({ extraBody: { cache_control: { type: 'ephemeral', ttl: '5m' } } })).cache_control, { type: 'ephemeral', ttl: '5m' });
  });

  it('adds nothing for other providers', async () => {
    assert.equal((await send({ provider: 'openai' })).cache_control, undefined);
  });
});
