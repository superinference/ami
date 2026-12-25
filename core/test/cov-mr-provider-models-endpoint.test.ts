/**
 * resolveContextWindow probes the provider's model list: the URL it builds for
 * an Anthropic gateway with and without a trailing /v1, a Google root, and an
 * OpenAI-compatible base that already ends in /models.
 */
import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { resolveContextWindow } from '../src/provider';

afterEach(() => mock.restoreAll());

async function probedUrls(config: Record<string, unknown>): Promise<string[]> {
  const urls: string[] = [];
  mock.method(globalThis, 'fetch', async (u: string | URL) => {
    urls.push(String(u));
    return new Response(JSON.stringify({ data: [] }), { status: 200, headers: { 'content-type': 'application/json' } });
  });
  await resolveContextWindow({ apiKey: 'test-key', ...config } as never);
  return urls;
}

describe('model-list endpoint per provider', () => {
  it('an Anthropic gateway ending in /v1 lists at /v1/models', async () => {
    const urls = await probedUrls({ provider: 'anthropic', baseUrl: 'https://gw1.anthropic.com/v1/', model: 'm-a' });
    assert.ok(urls.includes('https://gw1.anthropic.com/v1/models'), urls.join(','));
  });
  it('an Anthropic gateway without /v1 gets it appended', async () => {
    const urls = await probedUrls({ provider: 'openai', baseUrl: 'https://gw2.anthropic.com', model: 'm-b' });
    assert.ok(urls.includes('https://gw2.anthropic.com/v1/models'), urls.join(','));
  });
  it('anthropic-vertex with a non-Anthropic base uses the generic endpoint', async () => {
    const urls = await probedUrls({ provider: 'anthropic-vertex', baseUrl: 'https://proxy.example.com/models', model: 'm-c' });
    assert.ok(urls.includes('https://proxy.example.com/models'), urls.join(','));
  });
  it('a Google base already ending in /models is kept', async () => {
    const urls = await probedUrls({ provider: 'google', baseUrl: 'https://generativelanguage.googleapis.com/v1beta/models', model: 'm-d' });
    assert.ok(urls.includes('https://generativelanguage.googleapis.com/v1beta/models'), urls.join(','));
  });
});
