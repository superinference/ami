import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolveModel } from '../src/provider-resolve-model';
import type { ToolDefinition } from '../src/types';
import { mergeInstalledModelFacts } from '../src/model-facts';

const tool = { name: 'f', description: 'd', inputSchema: { type: 'object', properties: {} } } as unknown as ToolDefinition;
const surface = (model: string, tools?: ToolDefinition[], baseUrl?: string): string =>
  (resolveModel({ provider: 'openai', apiKey: 'sk-test', model, ...(baseUrl ? { baseUrl } : {}) } as never, tools) as unknown as { provider: string }).provider;

// On OpenAI's host the Responses API is the default for every model whose catalog row lists
// it (chat completions rejects function tools while reasoning is on, HTTP 400). Rows owned by
// this test, so no published model id is pinned.
const both = ['/v1/chat/completions', '/v1/responses'];
test('a model listing /v1/responses uses it on OpenAI, with or without tools', () => {
  mergeInstalledModelFacts({ 'zeta-both': { provider: 'openai', mode: 'chat', supportedEndpoints: both } } as never);
  assert.equal(surface('zeta-both', [tool]), 'openai.responses');
  assert.equal(surface('zeta-both'), 'openai.responses');
  assert.equal(surface('zeta-both', []), 'openai.responses');
});

test('another host, or a model listing only chat completions, keeps chat completions', () => {
  mergeInstalledModelFacts({
    'zeta-both': { provider: 'openai', mode: 'chat', supportedEndpoints: both },
    'zeta-chat-only': { provider: 'openai', mode: 'chat', supportedEndpoints: ['/v1/chat/completions'] },
  } as never);
  assert.equal(surface('zeta-both', [tool], 'http://127.0.0.1:9/v1'), 'openai.chat');
  assert.equal(surface('zeta-chat-only', [tool]), 'openai.chat');
});
