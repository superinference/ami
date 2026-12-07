import { test } from 'node:test';
import assert from 'node:assert/strict';
import { resolveModel } from '../src/provider-resolve-model';
import type { ToolDefinition } from '../src/types';

const tool = { name: 'f', description: 'd', inputSchema: { type: 'object', properties: {} } } as unknown as ToolDefinition;
const surface = (model: string, tools?: ToolDefinition[], baseUrl?: string): string =>
  (resolveModel({ provider: 'openai', apiKey: 'sk-test', model, ...(baseUrl ? { baseUrl } : {}) } as never, tools) as unknown as { provider: string }).provider;

// OpenAI rejects function tools with reasoning on /v1/chat/completions for this family (HTTP 400).
// The exact model id is the point of this test (verifying this specific family's routing quirk,
// not a generic capability), so each literal is a deliberate pin: catalog-pin-ok.
test('gpt-5.6 with tools uses the responses endpoint on OpenAI', () => {
  assert.equal(surface('gpt-5.6-luna', [tool]), 'openai.responses'); // catalog-pin-ok
});

test('without tools, on another host, or for other models, chat completions is kept', () => {
  assert.equal(surface('gpt-5.6-luna'), 'openai.chat'); // catalog-pin-ok
  assert.equal(surface('gpt-5.6-luna', []), 'openai.chat'); // catalog-pin-ok
  assert.equal(surface('gpt-5.6-luna', [tool], 'http://127.0.0.1:9/v1'), 'openai.chat'); // catalog-pin-ok
  assert.equal(surface('gpt-4o', [tool]), 'openai.chat'); // catalog-pin-ok
});
