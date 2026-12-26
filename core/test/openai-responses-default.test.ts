/**
 * On OpenAI's own host, a model that supports the Responses API uses it by default.
 *
 * The catalog marks most OpenAI models `mode: chat` while listing both
 * /v1/chat/completions and /v1/responses. AMI followed `mode` and sent them to chat
 * completions, which rejects function tools while reasoning is on (HTTP 400 "Function
 * tools with reasoning_effort are not supported ... use /v1/responses"); only one
 * hardcoded model family was routed around it. Red: a chat-mode model listing
 * /v1/responses goes to chat completions.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { mergeInstalledModelFacts, replaceInstalledModelFacts } from '../src/model-facts';
import { openAiCompatUsesResponses } from '../src/catalog-api-surface';

afterEach(() => replaceInstalledModelFacts({}));

describe('OpenAI host: Responses by default', () => {
  it('a chat-mode model that lists /v1/responses uses Responses, with or without tools', () => {
    mergeInstalledModelFacts({
      'both-eps': { provider: 'openai', mode: 'chat', supportedEndpoints: ['/v1/chat/completions', '/v1/batch', '/v1/responses'] },
    } as never);
    assert.equal(openAiCompatUsesResponses('both-eps', '', '', true), true);
    assert.equal(openAiCompatUsesResponses('both-eps', '', ''), true);
    assert.equal(openAiCompatUsesResponses('both-eps', 'x', 'https://api.openai.com/v1', true), true);
  });

  it('a model that lists only chat completions, or no endpoints, stays on chat completions', () => {
    mergeInstalledModelFacts({
      'chat-only': { provider: 'openai', mode: 'chat', supportedEndpoints: ['/v1/chat/completions'] },
      'no-eps': { provider: 'openai', mode: 'chat' },
    } as never);
    assert.equal(openAiCompatUsesResponses('chat-only', '', '', true), false);
    assert.equal(openAiCompatUsesResponses('no-eps', '', '', true), false);
    assert.equal(openAiCompatUsesResponses('unknown-model', '', '', true), false);
  });

  it('another OpenAI-compatible host keeps chat completions', () => {
    mergeInstalledModelFacts({
      'both-eps': { provider: 'openai', mode: 'chat', supportedEndpoints: ['/v1/chat/completions', '/v1/responses'] },
    } as never);
    assert.equal(openAiCompatUsesResponses('both-eps', 'x', 'https://proxy.example/v1', true), false);
  });
});
