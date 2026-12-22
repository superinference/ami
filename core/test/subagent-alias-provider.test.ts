import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { providerServesFamilyAliases, resolveSubagentModel, resolveSubagentDefaultModel } from '../src/tools/task-ensure-required-mcp-servers-ready';
import { resolveModelAlias } from '../src/model-registry';

describe('a family alias resolves only where the provider serves the family', () => {
  it('keeps the session model on a provider that does not serve it', () => {
    assert.equal(resolveSubagentModel('sonnet', 'deepseek-flash', 'deepseek'), 'deepseek-flash');
    assert.equal(resolveSubagentModel(' Opus ', 'gpt-4o', 'openai'), 'gpt-4o');
    assert.equal(resolveSubagentDefaultModel('haiku', 'deepseek-flash', 'deepseek'), 'deepseek-flash');
  });

  it('resolves it on Anthropic, Vertex and Bedrock, on a Claude session, and when the provider is unknown', () => {
    const target = resolveModelAlias('sonnet');
    assert.equal(resolveSubagentModel('sonnet', 'gpt-4o', 'anthropic'), target);
    assert.equal(resolveSubagentModel('sonnet', 'x', 'anthropic-vertex'), target);
    assert.equal(resolveSubagentModel('sonnet', 'x', 'amazon-bedrock'), target);
    assert.equal(resolveSubagentModel('sonnet', 'claude-opus-4-8', 'openrouter'), target);
    assert.equal(resolveSubagentModel('sonnet', 'deepseek-flash'), target);
  });

  it('leaves full model names alone wherever they are asked for', () => {
    assert.equal(resolveSubagentModel('claude-sonnet-4-6', 'deepseek-flash', 'deepseek'), 'claude-sonnet-4-6');
    assert.equal(resolveSubagentModel('deepseek-pro', 'deepseek-flash', 'deepseek'), 'deepseek-pro');
  });

  it('providerServesFamilyAliases', () => {
    assert.equal(providerServesFamilyAliases(undefined, undefined), true);
    assert.equal(providerServesFamilyAliases('deepseek', 'deepseek-flash'), false);
    assert.equal(providerServesFamilyAliases('openrouter', 'anthropic/claude-sonnet-4-6'), true);
  });
});
