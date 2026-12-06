import { defaultCatalogModel } from '../src/model-facts';
import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { inferProviderFromApiKey } from '../src/provider';
import { catalogModelsForDetectedProvider } from '../src/model-facts';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

describe('inferProviderFromApiKey', () => {
  before(() => {
    installBakedCatalogForCoreTests();
  });

  it('detects Google API key', () => {
    const result = inferProviderFromApiKey('AIzaSyBe12345678901234567890');
    assert.ok(result);
    assert.equal(result.provider, 'google');
    assert.equal(result.defaultModel, defaultCatalogModel('google'));
  });

  it('detects Anthropic API key', () => {
    const result = inferProviderFromApiKey('sk-ant-api03-abcdefghijklmnop');
    assert.ok(result);
    assert.equal(result.provider, 'anthropic');
    assert.equal(result.defaultModel, defaultCatalogModel('anthropic'));
  });

  it('detects OpenAI API key', () => {
    const result = inferProviderFromApiKey('sk-proj-abcdefghijklmnop');
    assert.ok(result);
    assert.equal(result.provider, 'openai');
    assert.equal(result.defaultModel, defaultCatalogModel('openai'));
  });

  it('detects classic OpenAI key', () => {
    const result = inferProviderFromApiKey('sk-abcdefghijklmnop1234567890');
    assert.ok(result);
    assert.equal(result.provider, 'openai');
  });

  it('returns null for unknown key format', () => {
    const result = inferProviderFromApiKey('some-random-key-format');
    assert.equal(result, null);
  });

  it('returns null for empty string', () => {
    const result = inferProviderFromApiKey('');
    assert.equal(result, null);
  });
});
