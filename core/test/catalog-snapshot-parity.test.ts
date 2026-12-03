import { describe, it, before } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  catalogModelsForDetectedProvider,
  installedCatalogModelIds,
  lookupLitellmProviderMeta,
} from '../src/model-facts';
import { describeProviders, inferProviderFromApiKey } from '../src/provider';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

const DATA_DIR = join(dirname(fileURLToPath(import.meta.url)), '../../../common/data');

before(() => installBakedCatalogForCoreTests());

describe('catalog snapshot drives runtime provider configuration', () => {
  it('inferProviderFromApiKey picks the first catalog model for the detected slug', () => {
    const inferred = inferProviderFromApiKey('sk-ant-test');
    assert.ok(inferred);
    const expected = catalogModelsForDetectedProvider('anthropic')[0] ?? 'gpt-4o';
    assert.equal(inferred!.defaultModel, expected);
  });

  it('describeProviders anthropic row matches LiteLLM anthropic endpoint file', () => {
    const endpoints = JSON.parse(
      readFileSync(join(DATA_DIR, 'provider_endpoints_support.json'), 'utf8'),
    ).providers.anthropic;
    const row = describeProviders().find(p => p.id === 'anthropic');
    assert.ok(row);
    assert.equal(row!.litellmDocsUrl, endpoints.url);
    assert.equal(row!.litellmChatCompletions, endpoints.endpoints.chat_completions);
    assert.equal(lookupLitellmProviderMeta('anthropic')?.docsUrl, endpoints.url);
  });

  it('installed catalog size matches the committed model JSON key count', () => {
    const raw = JSON.parse(readFileSync(join(DATA_DIR, 'model_prices_and_context_window.json'), 'utf8'));
    assert.equal(installedCatalogModelIds().length, Object.keys(raw).length);
  });
});