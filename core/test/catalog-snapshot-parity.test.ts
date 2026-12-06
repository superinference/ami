import { defaultCatalogModel } from '../src/model-facts';
import { describe, it, before } from 'node:test';
import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';
import {
  catalogModelsForDetectedProvider,
  installedCatalogModelIds,
  lookupLitellmProviderMeta,
} from '../src/model-facts';
import { describeProviders, inferProviderFromApiKey } from '../src/provider';
import {
  installBakedCatalogForCoreTests,
  resolveCoreTestCatalogDataDir,
} from './helpers/install-baked-catalog';

const DATA_DIR = resolveCoreTestCatalogDataDir();

before(() => installBakedCatalogForCoreTests());

describe('catalog snapshot drives runtime provider configuration', () => {
  it('inferProviderFromApiKey picks the published default for the detected slug', () => {
    const inferred = inferProviderFromApiKey('sk-ant-test');
    assert.ok(inferred);
    const expected = defaultCatalogModel('anthropic')!;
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
    const modelKeys = Object.keys(raw).filter((k) => !k.startsWith('_'));
    assert.equal(installedCatalogModelIds().length, modelKeys.length);
  });
});