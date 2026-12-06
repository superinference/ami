import { describe, it, before } from 'node:test';
import { GPT_MAIN, GPT_SMALL } from './helpers/catalog-pricing';
import * as assert from 'node:assert/strict';
import { validateModel } from '../src/model-registry';
import { installedCatalogModelIds, replaceInstalledModelFacts } from '../src/model-facts';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import type { ProviderConfig } from '../src/types';

function cfg(overrides: Partial<ProviderConfig>): ProviderConfig {
  return { provider: 'openai', apiKey: 'k', baseUrl: '', model: 'm', ...overrides } as ProviderConfig;
}

describe('validateModel — catalog allowlist', () => {
  before(() => {
    installBakedCatalogForCoreTests();
  });

  it('accepts a catalog-listed id', async () => {
    const res = await validateModel(cfg({}), GPT_MAIN);
    assert.equal(res.valid, true);
    assert.deepEqual(res.available, installedCatalogModelIds());
    assert.equal(res.errorKind, 'none');
  });

  it('rejects an id that is not in the catalog', async () => {
    const res = await validateModel(cfg({}), 'totally-unknown-zzz');
    assert.equal(res.valid, false);
    assert.equal(res.suggestion, undefined);
    assert.match(res.reason ?? '', /not in the published catalog/);
  });

  it('rejects an empty/whitespace model name', async () => {
    const res = await validateModel(cfg({}), '   ');
    assert.equal(res.valid, false);
    assert.equal(res.reason, 'Model name cannot be empty');
    assert.equal(res.suggestion, undefined);
  });

  it('trims surrounding whitespace before matching', async () => {
    const res = await validateModel(cfg({}), `  ${GPT_SMALL}  `);
    assert.equal(res.valid, true);
  });

  it('matches case-insensitively against lowercase catalog keys', async () => {
    const res = await validateModel(cfg({}), GPT_MAIN.toUpperCase());
    assert.equal(res.valid, true);
  });

  it('resolves family aliases before catalog lookup', async () => {
    const res = await validateModel(cfg({ provider: 'anthropic' }), 'opus');
    assert.equal(res.valid, true);
  });

  it('caches a successful validation (stable available list)', async () => {
    const config = cfg({ model: GPT_MAIN });
    const r1 = await validateModel(config, GPT_MAIN);
    const r2 = await validateModel(config, GPT_MAIN);
    assert.equal(r1.valid, true);
    assert.equal(r2.valid, true);
    assert.deepEqual(r1.available, r2.available);
  });

  it('when the catalog is empty every id is rejected', async () => {
    replaceInstalledModelFacts({});
    const res = await validateModel(cfg({}), GPT_MAIN);
    assert.equal(res.valid, false);
    assert.deepEqual(res.available, []);
  });
});