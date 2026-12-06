/**
 * End-to-end: committed catalog row → installed facts → capabilities, pricing, cost.
 * The model is picked from the catalog, and every expectation is that row's own data.
 */
import { before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { CostTracker } from '../src/cost-tracker';
import { getContextWindow, getModelCapabilities, getModelMaxOutputTokens } from '../src/model-capabilities';
import {
  catalogInputPerMillion,
  catalogMillionBlendedCost,
  catalogOutputPerMillion,
  factOf,
  installBakedCatalogForCoreTests,
  pickModel,
} from './helpers/catalog-pricing';

before(() => installBakedCatalogForCoreTests());

describe('baked catalog — a reasoning model from the published rows', () => {
  const model = () => pickModel('deepseek', { where: (f) => f.capabilities?.reasoning === true && !!f.maxOutputTokens });

  it('installs context, output cap, reasoning default, and per-million pricing', () => {
    const id = model();
    const fact = factOf('deepseek', id);
    assert.equal(getContextWindow(id), fact.contextWindow);
    assert.equal(getModelMaxOutputTokens(id).upperLimit, fact.maxOutputTokens);
    const caps = getModelCapabilities(id);
    assert.ok(caps?.reasoning);
    assert.equal(caps?.defaultThinkingLevel, fact.capabilities?.defaultThinkingLevel);
    assert.equal(catalogInputPerMillion(id), fact.inputPerMillion);
    assert.equal(catalogOutputPerMillion(id), fact.outputPerMillion);
  });

  it('CostTracker charges catalog input + output rates', () => {
    const id = model();
    const tracker = new CostTracker(id);
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 1_000_000 });
    assert.ok(Math.abs(tracker.getStats().totalCost - catalogMillionBlendedCost(id)) < 0.01);
  });
});
