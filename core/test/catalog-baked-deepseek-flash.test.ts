/**
 * End-to-end: committed catalog row → installed facts → capabilities, pricing, cost.
 */
import { before, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { CostTracker } from '../src/cost-tracker';
import { getContextWindow, getModelCapabilities, getModelMaxOutputTokens } from '../src/model-capabilities';
import {
  catalogInputPerMillion,
  catalogMillionBlendedCost,
  catalogOutputPerMillion,
  installBakedCatalogForCoreTests,
} from './helpers/catalog-pricing';

const MODEL = 'deepseek-flash';

before(() => installBakedCatalogForCoreTests());

describe('baked catalog — deepseek-flash', () => {
  it('installs context, output cap, reasoning default, and per-million pricing', () => {
    assert.equal(getContextWindow(MODEL), 1_000_000);
    assert.equal(getModelMaxOutputTokens(MODEL).upperLimit, 393_216);
    const caps = getModelCapabilities(MODEL);
    assert.ok(caps?.reasoning);
    assert.equal(caps?.defaultThinkingLevel, 'medium');
    assert.equal(catalogInputPerMillion(MODEL), 0.3);
    assert.equal(catalogOutputPerMillion(MODEL), 1.2);
  });

  it('CostTracker charges catalog input + output rates', () => {
    const tracker = new CostTracker(MODEL);
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 1_000_000 });
    const expected = catalogMillionBlendedCost(MODEL);
    assert.ok(Math.abs(tracker.getStats().totalCost - expected) < 0.01);
  });
});