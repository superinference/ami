import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { catalogFactFromRow, capabilitiesFromCatalogRow } from '../src/catalog-fact-from-row';

describe('catalogFactFromRow', () => {
  it('maps a reasoning row to capabilities and pricing', () => {
    const fact = catalogFactFromRow({
      supports_reasoning: true,
      supports_adaptive_thinking: true,
      default_reasoning_effort: 'minimal',
      max_input_tokens: 200_000,
      max_output_tokens: 8192,
      input_cost_per_token: 3e-6,
      output_cost_per_token: 1.5e-5,
      litellm_provider: 'anthropic',
    });
    assert.equal(fact.provider, 'anthropic');
    assert.equal(fact.contextWindow, 200_000);
    assert.equal(fact.capabilities?.defaultThinkingLevel, 'low');
    assert.equal(fact.capabilities?.supportsAdaptiveThinking, true);
    assert.ok(fact.inputPerMillion !== undefined && fact.outputPerMillion !== undefined);
  });

  it('returns no capabilities when the row only has pricing', () => {
    assert.equal(capabilitiesFromCatalogRow({ input_cost_per_token: 1e-6 }, undefined), undefined);
  });
});