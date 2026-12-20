/**
 * U051 (w76) — model-capabilities parity additions:
 *  - getModelSwitchWarning: actionable `/compact` remediation command in the
 *    Critical/Warning branches (parity with references/claude .../components/TokenWarning.tsx:169).
 *  - getAvailableContextUpgrade: forward larger-context-variant descriptor
 *    {alias,name,multiplier} (parity with references/claude .../utils/model/contextWindowUpgradeCheck.ts:L9-L47).
 *  - deriveMaxThinkingBudget: a completion cap learned from a live /models payload
 *    (warmed from the on-disk cache) bounds the thinking budget, not just output
 *    (parity with the reference's getMaxThinkingTokensForModel deriving from the live cap).
 *  - lookupOutputTokenRange: longest-key-first specificity ordering so a newer minor
 *    version is not shadowed by a shorter family key regardless of table order
 *    (parity with sortForMatching, .../utils/model/modelCapabilities.ts:L53-L58).
 */
import { describe, it, afterEach, before } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { getAvailableContextUpgrade, getModelCapabilities, getModelMaxOutputTokens, clearDynamicCapabilities, writeModelCapabilitiesCache } from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

// ---------------------------------------------------------------------------
// gap: actionable /compact remediation in getModelSwitchWarning
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// gap: getAvailableContextUpgrade — forward larger-context descriptor + multiplier
// ---------------------------------------------------------------------------
describe('U051(w76): getAvailableContextUpgrade', () => {
  before(() => {
    replaceInstalledModelFacts({
      'claude-opus-4-8': { contextWindow: 200_000, successor: 'claude-opus-next' },
      'claude-opus-next': { contextWindow: 1_000_000 },
      'claude-sonnet-4': { contextWindow: 200_000, successor: 'claude-sonnet-4-6' },
      'claude-sonnet-4-6': { contextWindow: 1_000_000 },
    });
  });

  it('returns the published successor and a multiplier from the windows', () => {
    const up = getAvailableContextUpgrade('claude-opus-4-8');
    assert.deepEqual(up, { alias: 'claude-opus-next', name: 'claude-opus-next', multiplier: 5 });
    assert.equal(getAvailableContextUpgrade('claude-sonnet-4', 500_000)?.multiplier, 2);
    assert.equal(getAvailableContextUpgrade('claude-sonnet-4', 900_000)?.multiplier, 2);
  });

  it('returns null when already on a >=1M window or the row has no successor', () => {
    assert.equal(getAvailableContextUpgrade('claude-opus-4-8', 1_000_000), null);
    assert.equal(getAvailableContextUpgrade('claude-haiku-4-5'), null);
    assert.equal(getAvailableContextUpgrade('gpt-4o'), null);
    assert.equal(getAvailableContextUpgrade(''), null);
    assert.equal(getAvailableContextUpgrade(undefined), null);
    assert.equal(getAvailableContextUpgrade(null), null);
  });
});

// ---------------------------------------------------------------------------
// gap: a live/cached output cap bounds the thinking budget (not just output)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// gap: output-cap lookup is longest-key-first (structural specificity)
// ---------------------------------------------------------------------------
describe('U051(w76): output-cap lookup prefers the most specific id', () => {
  it('resolves a dated id to that model and not to a different one', () => {
    replaceInstalledModelFacts({
      'claude-opus-4-8': { maxOutputTokens: 128_000 },
      'claude-opus-4': { maxOutputTokens: 32_000 },
      'claude-3-5-sonnet': { maxOutputTokens: 8_192 },
    });
    assert.equal(getModelMaxOutputTokens('claude-opus-4-8').upperLimit, 128_000);
    assert.equal(getModelMaxOutputTokens('claude-opus-4').upperLimit, 32_000);
    assert.equal(getModelMaxOutputTokens('claude-3-5-sonnet-20241022').upperLimit, 8_192);
  });
});
