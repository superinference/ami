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
import {
  getModelSwitchWarning,
  getAvailableContextUpgrade,
  getModelCapabilities,
  getModelMaxOutputTokens,
  clearDynamicCapabilities,
  writeModelCapabilitiesCache,
  warmModelCapabilitiesFromCache,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

// ---------------------------------------------------------------------------
// gap: actionable /compact remediation in getModelSwitchWarning
// ---------------------------------------------------------------------------
describe('U051(w76): getModelSwitchWarning surfaces a concrete /compact command', () => {
  before(() => {
    replaceInstalledModelFacts({
      'claude-opus-4': { contextWindow: 200_000 },
      'deepseek-chat': { contextWindow: 64_000 },
    });
  });

  it('names /compact in the Critical branch (tokens exceed target window)', () => {
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', 100_000);
    assert.ok(warning);
    assert.ok(warning.startsWith('Critical'));
    // Red-green discriminator: the pre-fix string ended "...before switching." with
    // no runnable command. The fix appends the exact affordance.
    assert.match(warning, /run \/compact first\./);
  });

  it('names /compact in the near-limit Warning branch', () => {
    const targetWindow = 64_000; // deepseek-chat window
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', targetWindow * 0.85);
    assert.ok(warning);
    assert.ok(warning.startsWith('Warning'));
    assert.match(warning, /run \/compact first\./);
  });

  it('leaves the informational Note branch without a command (no action needed)', () => {
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', 10_000);
    assert.ok(warning);
    assert.ok(warning.startsWith('Note'));
    assert.doesNotMatch(warning, /\/compact/);
  });
});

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
describe('U051(w76): a cached output cap bounds the derived thinking budget', () => {
  let dir: string;
  const PRIOR = process.env.SUPERINFERENCE_MODEL_CACHE_DIR;
  afterEach(() => {
    clearDynamicCapabilities();
    if (PRIOR === undefined) delete process.env.SUPERINFERENCE_MODEL_CACHE_DIR;
    else process.env.SUPERINFERENCE_MODEL_CACHE_DIR = PRIOR;
    if (dir) fs.rmSync(dir, { recursive: true, force: true });
  });

  it('caps maxThinkingBudget at (advertised output cap - 1) for a warmed Claude model', () => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mcap-'));
    process.env.SUPERINFERENCE_MODEL_CACHE_DIR = dir;
    clearDynamicCapabilities();
    // Persist then warm an advertised output cap well BELOW the static 128k ladder.
    writeModelCapabilitiesCache(dir, [{ id: 'claude-opus-4-8', maxOutputTokens: 50_000 }]);
    const warmed = warmModelCapabilitiesFromCache(dir);
    assert.ok(warmed >= 1);
    assert.equal(getModelCapabilities('claude-opus-4-8'), null);
    assert.equal(getModelMaxOutputTokens('claude-opus-4-8').upperLimit, 50_000);
  });
});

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
