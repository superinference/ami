import { describe, it, before, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';

import { formatTokenCount } from '../src/token-format';
import { replaceInstalledModelFacts } from '../src/model-facts';
import {
  getModelSwitchWarning,
  getModelCapabilities,
  resolveThinkingBudget,
  getModelMaxOutputTokens,
  clearDynamicCapabilities,
} from '../src/model-capabilities';

// ---------------------------------------------------------------------------
// U051 — gap: "human readable token counts in user facing warnings"
// (references/claude/.../utils/format.ts). getModelSwitchWarning must render
// token/window figures via the canonical compact formatter, not raw integers.
// ---------------------------------------------------------------------------

describe('U051: formatTokenCount (canonical compact token formatter)', () => {
  it('renders compact notation with a fixed decimal and lowercase units', () => {
    assert.equal(formatTokenCount(900), '900');
    assert.equal(formatTokenCount(1_321), '1.3k');
    assert.equal(formatTokenCount(70_000), '70.0k');
    assert.equal(formatTokenCount(1_000_000), '1.0M');
    assert.equal(formatTokenCount(2_500_000_000), '2.5b');
  });

  it('degrades non-finite counts to "0" so a user never sees NaN/Infinity', () => {
    assert.equal(formatTokenCount(NaN), '0');
    assert.equal(formatTokenCount(Infinity), '0');
    assert.equal(formatTokenCount(-Infinity), '0');
  });
});

describe('U051: getModelSwitchWarning uses human-readable compact counts', () => {
  before(() => {
    replaceInstalledModelFacts({
      'claude-opus-4': { contextWindow: 200_000 },
      'deepseek-chat': { contextWindow: 64_000 },
    });
  });

  it('formats the critical warning figures compactly', () => {
    // opus-4 window 200k → deepseek-chat window 64k; 100k tokens exceed target.
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', 100_000);
    assert.ok(warning);
    assert.ok(warning.startsWith('Critical'));
    assert.ok(warning.includes(`${formatTokenCount(100_000)} tokens`)); // "100.0k tokens"
    assert.ok(warning.includes(formatTokenCount(64_000)));              // "64.0k"
    // No raw integer leaks into the user-facing string.
    assert.ok(!/\b100000\b/.test(warning));
    assert.ok(!/\b64000\b/.test(warning));
  });

  it('formats the near-limit warning figures compactly', () => {
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', 60_000);
    assert.ok(warning);
    assert.ok(warning.startsWith('Warning'));
    assert.ok(warning.includes(formatTokenCount(60_000)));
    assert.ok(!/\b60000\b/.test(warning));
  });

  it('formats the informational note figures compactly', () => {
    const warning = getModelSwitchWarning('claude-opus-4', 'deepseek-chat', 10_000);
    assert.ok(warning);
    assert.ok(warning.startsWith('Note'));
    assert.ok(warning.includes(formatTokenCount(64_000)));   // target window
    assert.ok(warning.includes(formatTokenCount(200_000)));  // current window
    assert.ok(!/\b200000\b/.test(warning));
  });
});

// ---------------------------------------------------------------------------
// U051 — gap: "thinking budget tied to the model's actual output cap"
// (references/claude/.../utils/context.ts getMaxThinkingTokensForModel).
// claudeReasoningCapabilities must derive maxThinkingBudget from the model's
// real output ceiling (upperLimit - 1) instead of a flat 128k for every
// Opus/Sonnet model.
// ---------------------------------------------------------------------------

describe('U051: thinking budget is tied to the model output ceiling', () => {
  beforeEach(() => {
    clearDynamicCapabilities();
    replaceInstalledModelFacts({
      'claude-opus-4': {
        maxOutputTokens: 32_000,
        capabilities: {
          reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: false,
          requiresTemperatureOne: true, temperatureMustBeUnset: false, maxThinkingBudget: 31_999,
          maxOutputTokens: 32_000,
        },
      },
      'claude-opus-4-6': {
        maxOutputTokens: 128_000,
        capabilities: {
          reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: true,
          requiresTemperatureOne: true, temperatureMustBeUnset: false, maxThinkingBudget: 127_999,
          maxOutputTokens: 128_000,
        },
      },
    });
  });

  it('uses the installed thinking budget and output ceiling', () => {
    const small = getModelCapabilities('claude-opus-4');
    assert.equal(getModelMaxOutputTokens('claude-opus-4').upperLimit, 32_000);
    assert.equal(small?.maxThinkingBudget, 31_999);
    const large = getModelCapabilities('claude-opus-4-6');
    assert.equal(large?.maxThinkingBudget, getModelMaxOutputTokens('claude-opus-4-6').upperLimit - 1);
  });

  it('propagates the installed ceiling through resolveThinkingBudget("max")', () => {
    const small = resolveThinkingBudget('max', 'claude-opus-4');
    const big = resolveThinkingBudget('max', 'claude-opus-4-6');
    assert.equal(small, 31_999 - 8192);
    assert.equal(big, 127_999 - 8192);
    assert.ok(small < big);
  });
});
