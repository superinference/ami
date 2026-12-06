import { describe, it, before, beforeEach } from 'node:test';
import { CLAUDE_MID, CLAUDE_TOP, GEMINI_FAST, GPT_MAIN, GPT_SMALL } from './helpers/catalog-pricing';
import * as assert from 'node:assert/strict';

import { CostTracker, categorizeTool, estimateUsageCost, isPricedModel, _resetPricingCache, _fetchPricing } from '../src/cost-tracker';
import {
  catalogCacheReadPerMillion,
  catalogInputPerMillion,
  catalogMillionBlendedCost,
  catalogInputPlusCacheWriteMillion,
  DEFAULT_INPUT_PER_MILLION,
  DEFAULT_OUTPUT_PER_MILLION,
  installBakedCatalogForCoreTests,
} from './helpers/catalog-pricing';

before(() => {
  installBakedCatalogForCoreTests();
});

// Ensure each test group uses the fallback table (no live fetch interference)
beforeEach(() => {
  _resetPricingCache();
});

const millionTokenCost = catalogMillionBlendedCost;

describe('estimateUsageCost (shared pure pricing — live + reader)', () => {
  it('prices uncached/cached/cache-creation/output from the same table as trackUsage', () => {
    _resetPricingCache();
    const expected = millionTokenCost(GPT_MAIN);
    const cost = estimateUsageCost(GPT_MAIN, {
      uncachedPromptTokens: 1_000_000, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 1_000_000,
    });
    assert.ok(Math.abs(cost - expected) < 1e-6, `expected ~${expected}, got ${cost}`);
    // A live CostTracker.trackUsage on the same inputs must agree (single source of truth).
    const t = new CostTracker(GPT_MAIN);
    t.trackUsage({ promptTokens: 1_000_000, completionTokens: 1_000_000 });
    assert.ok(Math.abs(t.getStats().totalCost - cost) < 1e-6, 'tracker and pure fn agree');
  });
  it('floors negative token counts to 0 (never negative cost)', () => {
    _resetPricingCache();
    const cost = estimateUsageCost(GPT_MAIN, {
      uncachedPromptTokens: -100, cachedPromptTokens: -1, cacheCreationTokens: -1, completionTokens: -1,
    });
    assert.equal(cost, 0);
  });
});

describe('isPricedModel (pricing-coverage detection)', () => {
  it('true for catalog models, false for unknown + empty', () => {
    _resetPricingCache();
    assert.equal(isPricedModel(GPT_MAIN), true);
    assert.equal(isPricedModel(CLAUDE_TOP), true);
    assert.equal(isPricedModel('totally-unknown-xyz'), false);
    assert.equal(isPricedModel(''), false);
  });
});

// ---------------------------------------------------------------------------
// CostTracker — basic tracking
// ---------------------------------------------------------------------------
describe('CostTracker', () => {
  it('trackUsage() accumulates prompt and completion tokens', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 100, completionTokens: 50 });

    const stats = tracker.getStats();
    assert.equal(stats.promptTokens, 100);
    assert.equal(stats.completionTokens, 50);
    assert.equal(stats.totalTokens, 150);
    assert.equal(stats.requestCount, 1);
  });

  it('multiple trackUsage() calls accumulate correctly', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 100, completionTokens: 50 });
    tracker.trackUsage({ promptTokens: 200, completionTokens: 100 });
    tracker.trackUsage({ promptTokens: 300, completionTokens: 150 });

    const stats = tracker.getStats();
    assert.equal(stats.promptTokens, 600);
    assert.equal(stats.completionTokens, 300);
    assert.equal(stats.totalTokens, 900);
    assert.equal(stats.requestCount, 3);
  });

  it('trackToolCall() increments tool call count', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackToolCall();
    tracker.trackToolCall();
    tracker.trackToolCall();

    assert.equal(tracker.getStats().toolCallCount, 3);
  });

  it('trackTurn() increments turn count', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackTurn();
    tracker.trackTurn();

    assert.equal(tracker.getStats().turnCount, 2);
  });

  it('getStats() returns all accumulated stats', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 1000, completionTokens: 500 });
    tracker.trackToolCall();
    tracker.trackToolCall();
    tracker.trackTurn();

    const stats = tracker.getStats();
    assert.equal(stats.promptTokens, 1000);
    assert.equal(stats.completionTokens, 500);
    assert.equal(stats.totalTokens, 1500);
    assert.equal(stats.requestCount, 1);
    assert.equal(stats.toolCallCount, 2);
    assert.equal(stats.turnCount, 1);
    assert.ok(stats.totalCost > 0);
  });

  it('getStats() returns a defensive copy', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 100, completionTokens: 50 });

    const stats1 = tracker.getStats();
    stats1.promptTokens = 999999;
    stats1.completionTokens = 999999;
    stats1.totalCost = 999999;

    // Internal state should be unaffected
    const stats2 = tracker.getStats();
    assert.equal(stats2.promptTokens, 100);
    assert.equal(stats2.completionTokens, 50);
  });

  it('reset() clears everything', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 500, completionTokens: 200 });
    tracker.trackToolCall();
    tracker.trackTurn();

    tracker.reset();

    const stats = tracker.getStats();
    assert.equal(stats.promptTokens, 0);
    assert.equal(stats.completionTokens, 0);
    assert.equal(stats.totalTokens, 0);
    assert.equal(stats.totalCost, 0);
    assert.equal(stats.requestCount, 0);
    assert.equal(stats.toolCallCount, 0);
    assert.equal(stats.turnCount, 0);
  });

  it('zero-usage tracking (no calls made)', () => {
    const tracker = new CostTracker(GPT_MAIN);
    const stats = tracker.getStats();

    assert.equal(stats.promptTokens, 0);
    assert.equal(stats.completionTokens, 0);
    assert.equal(stats.totalTokens, 0);
    assert.equal(stats.totalCost, 0);
    assert.equal(stats.requestCount, 0);
    assert.equal(stats.toolCallCount, 0);
    assert.equal(stats.turnCount, 0);
  });
});

// ---------------------------------------------------------------------------
// CostTracker — cost estimation (fallback pricing)
// ---------------------------------------------------------------------------
describe('CostTracker cost estimation', () => {
  function costFor(model: string, prompt: number, completion: number): number {
    const tracker = new CostTracker(model);
    tracker.trackUsage({ promptTokens: prompt, completionTokens: completion });
    return tracker.getStats().totalCost;
  }

  it('gpt-4o pricing follows the published catalog', () => {
    const cost = costFor(GPT_MAIN, 1_000_000, 1_000_000);
    assert.equal(cost, millionTokenCost(GPT_MAIN));
  });

  it('gpt-4o-mini pricing follows the published catalog', () => {
    const cost = costFor(GPT_SMALL, 1_000_000, 1_000_000);
    assert.equal(cost, millionTokenCost(GPT_SMALL));
  });

  it('gemini-2.0-flash pricing follows the published catalog', () => {
    const cost = costFor(GEMINI_FAST, 1_000_000, 1_000_000);
    assert.equal(cost, millionTokenCost(GEMINI_FAST));
  });

  it('claude-sonnet-4-6 pricing follows the published catalog', () => {
    const cost = costFor(CLAUDE_MID, 1_000_000, 1_000_000);
    assert.equal(cost, millionTokenCost(CLAUDE_MID));
  });

  it('unknown model uses DEFAULT_PRICING', () => {
    const cost = costFor('totally-unknown-model', 1_000_000, 1_000_000);
    assert.equal(cost, DEFAULT_INPUT_PER_MILLION + DEFAULT_OUTPUT_PER_MILLION);
  });

  it('small token counts produce proportional costs', () => {
    const cost = costFor(GPT_MAIN, 1000, 0);
    const expected = catalogInputPerMillion(GPT_MAIN) / 1_000_000 * 1000;
    assert.ok(Math.abs(cost - expected) < 1e-10);
  });

  it('cost accumulates across multiple trackUsage calls', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 500_000, completionTokens: 500_000 });
    tracker.trackUsage({ promptTokens: 500_000, completionTokens: 500_000 });

    const stats = tracker.getStats();
    assert.ok(Math.abs(stats.totalCost - millionTokenCost(GPT_MAIN)) < 1e-10);
  });
});

// ---------------------------------------------------------------------------
// Prompt caching cost tracking
// ---------------------------------------------------------------------------

describe('CostTracker – prompt caching', () => {
  it('tracks cached prompt tokens and calculates savings', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({
      promptTokens: 1_000_000,
      completionTokens: 100_000,
      cachedPromptTokens: 500_000,
    });

    const stats = tracker.getStats();
    assert.equal(stats.cachedPromptTokens, 500_000);
    assert.equal(stats.uncachedPromptTokens, 500_000);
    assert.ok(stats.cacheHitRate > 0);
    assert.ok(stats.cachedCostSavings > 0);

    assert.ok(Math.abs(stats.cacheHitRate - 0.5) < 1e-10);
    // The saving is half a million tokens at (input - cache read) as published.
    const perToken = (catalogInputPerMillion(GPT_MAIN) - catalogCacheReadPerMillion(GPT_MAIN)) / 1_000_000;
    assert.ok(Math.abs(stats.cachedCostSavings - 500_000 * perToken) < 1e-6);
  });

  it('reports 0 cache hit rate when no prompt tokens', () => {
    const tracker = new CostTracker(GPT_MAIN);
    const stats = tracker.getStats();
    assert.equal(stats.cacheHitRate, 0);
    assert.equal(stats.cachedPromptTokens, 0);
    assert.equal(stats.uncachedPromptTokens, 0);
  });

  it('accumulates cache stats across multiple calls', () => {
    const tracker = new CostTracker('claude-sonnet-4');
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 0, cachedPromptTokens: 800_000 });
    tracker.trackUsage({ promptTokens: 500_000, completionTokens: 0, cachedPromptTokens: 200_000 });

    const stats = tracker.getStats();
    assert.equal(stats.cachedPromptTokens, 1_000_000);
    assert.equal(stats.uncachedPromptTokens, 500_000);
    assert.ok(Math.abs(stats.cacheHitRate - 2 / 3) < 1e-6);
    assert.ok(stats.cachedCostSavings > 0);
  });

  it('handles zero cachedPromptTokens gracefully', () => {
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 0, cachedPromptTokens: 0 });

    const stats = tracker.getStats();
    assert.equal(stats.cachedPromptTokens, 0);
    assert.equal(stats.cachedCostSavings, 0);
    assert.equal(stats.uncachedPromptTokens, 1_000_000);
  });
});

describe('CostTracker – cache-write (cache_creation) pricing', () => {
  const SONNET = CLAUDE_MID;

  it('prices cache_creation tokens at 1.25x the input rate, additive to input', () => {
    const tracker = new CostTracker(SONNET);
    tracker.trackUsage({
      promptTokens: 1_000_000,
      completionTokens: 0,
      cacheCreationTokens: 1_000_000,
    });

    const stats = tracker.getStats();
    assert.equal(stats.cacheCreationTokens, 1_000_000);
    const expected = catalogInputPlusCacheWriteMillion(SONNET);
    assert.ok(
      Math.abs(stats.totalCost - expected) < 1e-6,
      `expected $${expected}, got $${stats.totalCost}`,
    );
  });

  it('defaults cache_creation to 0 and leaves cost unchanged when absent', () => {
    const tracker = new CostTracker(SONNET);
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 0 });

    const stats = tracker.getStats();
    assert.equal(stats.cacheCreationTokens, 0);
    const expected = catalogInputPerMillion(SONNET);
    assert.ok(Math.abs(stats.totalCost - expected) < 1e-6, `expected $${expected} input-only, got $${stats.totalCost}`);
  });

  it('accumulates and resets cache_creation tokens', () => {
    const tracker = new CostTracker(SONNET);
    tracker.trackUsage({ promptTokens: 0, completionTokens: 0, cacheCreationTokens: 400_000 });
    tracker.trackUsage({ promptTokens: 0, completionTokens: 0, cacheCreationTokens: 600_000 });
    assert.equal(tracker.getStats().cacheCreationTokens, 1_000_000);

    tracker.reset();
    assert.equal(tracker.getStats().cacheCreationTokens, 0);
    assert.equal(tracker.getStats().totalCost, 0);
  });
});

// ---------------------------------------------------------------------------
// Live pricing fetch
// ---------------------------------------------------------------------------

describe('CostTracker – live pricing', () => {
  it('fetches pricing from Vercel AI Gateway without error', async () => {
    _resetPricingCache();
    await _fetchPricing();
    // After fetch, creating a tracker for a known model should produce non-zero cost
    const tracker = new CostTracker(GPT_MAIN);
    tracker.trackUsage({ promptTokens: 1_000_000, completionTokens: 1_000_000 });
    const stats = tracker.getStats();
    assert.ok(stats.totalCost > 0, 'live pricing should produce a positive cost');
  });
});

describe('per-category tool usage breakdown', () => {
  it('categorizeTool classifies mcp / subagent / skill / builtin', () => {
    assert.equal(categorizeTool('mcp__github__create_issue'), 'mcp');
    assert.equal(categorizeTool('github:create_issue'), 'mcp');
    assert.equal(categorizeTool('task'), 'subagent');
    assert.equal(categorizeTool('workflow'), 'subagent');
    assert.equal(categorizeTool('skill'), 'skill');
    assert.equal(categorizeTool('bash'), 'builtin');
    assert.equal(categorizeTool('file_read'), 'builtin');
  });
  it('trackToolCall accumulates getStats().byCategory', () => {
    const c = new CostTracker(GPT_MAIN);
    c.trackToolCall('bash');
    c.trackToolCall('file_read');
    c.trackToolCall('mcp__x__y');
    c.trackToolCall('task');
    const stats = c.getStats();
    assert.equal(stats.byCategory!.builtin, 2);
    assert.equal(stats.byCategory!.mcp, 1);
    assert.equal(stats.byCategory!.subagent, 1);
    assert.equal(stats.toolCallCount, 4);
  });
});
