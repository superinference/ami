/**
 * POV: core/core/src/cost-tracker.ts
 *
 * Behavioral regression matrix (round 3) for the cost-tracking surface:
 *   - estimateUsageCost component pricing (input / output / cache-read / cache-create)
 *   - isPricedModel true/false + substring resolution
 *   - CostTracker accumulation across calls (single source of truth agreement)
 *   - fingerprint stability + format
 *   - CacheMissDiagnostics.recordRequest/recordResponse + CACHE_MISS_CAUSES classification
 *   - unknown model -> DEFAULT_PRICING (documented) + zero/edge inputs
 *
 * All expected values are COMPUTED by calling the real code (or by the pricing
 * ratios documented in the source), never by reading the .ts text.
 */
import { CLAUDE_MID, CLAUDE_TOP, GEMINI_FAST, GEMINI_PRO, GPT_MAIN, GPT_REASONING, GPT_SMALL, catalogCacheReadPerMillion, pricedSlashKey } from './helpers/catalog-pricing';
import { describe, it, before, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';

import {
  CostTracker,
  estimateUsageCost,
  isPricedModel,
  fingerprint,
  CacheMissDiagnostics,
  CACHE_MISS_CAUSES,
  categorizeTool,
  _resetPricingCache,
  type CacheMissCause,
  type CacheDiagRequest,
} from '../src/cost-tracker';
import {
  CACHED_PRICE_RATIO,
  DEFAULT_INPUT_PER_MILLION,
  DEFAULT_OUTPUT_PER_MILLION,
  catalogFullComponentMillion,
  catalogInputPerMillion,
  catalogMillionBlendedCost,
  catalogOutputPerMillion,
  installBakedCatalogForCoreTests,
} from './helpers/catalog-pricing';

before(() => {
  installBakedCatalogForCoreTests();
});

// Keep every test on the published catalog (no live fetch).
beforeEach(() => {
  _resetPricingCache();
});

const ZERO = { uncachedPromptTokens: 0, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 0 };

// ---------------------------------------------------------------------------
// estimateUsageCost — per-component pricing
// ---------------------------------------------------------------------------

describe('estimateUsageCost — component additivity', () => {
  it('total cost equals the sum of each component priced alone (behavioral property)', () => {
    const models = [GPT_MAIN, CLAUDE_TOP, GEMINI_PRO, 'o1', 'deepseek-r1'];
    for (const model of models) {
      // The prompt stays under every long-context step, where cost is additive.
      const u = {
        uncachedPromptTokens: 100_000,
        cachedPromptTokens: 57_000,
        cacheCreationTokens: 31_000,
        completionTokens: 99_999,
      };
      const whole = estimateUsageCost(model, u);
      const parts =
        estimateUsageCost(model, { ...ZERO, uncachedPromptTokens: u.uncachedPromptTokens }) +
        estimateUsageCost(model, { ...ZERO, cachedPromptTokens: u.cachedPromptTokens }) +
        estimateUsageCost(model, { ...ZERO, cacheCreationTokens: u.cacheCreationTokens }) +
        estimateUsageCost(model, { ...ZERO, completionTokens: u.completionTokens });
      assert.ok(Math.abs(whole - parts) < 1e-9, `${model}: whole ${whole} != parts ${parts}`);
    }
  });

  it('prices exactly from the published catalog for claude-opus-4-6', () => {
    const cost = estimateUsageCost(CLAUDE_TOP, {
      uncachedPromptTokens: 1_000_000,
      cachedPromptTokens: 1_000_000,
      cacheCreationTokens: 1_000_000,
      completionTokens: 1_000_000,
    });
    const expected = catalogFullComponentMillion(CLAUDE_TOP);
    assert.ok(Math.abs(cost - expected) < 1e-6, `expected ${expected}, got ${cost}`);
  });

  it('without published cache prices, read is 10% of input and create 125%', () => {
    const model = 'a-model-the-catalog-does-not-list';
    const inputOnly = estimateUsageCost(model, { ...ZERO, uncachedPromptTokens: 1_000_000 });
    const cachedOnly = estimateUsageCost(model, { ...ZERO, cachedPromptTokens: 1_000_000 });
    const createOnly = estimateUsageCost(model, { ...ZERO, cacheCreationTokens: 1_000_000 });
    assert.ok(Math.abs(cachedOnly - inputOnly * 0.1) < 1e-9, 'cache-read = 0.1 * input');
    assert.ok(Math.abs(createOnly - inputOnly * 1.25) < 1e-9, 'cache-create = 1.25 * input');
  });

  it('is linear in token count (scaling the inputs scales the cost)', () => {
    const base = { uncachedPromptTokens: 10_000, cachedPromptTokens: 2_000, cacheCreationTokens: 500, completionTokens: 3_000 };
    const one = estimateUsageCost('gemini-1.5-pro', base);
    const ten = estimateUsageCost('gemini-1.5-pro', {
      uncachedPromptTokens: base.uncachedPromptTokens * 10,
      cachedPromptTokens: base.cachedPromptTokens * 10,
      cacheCreationTokens: base.cacheCreationTokens * 10,
      completionTokens: base.completionTokens * 10,
    });
    assert.ok(Math.abs(ten - one * 10) < 1e-6, `expected ${one * 10}, got ${ten}`);
  });

  it('all-zero usage costs exactly $0', () => {
    for (const model of [GPT_MAIN, CLAUDE_TOP, 'unknown-xyz']) {
      assert.equal(estimateUsageCost(model, ZERO), 0);
    }
  });

  it('floors negative components to 0 (never negative, partial negatives ignored)', () => {
    const cost = estimateUsageCost(GPT_MAIN, {
      uncachedPromptTokens: -100,
      cachedPromptTokens: -5,
      cacheCreationTokens: -5,
      completionTokens: 1_000_000, // only this counts: 10/Mtok
    });
    const expected = catalogOutputPerMillion(GPT_MAIN);
    assert.ok(Math.abs(cost - expected) < 1e-6, `expected ${expected}, got ${cost}`);
  });
});

// ---------------------------------------------------------------------------
// Unknown model -> DEFAULT_PRICING [1, 3, null]
// ---------------------------------------------------------------------------

describe('estimateUsageCost — unknown model falls back to DEFAULT_PRICING', () => {
  it('prices an unknown model at input 1/Mtok, output 3/Mtok, cached 0.1/Mtok', () => {
    const cost = estimateUsageCost('totally-made-up-model-9000', {
      uncachedPromptTokens: 1_000_000,
      cachedPromptTokens: 1_000_000,
      cacheCreationTokens: 0,
      completionTokens: 1_000_000,
    });
    const expected = DEFAULT_INPUT_PER_MILLION
      + DEFAULT_INPUT_PER_MILLION * CACHED_PRICE_RATIO
      + DEFAULT_OUTPUT_PER_MILLION;
    assert.ok(Math.abs(cost - expected) < 1e-6, `expected ${expected}, got ${cost}`);
  });

  it('empty model string still resolves to DEFAULT_PRICING (non-negative, documented)', () => {
    const cost = estimateUsageCost('', { ...ZERO, uncachedPromptTokens: 1_000_000 });
    assert.ok(Math.abs(cost - DEFAULT_INPUT_PER_MILLION) < 1e-6, `expected ${DEFAULT_INPUT_PER_MILLION}, got ${cost}`);
  });

  it('catalog ids price above DEFAULT_PRICING', () => {
    const opus = estimateUsageCost(CLAUDE_TOP, { ...ZERO, uncachedPromptTokens: 1_000_000 });
    const generic = estimateUsageCost('totally-made-up-model-9000', { ...ZERO, uncachedPromptTokens: 1_000_000 });
    assert.ok(opus > generic);
    assert.ok(opus > DEFAULT_INPUT_PER_MILLION + DEFAULT_OUTPUT_PER_MILLION);
  });
});

// ---------------------------------------------------------------------------
// isPricedModel
// ---------------------------------------------------------------------------

describe('isPricedModel', () => {
  it('true for every catalog-listed id', () => {
    for (const m of [GPT_MAIN, GPT_SMALL, CLAUDE_MID, CLAUDE_TOP, GPT_REASONING, GEMINI_FAST, 'deepseek-r1']) {
      assert.equal(isPricedModel(m), true, `${m} should be priced`);
    }
  });

  it('false for ids with no catalog row', () => {
    assert.equal(isPricedModel('anthropic/claude-opus-4-latest'), false);
    assert.equal(isPricedModel('totally-unpriced-wire-id'), false);
  });

  it('true for slash-prefixed ids when the catalog lists them verbatim', () => {
    assert.equal(isPricedModel(pricedSlashKey()), true);
  });

  it('false for unknown model and empty/undefined-like inputs', () => {
    assert.equal(isPricedModel('nonexistent-model-zzz'), false);
    assert.equal(isPricedModel(''), false);
    assert.equal(isPricedModel(undefined as unknown as string), false);
  });

  it('agrees with estimateUsageCost: unpriced models get the generic default rate', () => {
    assert.equal(isPricedModel('some-random-model'), false);
    const defaultInput = estimateUsageCost('some-random-model', { ...ZERO, uncachedPromptTokens: 1_000_000 });
    assert.ok(Math.abs(defaultInput - DEFAULT_INPUT_PER_MILLION) < 1e-9, 'unpriced -> default input/Mtok');
  });
});

// ---------------------------------------------------------------------------
// CostTracker — accumulation
// ---------------------------------------------------------------------------

describe('CostTracker — accumulation across calls', () => {
  it('totalCost after N calls equals the sum of estimateUsageCost for each (single source of truth)', () => {
    const t = new CostTracker(GPT_MAIN);
    const calls = [
      { promptTokens: 1000, completionTokens: 500 },
      { promptTokens: 2000, completionTokens: 800, cachedPromptTokens: 500 },
      { promptTokens: 3000, completionTokens: 1200, cachedPromptTokens: 1000, cacheCreationTokens: 400 },
    ];
    let expectedCost = 0;
    for (const c of calls) {
      const cached = c.cachedPromptTokens ?? 0;
      const create = c.cacheCreationTokens ?? 0;
      expectedCost += estimateUsageCost(GPT_MAIN, {
        uncachedPromptTokens: c.promptTokens - cached,
        cachedPromptTokens: cached,
        cacheCreationTokens: create,
        completionTokens: c.completionTokens,
      });
      t.trackUsage(c);
    }
    const s = t.getStats();
    assert.ok(Math.abs(s.totalCost - expectedCost) < 1e-9, `cost ${s.totalCost} != ${expectedCost}`);
    assert.equal(s.promptTokens, 6000);
    assert.equal(s.completionTokens, 2500);
    assert.equal(s.totalTokens, 8500);
    assert.equal(s.requestCount, 3);
    assert.equal(s.cachedPromptTokens, 1500);
    assert.equal(s.cacheCreationTokens, 400);
    assert.equal(s.uncachedPromptTokens, 6000 - 1500);
  });

  it('cacheHitRate is cached / (cached + uncached) and 0 when no prompt tokens', () => {
    const empty = new CostTracker(GPT_MAIN);
    assert.equal(empty.getStats().cacheHitRate, 0);

    const t = new CostTracker(GPT_MAIN);
    t.trackUsage({ promptTokens: 1000, completionTokens: 0, cachedPromptTokens: 250 });
    assert.ok(Math.abs(t.getStats().cacheHitRate - 0.25) < 1e-9);
  });

  it('cachedCostSavings is positive when cache is used and 0 otherwise', () => {
    const none = new CostTracker(GPT_MAIN);
    none.trackUsage({ promptTokens: 1000, completionTokens: 0 });
    assert.equal(none.getStats().cachedCostSavings, 0);

    const some = new CostTracker(GPT_MAIN);
    some.trackUsage({ promptTokens: 1_000_000, completionTokens: 0, cachedPromptTokens: 1_000_000 });
    const input = catalogInputPerMillion(GPT_MAIN);
    const expectedSavings = input - catalogCacheReadPerMillion(GPT_MAIN);
    assert.ok(Math.abs(some.getStats().cachedCostSavings - expectedSavings) < 1e-6, `got ${some.getStats().cachedCostSavings}`);
  });

  it('tool-call categorization accumulates byCategory', () => {
    const t = new CostTracker(GPT_MAIN);
    t.trackToolCall('bash');
    t.trackToolCall('skill');
    t.trackToolCall('mcp__server__tool');
    t.trackToolCall('task');
    t.trackToolCall(''); // no-op for category, still counts
    const s = t.getStats();
    assert.equal(s.toolCallCount, 5);
    assert.equal(s.byCategory?.builtin, 1);
    assert.equal(s.byCategory?.skill, 1);
    assert.equal(s.byCategory?.mcp, 1);
    assert.equal(s.byCategory?.subagent, 1);
  });

  it('trackTurn increments turnCount; reset() zeroes everything', () => {
    const t = new CostTracker(GPT_MAIN);
    t.trackUsage({ promptTokens: 1000, completionTokens: 500, cachedPromptTokens: 100 });
    t.trackToolCall('bash');
    t.trackTurn();
    t.trackTurn();
    assert.equal(t.getStats().turnCount, 2);
    t.reset();
    const s = t.getStats();
    assert.equal(s.totalCost, 0);
    assert.equal(s.promptTokens, 0);
    assert.equal(s.requestCount, 0);
    assert.equal(s.toolCallCount, 0);
    assert.equal(s.turnCount, 0);
    assert.equal(s.cachedPromptTokens, 0);
    assert.equal(s.cacheCreationTokens, 0);
    assert.equal(s.cachedCostSavings, 0);
    assert.deepEqual(s.byCategory, {});
  });

  it('getStats returns an independent byCategory snapshot (not a live reference)', () => {
    const t = new CostTracker(GPT_MAIN);
    t.trackToolCall('bash');
    const first = t.getStats().byCategory!;
    t.trackToolCall('bash');
    assert.equal(first.builtin, 1, 'earlier snapshot must not mutate');
    assert.equal(t.getStats().byCategory?.builtin, 2);
  });
});

describe('categorizeTool', () => {
  it('maps names to the four buckets', () => {
    assert.equal(categorizeTool('mcp__srv__x'), 'mcp');
    assert.equal(categorizeTool('server:tool'), 'mcp');
    assert.equal(categorizeTool('task'), 'subagent');
    assert.equal(categorizeTool('task_run'), 'subagent');
    assert.equal(categorizeTool('workflow'), 'subagent');
    assert.equal(categorizeTool('skill'), 'skill');
    assert.equal(categorizeTool('SkillThing'), 'skill');
    assert.equal(categorizeTool('bash'), 'builtin');
    assert.equal(categorizeTool('file_edit'), 'builtin');
  });
});

// ---------------------------------------------------------------------------
// fingerprint
// ---------------------------------------------------------------------------

describe('fingerprint — stability + format', () => {
  it('is deterministic for identical input', () => {
    const a = fingerprint('hello world this is a prompt');
    const b = fingerprint('hello world this is a prompt');
    assert.equal(a, b);
  });

  it('format is "<length>:<unsigned-hash>"', () => {
    const s = 'the quick brown fox';
    const fp = fingerprint(s);
    const [len, hash] = fp.split(':');
    assert.equal(Number(len), s.length);
    assert.ok(/^\d+$/.test(hash), `hash part should be unsigned integer, got ${hash}`);
    assert.ok(Number(hash) >= 0);
  });

  it('differs for different content of the same length', () => {
    assert.notEqual(fingerprint('aaaa'), fingerprint('bbbb'));
  });

  it('encodes length even when head+tail sample collides (long strings)', () => {
    const head = 'H'.repeat(100);
    const tail = 'T'.repeat(100);
    const short = head + tail;
    const long = head + 'X'.repeat(5000) + tail;
    // Same 100-char head and tail -> same sampled hash, but lengths differ -> fp differs.
    assert.notEqual(fingerprint(short), fingerprint(long));
    assert.equal(fingerprint(short).split(':')[1], fingerprint(long).split(':')[1]);
  });

  it('handles empty string', () => {
    assert.equal(fingerprint(''), '0:0');
  });
});

// ---------------------------------------------------------------------------
// CACHE_MISS_CAUSES constant
// ---------------------------------------------------------------------------

describe('CACHE_MISS_CAUSES', () => {
  it('contains the documented causes with no duplicates', () => {
    const expected: CacheMissCause[] = [
      'tool_definitions_changed',
      'system_prompt_changed',
      'idle_past_ttl',
      'idle_past_1h_ttl',
      'thinking_mode_changed',
      'model_switched',
      'betas_changed',
      'cache_control_changed',
      'extra_body_changed',
      'effort_changed',
      'fast_mode_changed',
      'global_cache_strategy_changed',
      'first_request',
      'unknown',
    ];
    assert.deepEqual([...CACHE_MISS_CAUSES], expected);
    assert.equal(new Set(CACHE_MISS_CAUSES).size, CACHE_MISS_CAUSES.length);
  });
});

// ---------------------------------------------------------------------------
// CacheMissDiagnostics — classification
// ---------------------------------------------------------------------------

const baseReq = (): CacheDiagRequest => ({
  toolDefHash: 'tools-v1',
  systemPromptHash: 'sys-v1',
  thinkingMode: 'off',
  model: GPT_MAIN,
});

/** Establish a cache HIT baseline so `prev` is set and isFirstRequest is false. */
function primeHit(d: CacheMissDiagnostics, req = baseReq()): void {
  d.recordRequest(req);
  d.recordResponse(5, 0); // cacheReadTokens > 0 -> hit, not a miss
}

describe('CacheMissDiagnostics — cause classification', () => {
  it('first miss with no history -> first_request', () => {
    const d = new CacheMissDiagnostics();
    d.recordRequest(baseReq());
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'first_request');
    assert.equal(d.getTotalMisses(), 1);
  });

  it('cache hit records NO miss (lastCause stays null)', () => {
    const d = new CacheMissDiagnostics();
    d.recordRequest(baseReq());
    d.recordResponse(10, 0);
    assert.equal(d.getLastMissCause(), null);
    assert.equal(d.getTotalMisses(), 0);
  });

  it('model change dominates all other diffs -> model_switched', () => {
    const d = new CacheMissDiagnostics();
    primeHit(d);
    d.recordRequest({ toolDefHash: 'x', systemPromptHash: 'y', thinkingMode: 'high', model: 'claude-opus-4' });
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'model_switched');
  });

  it('idle past TTL (same model) -> idle_past_ttl, beating tool/prompt/thinking diffs', () => {
    const d = new CacheMissDiagnostics(1_000); // 1s TTL
    primeHit(d);
    d._setLastRequestTime(Date.now() - 5_000); // ~5s ago: past the 1s TTL, under the 1h bucket
    d.recordRequest({ ...baseReq(), toolDefHash: 'tools-v2' }); // pending time = now (huge elapsed)
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'idle_past_ttl');
  });

  it('tool definitions changed (same model, within TTL) -> tool_definitions_changed', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    d.recordRequest({ ...baseReq(), toolDefHash: 'tools-v2' });
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'tool_definitions_changed');
  });

  it('system prompt changed (tools same) -> system_prompt_changed', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    d.recordRequest({ ...baseReq(), systemPromptHash: 'sys-v2' });
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'system_prompt_changed');
  });

  it('thinking mode changed (tools + prompt same) -> thinking_mode_changed', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    d.recordRequest({ ...baseReq(), thinkingMode: 'high' });
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'thinking_mode_changed');
  });

  it('identical request but still a miss -> unknown', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    d.recordRequest(baseReq());
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'unknown');
  });

  it('recordResponse with no pending recordRequest is a no-op', () => {
    const d = new CacheMissDiagnostics();
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), null);
    assert.equal(d.getTotalMisses(), 0);
  });

  it('accumulates counts per cause and reports the histogram', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    // two tool-def misses
    d.recordRequest({ ...baseReq(), toolDefHash: 'a' });
    d.recordResponse(0, 0);
    d.recordRequest({ ...baseReq(), toolDefHash: 'b' });
    d.recordResponse(0, 0);
    // one unknown miss (identical to prev 'b')
    d.recordRequest({ ...baseReq(), toolDefHash: 'b' });
    d.recordResponse(0, 0);
    const hist = d.getCacheMissCauses();
    assert.equal(hist.get('tool_definitions_changed'), 2);
    assert.equal(hist.get('unknown'), 1);
    assert.equal(d.getTotalMisses(), 3);
    // returned map is a copy — mutating it must not affect the tracker
    hist.set('unknown', 99);
    assert.equal(d.getCacheMissCauses().get('unknown'), 1);
  });

  it('reset() clears history back to first-request behavior', () => {
    const d = new CacheMissDiagnostics();
    primeHit(d);
    d.recordRequest({ ...baseReq(), model: 'o1' });
    d.recordResponse(0, 0);
    assert.equal(d.getTotalMisses(), 1);
    d.reset();
    assert.equal(d.getTotalMisses(), 0);
    assert.equal(d.getLastMissCause(), null);
    // after reset, the next miss is treated as the first again
    d.recordRequest(baseReq());
    d.recordResponse(0, 0);
    assert.equal(d.getLastMissCause(), 'first_request');
  });

  it('every recorded cause is a member of CACHE_MISS_CAUSES', () => {
    const d = new CacheMissDiagnostics(60 * 60 * 1000);
    primeHit(d);
    d.recordRequest({ ...baseReq(), systemPromptHash: 'changed' });
    d.recordResponse(0, 0);
    const cause = d.getLastMissCause();
    assert.ok(cause && (CACHE_MISS_CAUSES as readonly string[]).includes(cause));
  });
});
