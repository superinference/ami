import { describe, it, before, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';

import {
  clearDynamicCapabilities,
  type ThinkingLevel,
} from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';
import { replaceCatalogModelMakers } from '../src/catalog-model-maker';
import type { ModelCapabilities } from '../src/model-capabilities';
import { buildThinkingOptions } from '../src/provider';
import type { ThinkingConfig } from '../src/types';

// ---------------------------------------------------------------------------
// POV: EXHAUSTIVE guard for the #24 class (adaptive vs legacy thinking).
//
// The single invariant under test — adaptive thinking is supported IFF the
// Claude version is major>=5 OR (major==4 AND minor>=6). Pre-4.6 Opus/Sonnet
// (incl. Vertex sonnet-4-5 snapshots) MUST stay on the legacy
// { type:'enabled', budget_tokens } shape or they regress to an HTTP-400
// ("adaptive thinking is not supported on this model"). We compute every
// expectation from that first-principles rule, never guess, and drive the real
// functions on a big model-id matrix.
// ---------------------------------------------------------------------------

// The dynamic capability registry is a module-global Map consulted FIRST by
// getModelCapabilities. Nothing registers it in this suite, but clear it so a
// stray registration from another file loaded in the same process can never
// pollute these assertions.
before(() => clearDynamicCapabilities());
beforeEach(() => clearDynamicCapabilities());

const THINK_HIGH: ThinkingConfig = { enabled: true, level: 'high' };

// Helper: reach into the anthropic providerOptions block (or undefined).
function anthropicThinking(modelId: string, thinking: ThinkingConfig = THINK_HIGH): Record<string, unknown> | undefined {
  const opts = buildThinkingOptions(modelId, thinking) as {
    providerOptions?: { anthropic?: { thinking?: Record<string, unknown>; effort?: unknown } };
  };
  return opts.providerOptions?.anthropic;
}


function fact(adaptive: boolean, always = false): { capabilities: ModelCapabilities } {
  return { capabilities: {
    reasoning: true,
    defaultThinkingLevel: 'medium',
    supportsAdaptiveThinking: adaptive,
    alwaysOnThinking: always,
    requiresTemperatureOne: true,
    temperatureMustBeUnset: false,
    supportsMaxReasoningEffort: adaptive,
    maxThinkingBudget: adaptive ? 127_999 : 128_000,
  } };
}
const ADAPTIVE = ['claude-opus-4-6','claude-opus-4-7','claude-opus-4-8','claude-sonnet-4-6','claude-opus-5','claude-opus-5-5','claude-sonnet-5','claude-sonnet-5-5'];
const ALWAYS = new Set(['claude-opus-5', 'claude-sonnet-5', 'claude-opus-5-5', 'claude-sonnet-5-5']);
const LEGACY = ['claude-opus-4','claude-opus-4-1','claude-opus-4-5','claude-sonnet-4','claude-sonnet-4-5','claude-sonnet-4-5-20251022','claude-sonnet-4-20250514'];
before(() => {
  // The thinking shape follows the row's maker (catalogModelMaker), so each row names its provider.
  const facts: Record<string, { capabilities: ModelCapabilities; provider: string }> = {};
  for (const id of ADAPTIVE) facts[id] = { ...fact(true, ALWAYS.has(id)), provider: 'anthropic' };
  for (const id of LEGACY) facts[id] = { ...fact(false), provider: 'anthropic' };
  replaceInstalledModelFacts(facts);
  replaceCatalogModelMakers({ anthropic: 'anthropic' }, []);
});

describe('pov-model-caps-matrix: buildThinkingOptions emits the correct shape', () => {
  it('ADAPTIVE models emit { type:"adaptive" } + effort, no budgetTokens', () => {
    for (const id of [
      'claude-opus-4-6',
      'claude-opus-4-7',
      'claude-opus-4-8',
      'claude-sonnet-4-6',
      'claude-opus-5',
      'claude-opus-5-5',
      'claude-sonnet-5',
      'claude-sonnet-5-5',
    ]) {
      const a = anthropicThinking(id);
      assert.ok(a, `${id} should emit anthropic providerOptions`);
      assert.deepEqual(a!.thinking, { type: 'adaptive' });
      assert.equal(a!.effort, 'high'); // level 'high' maps 1:1
      assert.ok(!('budgetTokens' in (a!.thinking as Record<string, unknown>)), `${id} adaptive must not carry budgetTokens`);
    }
  });

  it('adaptive effort maps 1:1 from the thinking level, defaulting to high', () => {
    const map: Array<[ThinkingLevel, string]> = [
      ['low', 'low'],
      ['medium', 'medium'],
      ['high', 'high'],
      ['max', 'max'],
      ['off', 'high'], // 'off' is not in the effort map → default 'high'
    ];
    for (const [level, effort] of map) {
      // level 'off' still passes enabled:true here to exercise the effort default.
      const a = anthropicThinking('claude-opus-5', { enabled: true, level });
      assert.equal(a!.effort, effort, `level ${level} → effort ${effort}`);
      assert.deepEqual(a!.thinking, { type: 'adaptive' });
    }
  });

  it('PRE-4.6 Opus/Sonnet emit legacy { type:"enabled", budgetTokens } with NO effort', () => {
    for (const id of [
      'claude-opus-4',
      'claude-opus-4-1',
      'claude-opus-4-5',
      'claude-sonnet-4',
      'claude-sonnet-4-5',
      'claude-sonnet-4-5-20251022',
      'claude-sonnet-4-20250514',
      'openrouter/anthropic/claude-sonnet-4-5',
    ]) {
      const a = anthropicThinking(id);
      assert.ok(a, `${id} should emit anthropic providerOptions`);
      const thinking = a!.thinking as { type: string; budgetTokens: number };
      assert.equal(thinking.type, 'enabled', `${id} must use legacy enabled shape`);
      assert.equal(typeof thinking.budgetTokens, 'number');
      assert.ok(
        thinking.budgetTokens >= 1024 && thinking.budgetTokens <= 24000,
        `${id} budgetTokens ${thinking.budgetTokens} out of [1024,24000]`,
      );
      assert.ok(!('effort' in a!), `${id} legacy shape must NOT carry effort`);
    }
  });

  it('legacy budgetTokens is clamped into [1024, 24000] across levels', () => {
    const id = 'claude-sonnet-4-5';
    const cases: Array<[ThinkingLevel, number]> = [
      ['off', 1024], // resolveThinkingBudget 0 → max(1024, min(0,24000)) = 1024
      ['low', 4096], // 4096 within range
      ['medium', 10240], // 10240 within range
      ['high', 24000], // 32768 → clamped to 24000
      ['max', 24000], // large → clamped to 24000
    ];
    for (const [level, expected] of cases) {
      const a = anthropicThinking(id, { enabled: true, level });
      const thinking = a!.thinking as { budgetTokens: number };
      assert.equal(thinking.budgetTokens, expected, `level ${level}`);
      assert.ok(thinking.budgetTokens >= 1024 && thinking.budgetTokens <= 24000);
    }
  });

  it('explicit budgetTokens is honored then clamped', () => {
    const id = 'claude-sonnet-4-5';
    // Huge explicit budget clamps to 24000.
    assert.equal(
      (anthropicThinking(id, { enabled: true, level: 'high', budgetTokens: 999999 })!.thinking as { budgetTokens: number }).budgetTokens,
      24000,
    );
    // Tiny explicit budget floors at 1024.
    assert.equal(
      (anthropicThinking(id, { enabled: true, level: 'high', budgetTokens: 1 })!.thinking as { budgetTokens: number }).budgetTokens,
      1024,
    );
    // In-range explicit budget passes through.
    assert.equal(
      (anthropicThinking(id, { enabled: true, level: 'high', budgetTokens: 5000 })!.thinking as { budgetTokens: number }).budgetTokens,
      5000,
    );
  });

  it('NON-reasoning models emit NOTHING odd (empty object, no anthropic block)', () => {
    for (const id of [
      'claude-haiku-4-5',
      'claude-fable-5-2',
      'gpt-4o',
      'gpt-4o-mini',
      'gpt-4-turbo',
    ]) {
      const opts = buildThinkingOptions(id, THINK_HIGH);
      assert.deepEqual(opts, {}, `${id} must emit {}`);
    }
  });

  it('thinking disabled → {} for adaptive/legacy models that are NOT always-on', () => {
    // claude-sonnet-4-6 is adaptive but NOT always-on; -4-5 is legacy; the rest
    // are non-Claude. All honor "off" by emitting no thinking options.
    for (const id of ['claude-sonnet-4-6', 'claude-sonnet-4-5', 'gpt-4o', 'o3', 'gemini-2.5-pro']) {
      assert.deepEqual(buildThinkingOptions(id, { enabled: false, level: 'high' }), {});
      assert.deepEqual(buildThinkingOptions(id, undefined), {});
    }
  });

  it('thinking disabled → adaptive-low floor for an always-on model (5.x line)', () => {
    // The 5.x Claude line (alwaysOnThinking) rejects a disabled-thinking request and
    // reasons regardless, so AMI still sends a minimal adaptive config on "off".
    for (const id of ['claude-opus-5', 'claude-sonnet-5']) {
      assert.deepEqual(
        buildThinkingOptions(id, { enabled: false, level: 'high' }),
        { providerOptions: { anthropic: { thinking: { type: 'adaptive' }, effort: 'low' } } },
        `${id} must emit the adaptive-low floor`,
      );
    }
  });

  it('non-claude reasoning models NEVER emit an anthropic adaptive/enabled block', () => {
    // o3 → openai reasoningEffort; gemini-2.5-pro → google thinkingConfig.
    // Neither must ever carry an anthropic.thinking block (that would be the #24 bug
    // leaking onto the wrong provider).
    for (const id of ['o3', 'o1', 'gpt-5.6-luna', 'gemini-2.5-pro', 'gemini-3']) {
      const opts = buildThinkingOptions(id, THINK_HIGH) as {
        providerOptions?: { anthropic?: unknown };
      };
      assert.equal(opts.providerOptions?.anthropic, undefined, `${id} must not emit anthropic options`);
    }
  });

  it('every ADAPTIVE id in the matrix never produces a legacy enabled block, and vice-versa', () => {
    const adaptiveIds = ['claude-opus-4-6', 'claude-opus-4-8', 'claude-sonnet-4-6', 'claude-opus-5', 'claude-sonnet-5-5'];
    const legacyIds = ['claude-opus-4', 'claude-opus-4-5', 'claude-sonnet-4', 'claude-sonnet-4-5'];
    for (const id of adaptiveIds) {
      const t = anthropicThinking(id)!.thinking as { type: string };
      assert.equal(t.type, 'adaptive', `${id} must be adaptive`);
    }
    for (const id of legacyIds) {
      const t = anthropicThinking(id)!.thinking as { type: string };
      assert.equal(t.type, 'enabled', `${id} must be legacy enabled`);
    }
  });
});
