import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';

import { replaceInstalledModelFacts } from '../src/model-facts';

const ephemeralCatalog: Record<string, object> = {};

function ensureListed(id: string, fact = {}): string {
  const key = id.toLowerCase();
  ephemeralCatalog[key] = fact;
  replaceInstalledModelFacts({ ...ephemeralCatalog });
  return id;
}

function clearEphemeralCatalog(): void {
  for (const key of Object.keys(ephemeralCatalog)) delete ephemeralCatalog[key];
  replaceInstalledModelFacts({});
}
import {
  getContextWindow,
  getModelCapabilities,
  isReasoningModel,
  resolveThinkingBudget,
  resolveTemperature,
  getProviderSamplingDefaults,
  fitOutputTokens,
  getMaxOutputTokens,
  capThinkingBudget,
  maxToolOutputChars,
  registerModelCapabilities,
  clearDynamicCapabilities,
  clampEffortLevel,
  requiresResponsesAPI,
  discoverFromModelList,
  getContextWindowOverride,
  readAdvertisedMaxOutputTokens,
  modelSupportsVision,
  supportsOneMillionContextBeta,
  DEFAULT_MAX_OUTPUT_TOKENS,
  OUTPUT_FIT_SAFETY_TOKENS,
  MIN_FITTED_OUTPUT_TOKENS,
  MIN_THINKING_BUDGET,
  type ThinkingLevel,
} from '../src/model-capabilities';

describe('catalog facts drive capabilities', () => {
  afterEach(() => {
    clearDynamicCapabilities();
    replaceInstalledModelFacts({});
  });

  it('reads a window, vision, and reasoning only from an installed fact', () => {
    replaceInstalledModelFacts({
      'claude-opus-4': {
        contextWindow: 200_000,
        maxOutputTokens: 32_000,
        capabilities: {
          reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: false,
          requiresTemperatureOne: true, temperatureMustBeUnset: false, maxThinkingBudget: 31_999,
          supportsVision: true, maxOutputTokens: 32_000,
        },
      },
      'text-only': {
        capabilities: {
          reasoning: false, defaultThinkingLevel: 'off', supportsAdaptiveThinking: false,
          requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 0,
          supportsVision: false,
        },
      },
    });
    assert.equal(getContextWindow('claude-opus-4'), 200_000);
    assert.equal(getContextWindow('unknown-model-xyz'), 128_000);
    assert.equal(modelSupportsVision('claude-opus-4'), true);
    assert.equal(modelSupportsVision('text-only'), false);
    assert.equal(modelSupportsVision(''), false);
    assert.equal(isReasoningModel('claude-opus-4'), true);
    assert.equal(isReasoningModel('text-only'), false);
    assert.equal(isReasoningModel('gpt-4o'), false);
    const caps = getModelCapabilities('claude-opus-4');
    assert.equal(caps?.maxThinkingBudget, 31_999);
    assert.equal(caps?.requiresTemperatureOne, true);
  });

  it('honors a registered capability when the catalog has no row', () => {
    registerModelCapabilities('deepseek-chat', {
      reasoning: false, defaultThinkingLevel: 'off', supportsAdaptiveThinking: false,
      requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 0,
      supportsVision: true,
    });
    assert.equal(modelSupportsVision('deepseek-chat'), true);
  });
});

// ---------------------------------------------------------------------------
// resolveThinkingBudget
// ---------------------------------------------------------------------------
describe('resolveThinkingBudget', () => {
  it('returns 0 for off', () => {
    assert.equal(resolveThinkingBudget('off'), 0);
  });

  it('returns 4096 for low', () => {
    assert.equal(resolveThinkingBudget('low'), 4096);
  });

  it('returns 10240 for medium', () => {
    assert.equal(resolveThinkingBudget('medium'), 10240);
  });

  it('returns 32768 for high', () => {
    assert.equal(resolveThinkingBudget('high'), 32768);
  });

  it('returns model-aware budget for max without modelId', () => {
    const budget = resolveThinkingBudget('max');
    assert.equal(budget, 128000 - 8192);
  });

  it('returns the installed thinking budget for max', () => {
    replaceInstalledModelFacts({
      'claude-opus-4-6': { capabilities: {
        reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: true,
        requiresTemperatureOne: true, temperatureMustBeUnset: false, maxThinkingBudget: 127_999,
      } },
    });
    assert.equal(resolveThinkingBudget('max', 'claude-opus-4-6'), 127_999 - 8192);
    replaceInstalledModelFacts({});
  });

  it('leaves room for response tokens when max', () => {
    const budget = resolveThinkingBudget('max', 'claude-opus-4-6');
    assert.ok(budget < 128000, 'budget must be less than maxOutputTokens (128000)');
    assert.ok(budget >= 1024, 'budget must be at least 1024');
  });
});

// ---------------------------------------------------------------------------
// getProviderSamplingDefaults
// ---------------------------------------------------------------------------
describe('getProviderSamplingDefaults', () => {
  it('returns an empty object (catalog/user config owns sampling)', () => {
    assert.deepEqual(getProviderSamplingDefaults('gemini-2.5-pro'), {});
    assert.deepEqual(getProviderSamplingDefaults('gpt-4o'), {});
  });
});

// ---------------------------------------------------------------------------
// resolveTemperature
// ---------------------------------------------------------------------------
describe('resolveTemperature', () => {
  // --- thinking NOT enabled ---
  describe('thinking not enabled', () => {
    it('returns configTemperature when provided', () => {
      assert.equal(resolveTemperature('gpt-4o', 0.7, undefined), 0.7);
    });

    it('returns configTemperature when thinking is { enabled: false }', () => {
      assert.equal(resolveTemperature('gpt-4o', 0.5, { enabled: false }), 0.5);
    });

    it('returns undefined when no configTemperature and no provider heuristic', () => {
      assert.equal(resolveTemperature('gemini-2.5-pro', undefined, undefined), undefined);
    });

    it('returns undefined when no configTemperature and unknown model', () => {
      assert.equal(resolveTemperature('gpt-4o', undefined, undefined), undefined);
    });
  });

  // --- thinking enabled ---
  describe('thinking enabled', () => {
    it('omits temperature when the installed fact requires it', () => {
      replaceInstalledModelFacts({
        'claude-opus-4': { capabilities: {
          reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: false,
          requiresTemperatureOne: true, temperatureMustBeUnset: false, maxThinkingBudget: 0,
        } },
        'o3': { capabilities: {
          reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: false,
          requiresTemperatureOne: false, temperatureMustBeUnset: true, maxThinkingBudget: 0,
        } },
      });
      assert.equal(resolveTemperature('claude-opus-4', 0.5, { enabled: true }), undefined);
      assert.equal(resolveTemperature('o3', 0.5, { enabled: true }), undefined);
      assert.equal(resolveTemperature('o1', 0.5, { enabled: true }), 0.5);
      replaceInstalledModelFacts({});
    });

    it('returns configTemperature for gemini thinking models', () => {
      assert.equal(resolveTemperature('gemini-2.5-pro', 0.8, { enabled: true }), 0.8);
    });

    it('returns configTemperature for deepseek reasoning models', () => {
      assert.equal(resolveTemperature('deepseek-r1', 0.6, { enabled: true }), 0.6);
    });

    it('returns configTemperature for unknown model with thinking enabled', () => {
      assert.equal(resolveTemperature('random-model', 0.3, { enabled: true }), 0.3);
    });

    it('returns undefined for non-reasoning model when configTemperature is undefined', () => {
      assert.equal(resolveTemperature('deepseek-coder', undefined, { enabled: true }), undefined);
    });

    it('returns undefined for truly unknown model with thinking enabled and no config temp', () => {
      assert.equal(resolveTemperature('totally-unknown', undefined, { enabled: true }), undefined);
    });
  });
});

describe('getMaxOutputTokens + per-model output clamp (G18)', () => {
  afterEach(() => {
    clearDynamicCapabilities();
    replaceInstalledModelFacts({});
  });

  it('returns the installed output ceiling, including a dated id of the same model', () => {
    replaceInstalledModelFacts({
      'claude-3-5-sonnet': { maxOutputTokens: 8192 },
      'claude-3-opus': { maxOutputTokens: 4096 },
    });
    assert.equal(getMaxOutputTokens('claude-3-5-sonnet'), 8192);
    assert.equal(getMaxOutputTokens('claude-3-5-sonnet-20241022'), 8192);
    assert.equal(getMaxOutputTokens('claude-3-opus'), 4096);
    assert.equal(getMaxOutputTokens('claude-3-opus-20240229'), 4096);
  });

  it('returns undefined for an unknown model (no clamp applied)', () => {
    assert.equal(getMaxOutputTokens('some-unknown-model'), undefined);
    assert.equal(getMaxOutputTokens(''), undefined);
  });

  it('honors a dynamically-registered maxOutputTokens over the table', () => {
    registerModelCapabilities('vendor-mini', {
      reasoning: false, defaultThinkingLevel: 'off', supportsAdaptiveThinking: false,
      requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 0,
      maxOutputTokens: 2_000,
    });
    assert.equal(getMaxOutputTokens('vendor-mini'), 2_000);
  });

  it('fitOutputTokens clamps the ask to the installed output cap even when the window is huge', () => {
    replaceInstalledModelFacts({
      'claude-3-5-sonnet': { maxOutputTokens: 8192 },
      'claude-3-opus': { maxOutputTokens: 4096 },
    });
    const out = fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, 200_000, 2_000, 'claude-3-5-sonnet');
    assert.equal(out, 8192);
    assert.equal(fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, 200_000, 2_000, 'claude-3-opus'), 4096);
  });

  it('without a modelId fitOutputTokens does NOT clamp to any model cap (back-compat)', () => {
    assert.equal(fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, 200_000, 2_000), 32_768);
  });

  it('the window clamp still wins when it is tighter than the model cap', () => {
    replaceInstalledModelFacts({ 'claude-3-5-sonnet': { maxOutputTokens: 8192 } });
    const out = fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, 15_000, 9_000, 'claude-3-5-sonnet');
    assert.equal(out, 15_000 - 9_000 - OUTPUT_FIT_SAFETY_TOKENS);
    assert.ok(out < 8192);
  });
});

describe('installed context windows', () => {
  afterEach(() => replaceInstalledModelFacts({}));

  it('uses the published window and does not invent a 1M beta', () => {
    replaceInstalledModelFacts({
      'claude-sonnet-4-6': { contextWindow: 1_000_000 },
      'claude-opus-4': { contextWindow: 200_000 },
    });
    assert.equal(getContextWindow('openrouter/anthropic/claude-sonnet-4-6'), 1_000_000);
    assert.equal(getContextWindow('claude-opus-4'), 200_000);
    assert.equal(getContextWindow('claude-haiku-4'), 128_000);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4-6'), true);
    assert.equal(supportsOneMillionContextBeta('claude-opus-4'), false);
  });
});

describe('output, thinking, and tool-char budgets agree', () => {
  const windows = [32_768, 128_000, 200_000, 262_144, 1_048_576];

  it('default output is 32768 and fits beside a short prompt on every listed window', () => {
    assert.equal(DEFAULT_MAX_OUTPUT_TOKENS, 32_768);
    for (const window of windows) {
      const output = fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, window, 2_000);
      assert.ok(output <= DEFAULT_MAX_OUTPUT_TOKENS, `${window}: output grew past the default`);
      assert.ok(2_000 + output + OUTPUT_FIT_SAFETY_TOKENS <= window, `${window}: output does not fit`);
      if (window >= 40_000) {
        assert.equal(output, 32_768, `${window}: a roomy window must keep the full default`);
      } else {
        assert.ok(output < 32_768, `${window}: a 32k window must not be asked for 32768 output`);
        assert.ok(output > 8_192, `${window}: fell back to the old 8192 clamp`);
      }
    }
  });

  it('does not send a 256k escalation step on a 128k window', () => {
    const output = fitOutputTokens(262_144, 128_000, 20_000);
    assert.ok(output < 262_144, `raw escalation leaked: ${output}`);
    assert.equal(output, 128_000 - 20_000 - OUTPUT_FIT_SAFETY_TOKENS);
    assert.equal(20_000 + output + OUTPUT_FIT_SAFETY_TOKENS, 128_000);
  });

  it('keeps the 65536 escalation step when the prompt is small on a 128k window', () => {
    assert.equal(fitOutputTokens(65_536, 128_000, 4_000), 65_536);
  });

  it('high thinking plus default output stays under each window', () => {
    for (const window of windows) {
      const prompt = Math.floor(window * 0.5);
      const output = fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, window, prompt);
      const thinking = capThinkingBudget(resolveThinkingBudget('high'), window, prompt, output);
      assert.ok(
        prompt + output + thinking + OUTPUT_FIT_SAFETY_TOKENS <= window,
        `${window}: prompt ${prompt} + output ${output} + thinking ${thinking} overflows`,
      );
    }
  });

  it('max thinking on a 200k window does not consume the safety margin', () => {
    const window = 200_000;
    const prompt = 150_000;
    const output = fitOutputTokens(DEFAULT_MAX_OUTPUT_TOKENS, window, prompt);
    const thinking = capThinkingBudget(resolveThinkingBudget('max', 'claude-opus-4'), window, prompt, output);
    assert.ok(thinking > 1_024);
    assert.ok(thinking < resolveThinkingBudget('max', 'claude-opus-4'));
    assert.ok(prompt + output + thinking + OUTPUT_FIT_SAFETY_TOKENS <= window);
  });

  it('turns thinking off when the window is already full', () => {
    const thinking = capThinkingBudget(32_768, 32_768, 30_000, 4_000);
    assert.equal(thinking, 0);
  });

  it('uses the defaults when a budget is missing or the window cannot hold a completion', () => {
    assert.equal(fitOutputTokens(0, 128_000, 1_000), DEFAULT_MAX_OUTPUT_TOKENS);
    assert.equal(fitOutputTokens(Number.NaN, 128_000, 1_000), DEFAULT_MAX_OUTPUT_TOKENS);
    assert.equal(fitOutputTokens(-5, 128_000, 1_000), DEFAULT_MAX_OUTPUT_TOKENS);
    assert.equal(fitOutputTokens(4_000, 0, 1_000), 4_000);
    assert.equal(fitOutputTokens(4_000, Number.NaN, 1_000), 4_000);
    assert.equal(fitOutputTokens(4_000, -1, 1_000), 4_000);
    assert.equal(fitOutputTokens(4_000, 8_000, Number.NaN), 4_000);
    assert.equal(fitOutputTokens(8_000, 2_000, 1_500), MIN_FITTED_OUTPUT_TOKENS);

    assert.equal(capThinkingBudget(0, 128_000, 1_000, 1_000), 0);
    assert.equal(capThinkingBudget(Number.NaN, 128_000, 1_000, 1_000), 0);
    assert.equal(capThinkingBudget(-1, 128_000, 1_000, 1_000), 0);
    assert.equal(capThinkingBudget(5_000.9, 0, 1_000, 1_000), 5_000);
    assert.equal(capThinkingBudget(5_000, Number.NaN, 1_000, 1_000), 5_000);
    assert.equal(capThinkingBudget(8_000, 10_000, Number.NaN, Number.NaN), 8_000);
    assert.equal(capThinkingBudget(8_000, 10_000, -5, -5), 8_000);
    // usable is 2000: below the margin, still above the 1024 floor
    assert.equal(capThinkingBudget(8_000, 10_000, 5_000, 1_976), MIN_THINKING_BUDGET);

    assert.equal(maxToolOutputChars(0), 8_000);
    assert.equal(maxToolOutputChars(-10), 8_000);
    assert.equal(maxToolOutputChars(Number.NaN), 8_000);
  });

  it('sizes one tool result from the token budget, not a fixed 8k', () => {
    const wide = maxToolOutputChars(Math.floor(200_000 * 0.8));
    const narrow = maxToolOutputChars(Math.floor(32_768 * 0.8));
    assert.ok(wide >= 400_000, `200k window should still hold a 400k file_read, got ${wide}`);
    assert.ok(narrow < 80_000, `32k window must shrink tool output, got ${narrow}`);
    assert.ok(narrow > 8_000, 'must not collapse back to an 8k tool cap');
    assert.ok(Math.ceil(narrow / 3) <= Math.floor(32_768 * 0.8));
  });
});

// ---------------------------------------------------------------------------
// GPT-6 family context windows
// ---------------------------------------------------------------------------
describe('installed windows are exact, not a family prefix', () => {
  afterEach(() => replaceInstalledModelFacts({}));

  it('returns the installed window for that id only', () => {
    replaceInstalledModelFacts({ 'gpt-6-luna': { contextWindow: 922_000 } });
    assert.equal(getContextWindow('gpt-6-luna'), 922_000);
    assert.equal(getContextWindow('gpt-6-sol'), 128_000);
  });

  it('does not let a short key claim a different model', () => {
    replaceInstalledModelFacts({ 'gpt-6': { contextWindow: 1_050_000 } });
    assert.equal(getContextWindow('gpt-6'), 1_050_000);
    assert.equal(getContextWindow('gpt-6-something-new'), 128_000);
  });
});

// ---------------------------------------------------------------------------
// Dynamic model capability registry
// ---------------------------------------------------------------------------
describe('dynamic model capability registry', () => {
  afterEach(() => {
    clearDynamicCapabilities();
  });

  it('registerModelCapabilities overrides static for a known model', () => {
    assert.equal(getModelCapabilities('gpt-4o'), null);
    registerModelCapabilities('gpt-4o', {
      reasoning: true, defaultThinkingLevel: 'low',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: false, maxThinkingBudget: 0,
    });
    const caps = getModelCapabilities('gpt-4o');
    assert.notEqual(caps, null);
    assert.equal(caps!.reasoning, true);
  });

  it('registerModelCapabilities with null explicitly marks as non-reasoning', () => {
    registerModelCapabilities('custom-model', null);
    assert.equal(getModelCapabilities('custom-model'), null);
  });

  it('clearDynamicCapabilities drops the registration and does not invent a capability', () => {
    registerModelCapabilities('o1', {
      reasoning: false, defaultThinkingLevel: 'off',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: false, maxThinkingBudget: 0,
    });
    assert.equal(getModelCapabilities('o1')!.reasoning, false);
    clearDynamicCapabilities();
    assert.equal(getModelCapabilities('o1'), null);
    assert.equal(isReasoningModel('o1'), false);
  });

  it('is case-insensitive', () => {
    registerModelCapabilities('GPT-6-Luna', null);
    assert.equal(getModelCapabilities('gpt-6-luna'), null);
  });
});

// ---------------------------------------------------------------------------
// discoverFromModelList
// ---------------------------------------------------------------------------
describe('discoverFromModelList', () => {
  afterEach(() => {
    clearDynamicCapabilities();
    clearEphemeralCatalog();
  });

  it('records a live listing without inventing reasoning', () => {
    const ids = [
      ensureListed('o4-mini-2025-04-16'),
      ensureListed('o3-2025-04-16'),
      ensureListed('gpt-6-luna'),
    ];
    const records = ids.map(id => ({ id, object: 'model' }));
    const result = discoverFromModelList(records);
    assert.ok(result.registered.includes('o4-mini-2025-04-16'));
    assert.ok(result.registered.includes('gpt-6-luna'));
    assert.equal(getModelCapabilities('o4-mini-2025-04-16'), null);
    assert.equal(isReasoningModel('gpt-6-luna'), false);
  });

  it('picks up advertised context windows from records', () => {
    const id = ensureListed('new-model-x');
    const records = [
      { id, object: 'model', max_input_tokens: 500_000 },
    ];
    discoverFromModelList(records);
    assert.equal(getContextWindow('new-model-x'), 500_000);
  });

  it('does not re-register already discovered models', () => {
    const id = ensureListed('gpt-6-luna');
    const records = [{ id, object: 'model' }];
    discoverFromModelList(records);
    registerModelCapabilities('gpt-6-luna', {
      reasoning: true, defaultThinkingLevel: 'high',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: false, maxThinkingBudget: 0,
    });
    discoverFromModelList(records);
    assert.equal(getModelCapabilities('gpt-6-luna')!.reasoning, true);
  });

  it('returns registered ids and context windows', () => {
    const a = ensureListed('test-model-a');
    const b = ensureListed('test-model-b');
    const records = [
      { id: a, object: 'model', context_length: 262144 },
      { id: b, object: 'model' },
    ];
    const result = discoverFromModelList(records);
    assert.ok(result.registered.includes('test-model-a'));
    assert.ok(result.registered.includes('test-model-b'));
    assert.equal(result.contextWindows['test-model-a'], 262144);
    assert.equal(result.contextWindows['test-model-b'], undefined);
  });

  it('handles empty records gracefully', () => {
    const result = discoverFromModelList([]);
    assert.deepEqual(result.registered, []);
    assert.deepEqual(result.contextWindows, {});
  });

  it('handles records with missing id', () => {
    const result = discoverFromModelList([{ object: 'model' }]);
    assert.deepEqual(result.registered, []);
  });

  it('does not classify date-stamped ids from a live listing', () => {
    discoverFromModelList([
      { id: ensureListed('o1-2025-12-17') },
      { id: ensureListed('o3-mini-2025-01-31') },
      { id: ensureListed('o4-mini-2025-04-16') },
    ]);
    assert.equal(isReasoningModel('o1-2025-12-17'), false);
    assert.equal(isReasoningModel('o3-mini-2025-01-31'), false);
    assert.equal(isReasoningModel('o4-mini-2025-04-16'), false);
  });

  it('does not classify gpt-4 as reasoning', () => {
    discoverFromModelList([
      { id: ensureListed('gpt-4o') },
      { id: ensureListed('chatgpt-4o-latest') },
    ]);
    assert.equal(isReasoningModel('gpt-4o'), false);
    assert.equal(isReasoningModel('chatgpt-4o-latest'), false);
  });

  it('does not classify gpt-5+ from a live listing', () => {
    discoverFromModelList([
      { id: ensureListed('gpt-5.5') },
      { id: ensureListed('gpt-6-luna') },
    ]);
    assert.equal(isReasoningModel('gpt-5.5'), false);
    assert.equal(isReasoningModel('gpt-6-luna'), false);
  });

  it('records every id in one call without inventing reasoning', () => {
    const result = discoverFromModelList([
      { id: ensureListed('o3-2025-04-16') },
      { id: ensureListed('gpt-6-luna') },
      { id: ensureListed('o4-mini-2025-04-16') },
      { id: ensureListed('gpt-4o') },
    ]);
    assert.equal(result.registered.length, 4);
    assert.equal(isReasoningModel('o3-2025-04-16'), false);
    assert.equal(isReasoningModel('gpt-6-luna'), false);
    assert.equal(isReasoningModel('gpt-4o'), false);
  });
});

// ---------------------------------------------------------------------------
// Env-var context-window override (parity: CLAUDE_CODE_MAX_CONTEXT_TOKENS)
// ---------------------------------------------------------------------------
describe('getContextWindowOverride + getContextWindow env cap', () => {
  afterEach(() => {
    delete process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS;
  });

  it('returns undefined when the env var is unset', () => {
    assert.equal(getContextWindowOverride(), undefined);
  });

  it('reads a positive integer override', () => {
    process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS = '250000';
    assert.equal(getContextWindowOverride(), 250_000);
  });

  it('ignores non-numeric, zero, and negative values', () => {
    for (const bad of ['', 'abc', '0', '-5', '  ']) {
      process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS = bad;
      assert.equal(getContextWindowOverride(), undefined, `value ${JSON.stringify(bad)} must be ignored`);
    }
  });

  it('caps the effective window below the published size', () => {
    replaceInstalledModelFacts({
      'claude-opus-4': { contextWindow: 200_000 },
      'claude-sonnet-4-6': { contextWindow: 1_000_000 },
    });
    assert.equal(getContextWindow('claude-opus-4'), 200_000);
    process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS = '50000';
    assert.equal(getContextWindow('claude-opus-4'), 50_000);
    process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS = '120000';
    assert.equal(getContextWindow('claude-sonnet-4-6'), 120_000);
    process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS = 'nope';
    assert.equal(getContextWindow('claude-opus-4'), 200_000);
    replaceInstalledModelFacts({});
  });
});

// ---------------------------------------------------------------------------
// Learning the output-token cap from the live /models payload
// ---------------------------------------------------------------------------
describe('readAdvertisedMaxOutputTokens + live output-cap discovery', () => {
  afterEach(() => {
    clearDynamicCapabilities();
    clearEphemeralCatalog();
  });

  it('reads max_tokens (Anthropic/OpenAI completion cap)', () => {
    assert.equal(readAdvertisedMaxOutputTokens({ max_tokens: 8192 }), 8192);
  });

  it('reads alternate output-cap field names', () => {
    assert.equal(readAdvertisedMaxOutputTokens({ max_output_tokens: 4096 }), 4096);
    assert.equal(readAdvertisedMaxOutputTokens({ max_completion_tokens: 16384 }), 16384);
    assert.equal(readAdvertisedMaxOutputTokens({ output_token_limit: 2048 }), 2048);
  });

  it('reads a nested model_info output cap', () => {
    assert.equal(readAdvertisedMaxOutputTokens({ model_info: { max_tokens: 1234 } }), 1234);
  });

  it('returns undefined with no positive output field', () => {
    assert.equal(readAdvertisedMaxOutputTokens({}), undefined);
    assert.equal(readAdvertisedMaxOutputTokens({ max_tokens: 0 }), undefined);
    assert.equal(readAdvertisedMaxOutputTokens({ max_tokens: -1 }), undefined);
  });

  it('discoverFromModelList registers the advertised output cap', () => {
    const id = ensureListed('vllm-served-model');
    const result = discoverFromModelList([
      { id, object: 'model', max_tokens: 5000 },
    ]);
    assert.equal(result.outputCaps['vllm-served-model'], 5000);
    assert.equal(getMaxOutputTokens('vllm-served-model'), 5000);
  });

  it('a live listing supplies an output cap the catalog did not publish', () => {
    const id = ensureListed('claude-3-5-sonnet', { contextWindow: 200_000 });
    assert.equal(getMaxOutputTokens(id), undefined);
    discoverFromModelList([
      { id, object: 'model', max_tokens: 64000 },
    ]);
    assert.equal(getMaxOutputTokens(id), 64000);
  });

  it('clearDynamicCapabilities resets discovered output caps', () => {
    const id = ensureListed('ephemeral-model');
    discoverFromModelList([{ id, max_tokens: 7000 }]);
    assert.equal(getMaxOutputTokens('ephemeral-model'), 7000);
    clearDynamicCapabilities();
    assert.equal(getMaxOutputTokens('ephemeral-model'), undefined);
  });

  it('an explicit registration still wins over a discovered cap', () => {
    const id = ensureListed('priority-model');
    discoverFromModelList([{ id, max_tokens: 3000 }]);
    registerModelCapabilities('priority-model', {
      reasoning: true, defaultThinkingLevel: 'medium',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: false, maxThinkingBudget: 0,
      maxOutputTokens: 9000,
    });
    assert.equal(getMaxOutputTokens('priority-model'), 9000);
  });

  it('a discovered cap flows into fitOutputTokens clamping', () => {
    const id = ensureListed('small-out-model');
    discoverFromModelList([{ id, max_input_tokens: 200000, max_tokens: 4096 }]);
    assert.equal(fitOutputTokens(64000, 200000, 1000, id), 4096);
  });
});

// ---------------------------------------------------------------------------
// Dynamic registry interaction with resolveTemperature
// ---------------------------------------------------------------------------
describe('dynamic registry + resolveTemperature', () => {
  afterEach(() => {
    clearDynamicCapabilities();
  });

  it('resolveTemperature returns undefined for dynamically registered reasoning model with thinking', () => {
    registerModelCapabilities('dynamic-reasoner', {
      reasoning: true, defaultThinkingLevel: 'medium',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: true, maxThinkingBudget: 0,
    });
    assert.equal(resolveTemperature('dynamic-reasoner', 0.5, { enabled: true }), undefined);
  });

  it('resolveTemperature returns configTemperature for dynamically registered non-reasoning model', () => {
    registerModelCapabilities('dynamic-chat', null);
    assert.equal(resolveTemperature('dynamic-chat', 0.7, undefined), 0.7);
  });

  it('resolveTemperature returns undefined for dynamically registered Claude-like model', () => {
    registerModelCapabilities('custom-claude', {
      reasoning: true, defaultThinkingLevel: 'medium',
      supportsAdaptiveThinking: true, requiresTemperatureOne: true,
      temperatureMustBeUnset: false, maxThinkingBudget: 128000,
    });
    assert.equal(resolveTemperature('custom-claude', 0.5, { enabled: true }), undefined);
  });
});

// ---------------------------------------------------------------------------
// Dynamic registry interaction with resolveThinkingBudget
// ---------------------------------------------------------------------------
describe('dynamic registry + resolveThinkingBudget', () => {
  afterEach(() => {
    clearDynamicCapabilities();
  });

  it('resolveThinkingBudget max uses dynamically registered maxThinkingBudget', () => {
    registerModelCapabilities('custom-thinker', {
      reasoning: true, defaultThinkingLevel: 'high',
      supportsAdaptiveThinking: false, requiresTemperatureOne: false,
      temperatureMustBeUnset: false, maxThinkingBudget: 65536,
    });
    const budget = resolveThinkingBudget('max', 'custom-thinker');
    assert.equal(budget, 65536 - 8192);
  });

  it('resolveThinkingBudget max falls back to 128000 for unknown dynamic model', () => {
    registerModelCapabilities('unknown-dynamic', null);
    const budget = resolveThinkingBudget('max', 'unknown-dynamic');
    assert.equal(budget, 128000 - 8192);
  });
});

describe('clampEffortLevel', () => {
  const LEVELS = ['off', 'low', 'medium', 'high', 'max'] as const;

  it('clamps max down to high', () => {
    assert.equal(clampEffortLevel('max', 'high'), 'high');
  });

  it('leaves low unchanged when limit is high', () => {
    assert.equal(clampEffortLevel('low', 'high'), 'low');
  });

  it('leaves high unchanged when limit equals high', () => {
    assert.equal(clampEffortLevel('high', 'high'), 'high');
  });

  it('returns requested when maxLevel is undefined', () => {
    assert.equal(clampEffortLevel('max', undefined), 'max');
  });

  it('clamps high down to off', () => {
    assert.equal(clampEffortLevel('high', 'off'), 'off');
  });

  it('leaves off unchanged when limit is max', () => {
    assert.equal(clampEffortLevel('off', 'max'), 'off');
  });

  it('returns requested for invalid maxLevel', () => {
    assert.equal(clampEffortLevel('high', 'bogus' as any), 'high');
  });

  it('handles every ThinkingLevel × ThinkingLevel combination', () => {
    const RANK: Record<string, number> = { off: 0, low: 1, medium: 2, high: 3, max: 4 };
    for (const requested of LEVELS) {
      for (const maxLevel of LEVELS) {
        const result = clampEffortLevel(requested, maxLevel);
        if (RANK[requested] <= RANK[maxLevel]) {
          assert.equal(result, requested, `clamp(${requested}, ${maxLevel}) should be ${requested}`);
        } else {
          assert.equal(result, maxLevel, `clamp(${requested}, ${maxLevel}) should be ${maxLevel}`);
        }
      }
    }
  });
});

// ---------------------------------------------------------------------------
// requiresResponsesAPI
// ---------------------------------------------------------------------------
describe('requiresResponsesAPI', () => {
  afterEach(() => replaceInstalledModelFacts({}));

  it('is true only when the catalog says the model uses the responses endpoint', () => {
    replaceInstalledModelFacts({
      'gpt-5.6-luna': { mode: 'responses', capabilities: {
        reasoning: true, defaultThinkingLevel: 'medium', supportsAdaptiveThinking: false,
        requiresTemperatureOne: false, temperatureMustBeUnset: true, maxThinkingBudget: 0,
        requiresResponsesApi: true,
      } },
    });
    assert.equal(requiresResponsesAPI('gpt-5.6-luna'), true);
    assert.equal(requiresResponsesAPI('gpt-4o'), false);
    assert.equal(requiresResponsesAPI(''), false);
  });
});

describe('supportsOneMillionContextBeta', () => {
  afterEach(() => replaceInstalledModelFacts({}));

  it('is true only when the installed window is at least 1M and the kill switch is off', () => {
    replaceInstalledModelFacts({ 'claude-sonnet-4-6': { contextWindow: 1_000_000 } });
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4-6'), true);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4'), false);
    assert.equal(supportsOneMillionContextBeta(''), false);
    assert.equal(supportsOneMillionContextBeta(undefined as unknown as string), false);
  });
});
