import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import {
  get3PModelCapabilityOverride, applyCapabilityOverrides, capThinkingBudget, maxToolOutputChars,
  clampEffortLevel, cycleThinkingLevel, modelSupportsMaxEffort, modelSupportsAdvisor,
  resolveMaxEffortLevel, getProviderSamplingDefaults, modelSwitchNeedsCompaction,
  MIN_THINKING_BUDGET, OUTPUT_FIT_SAFETY_TOKENS, THINKING_HEADROOM_MARGIN,
} from '../src/model-capabilities-get3-p-model-capability-override';
import { mergeInstalledModelFacts } from '../src/model-facts';

const KEYS = ['ANTHROPIC_BASE_URL', 'ANTHROPIC_DEFAULT_OPUS_MODEL', 'ANTHROPIC_DEFAULT_OPUS_MODEL_SUPPORTED_CAPABILITIES'];
const saved = Object.fromEntries(KEYS.map((k) => [k, process.env[k]]));
afterEach(() => {
  for (const k of KEYS) { if (saved[k] === undefined) delete process.env[k]; else process.env[k] = saved[k]; }
});
const thirdParty = (caps: string) => {
  process.env.ANTHROPIC_BASE_URL = 'http://gw';
  process.env.ANTHROPIC_DEFAULT_OPUS_MODEL = 'My-Model';
  process.env.ANTHROPIC_DEFAULT_OPUS_MODEL_SUPPORTED_CAPABILITIES = caps;
};

describe('get3PModelCapabilityOverride', () => {
  it('returns undefined without a pin, on first party, or for bad input', () => {
    assert.equal(get3PModelCapabilityOverride('', 'effort', {}), undefined);
    assert.equal(get3PModelCapabilityOverride('m', 'effort', {}), undefined);
    const env = { ANTHROPIC_BASE_URL: 'http://gw', ANTHROPIC_DEFAULT_OPUS_MODEL: 'x' };
    assert.equal(get3PModelCapabilityOverride('x', 'effort', env), undefined);
    assert.equal(get3PModelCapabilityOverride('y', 'effort', { ...env, ANTHROPIC_DEFAULT_OPUS_MODEL_SUPPORTED_CAPABILITIES: 'effort' }), undefined);
    assert.equal(get3PModelCapabilityOverride('X', 'effort', { ...env, ANTHROPIC_DEFAULT_OPUS_MODEL_SUPPORTED_CAPABILITIES: ' Effort , thinking' }), true);
    assert.equal(get3PModelCapabilityOverride('x', 'max_effort', { ...env, ANTHROPIC_DEFAULT_OPUS_MODEL_SUPPORTED_CAPABILITIES: 'effort' }), false);
  });
});

describe('applyCapabilityOverrides', () => {
  it('keeps base without an override', () => {
    delete process.env.ANTHROPIC_BASE_URL;
    const base = { reasoning: false } as never;
    assert.equal(applyCapabilityOverrides('my-model', base), base);
  });
  it('returns null when declared to support nothing', () => {
    thirdParty('');
    assert.equal(applyCapabilityOverrides('my-model', null), null);
  });
  it('synthesizes or merges capabilities', () => {
    thirdParty('effort,adaptive_thinking');
    const fresh = applyCapabilityOverrides('my-model', null)!;
    assert.equal(fresh.reasoning, true);
    assert.equal(fresh.supportsAdaptiveThinking, true);
    thirdParty('thinking');
    const merged = applyCapabilityOverrides('my-model', { reasoning: false, maxThinkingBudget: 5 } as never)!;
    assert.equal(merged.reasoning, true);
    assert.equal(merged.supportsAdaptiveThinking, false);
    assert.equal(merged.maxThinkingBudget, 5);
  });
});

describe('budget helpers', () => {
  it('capThinkingBudget', () => {
    assert.equal(capThinkingBudget(NaN, 1000, 0, 0), 0);
    assert.equal(capThinkingBudget(0, 1000, 0, 0), 0);
    assert.equal(capThinkingBudget(10.7, NaN, 0, 0), 10);
    assert.equal(capThinkingBudget(10.7, 0, 0, 0), 10);
    assert.equal(capThinkingBudget(100.5, 100_000, NaN, NaN), 100);
    const cw = 100_000;
    const usable = cw - 50_000 - OUTPUT_FIT_SAFETY_TOKENS;
    assert.equal(capThinkingBudget(90_000, cw, 50_000, 0), usable - THINKING_HEADROOM_MARGIN);
    const small = OUTPUT_FIT_SAFETY_TOKENS + MIN_THINKING_BUDGET + 10;
    assert.equal(capThinkingBudget(90_000, small, 0, -5), MIN_THINKING_BUDGET);
    assert.equal(capThinkingBudget(90_000, 500, 0, 0), 0);
  });
  it('maxToolOutputChars', () => {
    assert.equal(maxToolOutputChars(NaN), 8000);
    assert.equal(maxToolOutputChars(-1), 8000);
    assert.equal(maxToolOutputChars(100), 8000);
    assert.equal(maxToolOutputChars(10_000), 25_500);
  });
});

describe('effort helpers', () => {
  it('clampEffortLevel', () => {
    assert.equal(clampEffortLevel('high', undefined), 'high');
    assert.equal(clampEffortLevel('high', 'bogus' as never), 'high');
    assert.equal(clampEffortLevel('low', 'medium'), 'low');
    assert.equal(clampEffortLevel('max', 'medium'), 'medium');
  });
  it('cycleThinkingLevel', () => {
    assert.equal(cycleThinkingLevel('off', 1), 'low');
    assert.equal(cycleThinkingLevel('off', -1), 'max');
    assert.equal(cycleThinkingLevel('off', -1, false), 'high');
    assert.equal(cycleThinkingLevel('bogus' as never, 1), 'low');
  });
  it('max effort / advisor support', () => {
    delete process.env.ANTHROPIC_BASE_URL;
    assert.equal(modelSupportsMaxEffort(''), false);
    assert.equal(modelSupportsAdvisor(''), false);
    mergeInstalledModelFacts({
      'test-cap-model-zz': { capabilities: { supportsMaxReasoningEffort: true, supportsAdvisor: true } } as never,
    });
    assert.equal(modelSupportsMaxEffort('test-cap-model-zz'), true);
    assert.equal(modelSupportsAdvisor('test-cap-model-zz'), true);
    assert.equal(modelSupportsMaxEffort('test-unknown-model-zz'), false);
    assert.equal(resolveMaxEffortLevel('max', 'test-unknown-model-zz'), 'high');
    assert.equal(resolveMaxEffortLevel('max', 'test-cap-model-zz'), 'max');
    assert.equal(resolveMaxEffortLevel('low', 'test-unknown-model-zz'), 'low');
    thirdParty('max_effort');
    assert.equal(modelSupportsMaxEffort('my-model'), true);
  });
  it('sampling defaults and compaction', () => {
    assert.deepEqual(getProviderSamplingDefaults('x'), {});
    assert.equal(modelSwitchNeedsCompaction('a', 'test-unknown-model-zz', 0), false);
    assert.equal(modelSwitchNeedsCompaction('a', 'test-unknown-model-zz', 1e12), true);
  });
});
