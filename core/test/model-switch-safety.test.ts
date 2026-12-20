import { describe, it, before } from 'node:test';
import * as assert from 'node:assert/strict';
import { modelSwitchNeedsCompaction, getContextWindow } from '../src/model-capabilities';
import { replaceInstalledModelFacts } from '../src/model-facts';

before(() => {
  replaceInstalledModelFacts({
    'claude-opus-4': { contextWindow: 200_000, inputPerMillion: 15, outputPerMillion: 75 },
    'gpt-4o': { contextWindow: 128_000, inputPerMillion: 2.5, outputPerMillion: 10 },
    'deepseek-chat': { contextWindow: 64_000, inputPerMillion: 0.14, outputPerMillion: 0.28 },
    'claude-sonnet-4': { contextWindow: 200_000, inputPerMillion: 3, outputPerMillion: 15 },
    'gemini-2.5-pro': { contextWindow: 1_048_576, inputPerMillion: 1.25, outputPerMillion: 10 },
  });
});

describe('modelSwitchNeedsCompaction', () => {
  it('returns false for same model with low token usage', () => {
    assert.equal(modelSwitchNeedsCompaction('claude-opus-4', 'claude-opus-4', 10_000), false);
  });

  it('returns false when tokens fit comfortably in target window', () => {
    assert.equal(modelSwitchNeedsCompaction('claude-opus-4', 'gpt-4o', 50_000), false);
  });

  it('returns true when tokens exceed 90% of target window', () => {
    const targetWindow = getContextWindow('deepseek-chat'); // 64000
    assert.equal(modelSwitchNeedsCompaction('claude-opus-4', 'deepseek-chat', targetWindow * 0.95), true);
  });

  it('returns true when tokens exceed target window entirely', () => {
    assert.equal(modelSwitchNeedsCompaction('claude-opus-4', 'deepseek-chat', 100_000), true);
  });

  it('returns false when tokens are below 90% of target', () => {
    const targetWindow = getContextWindow('gpt-4o'); // 128000
    assert.equal(modelSwitchNeedsCompaction('claude-opus-4', 'gpt-4o', targetWindow * 0.5), false);
  });

  it('handles switching from small to large model', () => {
    assert.equal(modelSwitchNeedsCompaction('deepseek-chat', 'claude-opus-4', 60_000), false);
  });
});

