// ===========================================================================
// model-caps-u051.test.ts
//
// Unit U051 — model-capabilities parity:
//   - Opus-family 1M-context beta gating (checkOpus1mAccess parity)
//   - Per-model max-output-token range: distinct `default` vs `upperLimit`
//     (Claude getModelMaxOutputTokens ladder + AntModel defaultMaxTokens /
//      upperMaxTokensLimit knobs), with a capability.max_tokens override.
//   - End-to-end: streamChatCompletion sizes maxOutputTokens from the model's
//     DEFAULT budget when the caller omits maxTokens.
//
// ESM-coverage-safe: no source-text assertions; the only seam used is the
// behavior-preserving streamTextImpl injection already present in provider.ts.
// ===========================================================================
import { describe, it, afterEach } from 'node:test';
import { replaceInstalledModelFacts } from '../src/model-facts';
import * as assert from 'node:assert/strict';

import {
  supportsOneMillionContextBeta,
  getContextWindow,
  getModelMaxOutputTokens,
  getMaxOutputTokens,
  registerModelCapabilities,
  clearDynamicCapabilities,
  discoverFromModelList,
  DEFAULT_MAX_OUTPUT_TOKENS,
  MAX_OUTPUT_TOKENS_UPPER_LIMIT,
} from '../src/model-capabilities';
import { streamChatCompletion } from '../src/provider';
import type { ProviderConfig, Message, StreamChunk } from '../src/types';

// ---------------------------------------------------------------------------
// Opus-family 1M-context beta gating (checkOpus1mAccess parity)
// ---------------------------------------------------------------------------
describe('U051: a 1M window comes from the installed fact', () => {
  afterEach(() => { delete process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT; });

  it('is true only for a published window of at least 1M', () => {
    replaceInstalledModelFacts({
      'claude-opus-4-6': { contextWindow: 1_000_000 },
      'claude-opus-4': { contextWindow: 200_000 },
    });
    assert.equal(supportsOneMillionContextBeta('claude-opus-4-6'), true);
    assert.equal(supportsOneMillionContextBeta('openrouter/anthropic/claude-opus-4-6'), true);
    assert.equal(supportsOneMillionContextBeta('claude-opus-4'), false);
    assert.equal(supportsOneMillionContextBeta('claude-sonnet-4'), false);
    assert.equal(getContextWindow('claude-opus-4-6'), 1_000_000);
    assert.equal(getContextWindow('claude-opus-5-8'), 128_000);
  });

  it('honors the operator kill-switch without shrinking the published window', () => {
    replaceInstalledModelFacts({ 'claude-opus-4-6': { contextWindow: 1_000_000 } });
    process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT = '1';
    assert.equal(supportsOneMillionContextBeta('claude-opus-4-6'), false);
    assert.equal(getContextWindow('claude-opus-4-6'), 1_000_000);
  });
});

// ---------------------------------------------------------------------------
// Per-model max-output-token range (default vs upperLimit)
// ---------------------------------------------------------------------------
describe('U051: getModelMaxOutputTokens — default vs upperLimit ladder', () => {
  afterEach(() => clearDynamicCapabilities());

  it('uses the installed ceiling and keeps the default send at most 32768', () => {
    replaceInstalledModelFacts({
      'claude-opus-4-6': { maxOutputTokens: 128_000 },
      'claude-3-5-sonnet': { maxOutputTokens: 8192 },
      'claude-sonnet-4': { maxOutputTokens: 64_000 },
    });
    assert.deepEqual(getModelMaxOutputTokens('claude-opus-4-6'), { default: 32_768, upperLimit: 128_000 });
    assert.deepEqual(getModelMaxOutputTokens('claude-opus-4-6-20260101'), { default: 32_768, upperLimit: 128_000 });
    assert.deepEqual(getModelMaxOutputTokens('claude-3-5-sonnet'), { default: 8192, upperLimit: 8192 });
    assert.equal(getModelMaxOutputTokens('claude-sonnet-4-20250514').upperLimit, 64_000);
  });

  it('falls back to the global default/upper for an unlisted model', () => {
    assert.deepEqual(getModelMaxOutputTokens('some-unknown-model'), {
      default: DEFAULT_MAX_OUTPUT_TOKENS,
      upperLimit: MAX_OUTPUT_TOKENS_UPPER_LIMIT,
    });
    assert.deepEqual(getModelMaxOutputTokens(''), {
      default: DEFAULT_MAX_OUTPUT_TOKENS,
      upperLimit: MAX_OUTPUT_TOKENS_UPPER_LIMIT,
    });
  });

  it('a capability-advertised cap (>=4096) raises the ceiling and clamps the default', () => {
    // Advertised 16k < the family default of 64k -> default clamps down to 16k.
    registerModelCapabilities('cap-model', {
      reasoning: false, defaultThinkingLevel: 'off', supportsAdaptiveThinking: false,
      requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 0,
      maxOutputTokens: 16_000,
    });
    assert.deepEqual(getModelMaxOutputTokens('cap-model'), { default: 16_000, upperLimit: 16_000 });
  });

  it('a live /models output cap (>=4096) raises the ceiling for the pair', () => {
    replaceInstalledModelFacts({ 'vllm-served': {} });
    discoverFromModelList([{ id: 'vllm-served', max_output_tokens: 20_000 }]);
    assert.deepEqual(getModelMaxOutputTokens('vllm-served'), { default: 20_000, upperLimit: 20_000 });
  });

  it('honors a small registered cap', () => {
    registerModelCapabilities('tiny-cap', {
      reasoning: false, defaultThinkingLevel: 'off', supportsAdaptiveThinking: false,
      requiresTemperatureOne: false, temperatureMustBeUnset: false, maxThinkingBudget: 0,
      maxOutputTokens: 2_000,
    });
    assert.deepEqual(getModelMaxOutputTokens('tiny-cap'), { default: 2_000, upperLimit: 2_000 });
  });
});

describe('U051: getMaxOutputTokens (ceiling) stays consistent with the ladder', () => {
  afterEach(() => clearDynamicCapabilities());

  it('returns the installed ceiling and undefined when nothing is published', () => {
    replaceInstalledModelFacts({
      'claude-3-5-sonnet': { maxOutputTokens: 8192 },
      'claude-opus-4-6': { maxOutputTokens: 128_000 },
    });
    assert.equal(getMaxOutputTokens('claude-3-5-sonnet'), 8192);
    assert.equal(getMaxOutputTokens('claude-opus-4-6'), 128_000);
    assert.equal(getMaxOutputTokens('some-unknown-model'), undefined);
    assert.equal(getMaxOutputTokens(''), undefined);
  });
});

// ---------------------------------------------------------------------------
// End-to-end: streamChatCompletion sizes maxOutputTokens from the model DEFAULT
// ---------------------------------------------------------------------------
describe('U051: streamChatCompletion uses the model DEFAULT budget when maxTokens omitted', () => {
  const NO_MSG: Message[] = [{ role: 'user', content: 'hi' }];

  async function captureMaxOutput(model: string): Promise<number | undefined> {
    let captured: number | undefined;
    const fakeStreamText = (cfg: { maxOutputTokens?: number }) => {
      captured = cfg.maxOutputTokens;
      return { stream: (async function* () { /* no parts */ })() };
    };
    const config: ProviderConfig = { provider: 'anthropic', apiKey: 'sk-x', model };
    const gen = streamChatCompletion(config, NO_MSG, [], new AbortController().signal, {
      streamTextImpl: fakeStreamText as never,
    });
    const out: StreamChunk[] = [];
    for await (const c of gen) out.push(c);
    return captured;
  }

  it('sends the global default when the catalog ceiling is higher', async () => {
    replaceInstalledModelFacts({ 'claude-opus-4-6': { maxOutputTokens: 128_000, contextWindow: 200_000 } });
    const got = await captureMaxOutput('claude-opus-4-6');
    assert.equal(got, DEFAULT_MAX_OUTPUT_TOKENS);
  });

  it('sends a published ceiling when it is below the global default', async () => {
    replaceInstalledModelFacts({ 'claude-3-5-sonnet': { maxOutputTokens: 8192, contextWindow: 200_000 } });
    const got = await captureMaxOutput('claude-3-5-sonnet');
    assert.equal(got, 8192);
  });
});
