#!/usr/bin/env node
// Regenerates minimal catalog JSON for standalone core CI (structure + synthetic rows only).
// Real LiteLLM snapshots stay in the private ui repo under common/data/.
import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const OUT = dirname(fileURLToPath(import.meta.url));

/** @param {{ provider: string, inPerM: number, outPerM: number, ctx?: number, out?: number, reasoning?: boolean, effort?: string, extras?: Record<string, unknown> }} spec */
function row(spec) {
  const maxOut = spec.out ?? 16_384;
  const base = {
    max_input_tokens: spec.ctx ?? 128_000,
    max_output_tokens: maxOut,
    max_tokens: maxOut,
    litellm_provider: spec.provider,
    mode: 'chat',
    input_cost_per_token: spec.inPerM / 1_000_000,
    output_cost_per_token: spec.outPerM / 1_000_000,
    supports_function_calling: true,
    supports_sampling_params: true,
    ...(spec.reasoning
      ? { supports_reasoning: true, default_reasoning_effort: spec.effort ?? 'medium' }
      : { supports_reasoning: false }),
    ...(spec.extras ?? {}),
  };
  return base;
}

const MODELS = {
  'gpt-4o': row({ provider: 'openai', inPerM: 2.5, outPerM: 10 }),
  'openai/gpt-4o-2024-08-06': row({ provider: 'openai', inPerM: 2.5, outPerM: 10 }),
  'gpt-4o-mini': row({ provider: 'openai', inPerM: 0.15, outPerM: 0.6 }),
  o1: row({ provider: 'openai', inPerM: 15, outPerM: 60, reasoning: true, effort: 'medium' }),
  'o3-mini': row({ provider: 'openai', inPerM: 1.1, outPerM: 4.4, reasoning: true }),
  'claude-opus-4-6': row({
    provider: 'anthropic',
    inPerM: 15,
    outPerM: 75,
    reasoning: true,
    extras: { supports_adaptive_thinking: true },
  }),
  'claude-3-opus-20240229': row({ provider: 'anthropic', inPerM: 15, outPerM: 75, reasoning: true }),
  'claude-opus-4': row({ provider: 'anthropic', inPerM: 15, outPerM: 75, ctx: 200_000, reasoning: true }),
  'claude-sonnet-4-6': row({ provider: 'anthropic', inPerM: 3, outPerM: 15, reasoning: true }),
  'claude-sonnet-4-5': row({ provider: 'anthropic', inPerM: 3, outPerM: 15, reasoning: true }),
  'claude-haiku-4': row({ provider: 'anthropic', inPerM: 0.8, outPerM: 4, reasoning: false }),
  'claude-haiku': row({ provider: 'anthropic', inPerM: 0.25, outPerM: 1.25, reasoning: false }),
  'claude-3-5-haiku-20241022': row({ provider: 'anthropic', inPerM: 0.8, outPerM: 4, reasoning: false }),
  'gemini-2.5-flash': row({ provider: 'gemini', inPerM: 0.15, outPerM: 0.6, reasoning: true }),
  'gemini-2.5-pro': row({ provider: 'gemini', inPerM: 1.25, outPerM: 5, reasoning: true }),
  'gemini-2.0-flash': row({ provider: 'gemini', inPerM: 0.1, outPerM: 0.4, reasoning: false }),
  'gemini-1.5-pro': row({ provider: 'gemini', inPerM: 1.25, outPerM: 5, reasoning: false }),
  'deepseek-flash': row({
    provider: 'deepseek',
    inPerM: 0.3,
    outPerM: 1.2,
    ctx: 1_000_000,
    out: 393_216,
    reasoning: true,
    effort: 'medium',
    extras: { supported_openai_params: ['chat_completions'] },
  }),
  'deepseek-r1': row({ provider: 'deepseek', inPerM: 0.55, outPerM: 2.19, reasoning: true }),
  'grok-3-beta': row({ provider: 'xai', inPerM: 3, outPerM: 15, reasoning: true }),
  'openrouter/auto': row({ provider: 'openrouter', inPerM: 1, outPerM: 1 }),
};

const modelJson = {
  _comment: 'Synthetic LiteLLM-shaped rows for core unit tests only. Production data: ui/common/data/.',
  ...MODELS,
};

const providerEndpoints = {
  _comment: 'Minimal providers map for core tests; not a LiteLLM snapshot.',
  providers: {
    anthropic: {
      display_name: 'Anthropic (`anthropic`)',
      url: 'https://docs.litellm.ai/docs/providers/anthropic',
      endpoints: { chat_completions: true, responses: true, messages: true },
    },
    openai: {
      display_name: 'OpenAI (`openai`)',
      url: 'https://docs.litellm.ai/docs/providers/openai',
      endpoints: { chat_completions: true, responses: true },
    },
    gemini: {
      display_name: 'Google AI Studio (`gemini`)',
      url: 'https://docs.litellm.ai/docs/providers/gemini',
      endpoints: { chat_completions: true, generateContent: true },
    },
    deepseek: {
      display_name: 'DeepSeek (`deepseek`)',
      url: 'https://docs.litellm.ai/docs/providers/deepseek',
      endpoints: { chat_completions: true },
    },
    xai: {
      display_name: 'xAI (`xai`)',
      url: 'https://docs.litellm.ai/docs/providers/xai',
      endpoints: { chat_completions: true },
    },
    groq: {
      display_name: 'Groq (`groq`)',
      url: 'https://docs.litellm.ai/docs/providers/groq',
      endpoints: { chat_completions: true },
    },
    ollama: {
      display_name: 'Ollama (`ollama`)',
      url: 'https://docs.litellm.ai/docs/providers/ollama',
      endpoints: { chat_completions: true },
    },
  },
};

const bridge = {
  _comment: 'Maps AMI detectProvider() slugs to LiteLLM litellm_provider values (fixture).',
  anthropic: ['anthropic'],
  'anthropic-vertex': ['anthropic', 'vertex_ai-language-models'],
  'amazon-bedrock': ['anthropic', 'bedrock'],
  openai: ['openai', 'text-completion-openai'],
  'azure-openai': ['openai'],
  'azure-foundry': ['anthropic'],
  google: ['gemini', 'vertex_ai-language-models', 'vertex_ai'],
  'google-vertex': ['gemini', 'vertex_ai-language-models', 'vertex_ai'],
  deepseek: ['deepseek'],
  xai: ['xai'],
  groq: ['groq'],
  mistral: ['mistral'],
  moonshot: ['moonshot'],
  minimax: ['minimax'],
  zai: ['zai'],
  openrouter: [],
  togetherai: ['together_ai'],
  cohere: ['cohere'],
  fireworks: ['fireworks_ai'],
  perplexity: ['perplexity'],
  deepinfra: ['deepinfra'],
  cerebras: ['cerebras'],
  alibaba: ['dashscope'],
  luma: [],
  huggingface: ['huggingface'],
  nvidia: ['nvidia_nim'],
  'ai-gateway': [],
  ollama: ['ollama'],
};

writeFileSync(join(OUT, 'model_prices_and_context_window.json'), `${JSON.stringify(modelJson, null, 2)}\n`);
writeFileSync(join(OUT, 'provider_endpoints_support.json'), `${JSON.stringify(providerEndpoints, null, 2)}\n`);
writeFileSync(join(OUT, 'ami-litellm-provider-bridge.json'), `${JSON.stringify(bridge, null, 2)}\n`);
console.log(`Wrote ${Object.keys(MODELS).length} fixture models to ${OUT}`);