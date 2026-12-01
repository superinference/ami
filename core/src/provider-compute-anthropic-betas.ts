// Split from provider.ts (hand extraction — anthropic beta computation shared by resolveModel).
import { supportsOneMillionContextBeta } from './model-capabilities';
import { log } from './logger';
import {
  EXTENDED_CACHE_TTL_BETA,
  INTERLEAVED_THINKING_BETA,
  ONE_MILLION_CONTEXT_BETA,
  PROMPT_CACHING_SCOPE_BETA,
  STRUCTURED_OUTPUTS_BETA,
  experimentalBetasDisabled,
  getExtraAnthropicBetas,
  interleavedThinkingDisabled,
  modelSupportsStructuredOutputs,
  structuredOutputsEnabled,
  supportsInterleavedThinking,
  TOKEN_EFFICIENT_TOOLS_BETA,
  tokenEfficientToolsEnabled,
} from './provider-inject-anthropic-cache-control';
import { betaSettingsFingerprint, resolvePromptCacheScope } from './provider-build-thinking-options';

/**
 * The single canonical source of truth for the outgoing `anthropic-beta` token
 * set, used by BOTH the native Anthropic and the anthropic-on-vertex provider
 * paths (never computed inline twice).
 */
export function computeAnthropicBetas(
  modelId: string,
  opts: { cacheTtl?: '5m' | '1h'; includeCacheTtlBeta?: boolean; disableBetas?: boolean } = {},
): string[] {
  if (opts.disableBetas) return [];
  const betas: string[] = [];
  if (opts.includeCacheTtlBeta && opts.cacheTtl === '1h') betas.push(EXTENDED_CACHE_TTL_BETA);
  betas.push(...getModelBaseBetas(modelId));
  return [...new Set(betas)];
}

const modelBaseBetasCache = new Map<string, string[]>();

function getModelBaseBetas(modelId: string): string[] {
  const key = `${modelId}\u0000${betaSettingsFingerprint()}`;
  const cached = modelBaseBetasCache.get(key);
  if (cached) return cached;
  const betas: string[] = [];
  if (resolvePromptCacheScope()) betas.push(PROMPT_CACHING_SCOPE_BETA);
  if (supportsOneMillionContextBeta(modelId)) betas.push(ONE_MILLION_CONTEXT_BETA);
  if (!experimentalBetasDisabled()) {
    if (supportsInterleavedThinking(modelId) && !interleavedThinkingDisabled()) {
      betas.push(INTERLEAVED_THINKING_BETA);
    }
    if (tokenEfficientToolsEnabled()) betas.push(TOKEN_EFFICIENT_TOOLS_BETA);
    if (modelSupportsStructuredOutputs(modelId) && structuredOutputsEnabled()) {
      betas.push(STRUCTURED_OUTPUTS_BETA);
    }
  }
  betas.push(...getExtraAnthropicBetas());
  const result = [...new Set(betas)];
  modelBaseBetasCache.set(key, result);
  return result;
}

export function clearBetasCaches(): void {
  const cleared = modelBaseBetasCache.size;
  modelBaseBetasCache.clear();
  if (cleared > 0) log('provider', `cleared ${cleared} cached model beta set(s) after settings reconfiguration`);
}

export function cachedModelBetaSetCount(): number {
  return modelBaseBetasCache.size;
}

export const BEDROCK_EXTRA_PARAMS_BETAS: ReadonlySet<string> = new Set([
  INTERLEAVED_THINKING_BETA,
  ONE_MILLION_CONTEXT_BETA,
]);

export function computeBedrockBetaExtraBody(modelId: string): Record<string, unknown> | undefined {
  if (!modelId.toLowerCase().includes('claude')) return undefined;
  const betas = computeAnthropicBetas(modelId, { includeCacheTtlBeta: false })
    .filter(b => BEDROCK_EXTRA_PARAMS_BETAS.has(b));
  if (betas.length === 0) return undefined;
  return { anthropic_beta: betas };
}