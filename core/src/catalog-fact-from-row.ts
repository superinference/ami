// LiteLLM catalog row → installed {@link ModelFact}. Single source for capability
// inference (production publish in common/model-catalog.ts and core test preload).
import type { ModelCapabilities, ThinkingLevel } from './model-capabilities-get-context-window';
import type { ModelFact, ModelPriceTier } from './model-facts';

export type CatalogRow = Record<string, unknown>;

const EFFORT_LEVELS = new Set(['off', 'low', 'medium', 'high', 'max']);

function positiveNumber(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return undefined;
  return value;
}

function boolField(row: CatalogRow, key: string): boolean | undefined {
  const value = row[key];
  return typeof value === 'boolean' ? value : undefined;
}

export function mapCatalogReasoningEffort(value: unknown): ThinkingLevel | undefined {
  if (typeof value !== 'string') return undefined;
  const raw = value.trim().toLowerCase();
  const mapped = raw === 'none' ? 'off' : raw === 'minimal' ? 'low' : raw === 'xhigh' ? 'max' : raw;
  return EFFORT_LEVELS.has(mapped) ? mapped as ThinkingLevel : undefined;
}

function emptyCapabilities(reasoning: boolean): ModelCapabilities {
  return {
    reasoning,
    defaultThinkingLevel: reasoning ? 'medium' : 'off',
    supportsAdaptiveThinking: false,
    requiresTemperatureOne: false,
    temperatureMustBeUnset: false,
    maxThinkingBudget: reasoning ? 128_000 : 0,
  };
}

/** Derive {@link ModelCapabilities} from one LiteLLM-style catalog row. */
export function capabilitiesFromCatalogRow(
  row: CatalogRow,
  output: number | undefined,
): ModelCapabilities | undefined {
  const reasoning = boolField(row, 'supports_reasoning');
  const adaptive = boolField(row, 'supports_adaptive_thinking');
  const always = boolField(row, 'thinking_always_on')
    ?? boolField(row, 'thinking_on_by_default');
  const vision = boolField(row, 'supports_vision');
  const documents = boolField(row, 'supports_pdf_input');
  const tools = boolField(row, 'supports_function_calling');
  const sampling = boolField(row, 'supports_sampling_params');
  const maxEffort = boolField(row, 'supports_max_reasoning_effort');
  const structured = boolField(row, 'supports_native_structured_output');
  const schema = boolField(row, 'supports_response_schema');
  const effort = mapCatalogReasoningEffort(row.default_reasoning_effort);
  const input = positiveNumber(row.max_input_tokens);
  const responses = row.mode === 'responses';
  const touched = reasoning !== undefined || adaptive !== undefined || always !== undefined
    || vision !== undefined || documents !== undefined || tools !== undefined
    || sampling !== undefined || maxEffort !== undefined || structured !== undefined
    || schema !== undefined || effort !== undefined || output !== undefined
    || input !== undefined || responses;
  if (!touched) return undefined;
  const caps = emptyCapabilities(reasoning === true);
  if (reasoning === false) {
    caps.reasoning = false;
    caps.defaultThinkingLevel = 'off';
    caps.supportsAdaptiveThinking = false;
    caps.alwaysOnThinking = false;
    caps.maxThinkingBudget = 0;
  }
  if (reasoning === true && effort) caps.defaultThinkingLevel = effort;
  if (adaptive !== undefined && caps.reasoning) caps.supportsAdaptiveThinking = adaptive;
  if (always !== undefined) caps.alwaysOnThinking = always === true && caps.reasoning === true;
  if (vision !== undefined) caps.supportsVision = vision;
  if (documents !== undefined) caps.supportsDocuments = documents;
  if (tools !== undefined) caps.supportsToolUse = tools;
  if (sampling === false) {
    caps.temperatureMustBeUnset = true;
    caps.requiresTemperatureOne = false;
  }
  if (output !== undefined) {
    caps.maxOutputTokens = Math.floor(output);
    if (caps.reasoning) caps.maxThinkingBudget = Math.max(1024, Math.floor(output) - 1);
  }
  if (input !== undefined) caps.maxContextTokens = Math.floor(input);
  if (maxEffort !== undefined) caps.supportsMaxReasoningEffort = maxEffort;
  caps.supportsAdvisor = caps.reasoning === true && tools !== false
    && (caps.supportsAdaptiveThinking === true || maxEffort === true);
  if (structured === true || schema === true) caps.supportsStructuredOutput = true;
  else if (structured === false || schema === false) caps.supportsStructuredOutput = false;
  if (responses) caps.requiresResponsesApi = true;
  if (adaptive === true) caps.supportsInterleavedThinking = true;
  return caps;
}

/** USD per million tokens from a per-token catalog price, with binary noise rounded away. */
export function perMillion(value: unknown): number | undefined {
  const cost = positiveNumber(value);
  // Round away binary noise: 3e-7 per token is 0.3 per Mtok, not 0.29999999999999999.
  if (cost === undefined) return undefined;
  const price = Math.round(cost * 1e12) / 1e6;
  // A per-token figure so large that the per-million one overflows is not a price.
  return Number.isFinite(price) ? price : undefined;
}

const TIER_FIELD = /^(input_cost_per_token|output_cost_per_token|cache_read_input_token_cost|cache_creation_input_token_cost)_above_(\d+)k_tokens$/;
const TIER_KEYS = {
  input_cost_per_token: 'inputPerMillion',
  output_cost_per_token: 'outputPerMillion',
  cache_read_input_token_cost: 'cacheReadPerMillion',
  cache_creation_input_token_cost: 'cacheWritePerMillion',
} as const;

function assignPrices(fact: ModelFact, row: CatalogRow): void {
  const fields = {
    cacheReadPerMillion: 'cache_read_input_token_cost',
    cacheWritePerMillion: 'cache_creation_input_token_cost',
    cacheWrite1hPerMillion: 'cache_creation_input_token_cost_above_1hr',
    priorityInputPerMillion: 'input_cost_per_token_priority',
    priorityOutputPerMillion: 'output_cost_per_token_priority',
  } as const;
  for (const [key, column] of Object.entries(fields) as Array<[keyof typeof fields, string]>) {
    const price = perMillion(row[column]);
    if (price !== undefined) fact[key] = price;
  }
  const tiers = new Map<number, ModelPriceTier>();
  for (const [column, value] of Object.entries(row)) {
    const match = TIER_FIELD.exec(column);
    const price = perMillion(value);
    if (!match || price === undefined) continue;
    const aboveTokens = Number(match[2]) * 1000;
    const tier = tiers.get(aboveTokens) ?? { aboveTokens };
    tier[TIER_KEYS[match[1] as keyof typeof TIER_KEYS]] = price;
    tiers.set(aboveTokens, tier);
  }
  if (tiers.size > 0) fact.priceTiers = [...tiers.values()].sort((a, b) => a.aboveTokens - b.aboveTokens);
}

/** Build one {@link ModelFact} from a catalog JSON object (pricing, window, provider slug, caps). */
export function catalogFactFromRow(row: CatalogRow): ModelFact {
  const fact: ModelFact = {};
  const input = positiveNumber(row.max_input_tokens);
  if (input !== undefined) fact.contextWindow = Math.floor(input);
  const output = positiveNumber(row.max_output_tokens) ?? positiveNumber(row.max_tokens);
  if (output !== undefined) fact.maxOutputTokens = Math.floor(output);
  const inCost = perMillion(row.input_cost_per_token);
  const outCost = perMillion(row.output_cost_per_token);
  if (inCost !== undefined) fact.inputPerMillion = inCost;
  if (outCost !== undefined) fact.outputPerMillion = outCost;
  assignPrices(fact, row);
  if (row.ami_listed === false) fact.listed = false;
  if (Array.isArray(row.reasoning_effort_levels)) {
    const levels = row.reasoning_effort_levels.filter((l): l is string => typeof l === 'string');
    if (levels.length > 0) fact.reasoningEffortLevels = levels;
  }
  if (Array.isArray(row.supported_output_modalities)) {
    fact.outputModalities = row.supported_output_modalities.filter((m): m is string => typeof m === 'string');
  }
  if (typeof row.deprecation_date === 'string' && row.deprecation_date.trim()) {
    fact.deprecationDate = row.deprecation_date.trim();
  }
  if (typeof row.successor_model === 'string' && row.successor_model.trim()) {
    fact.successor = row.successor_model.trim();
  }
  if (typeof row.alias_of === 'string' && row.alias_of.trim()) {
    fact.aliasOf = row.alias_of.trim().toLowerCase();
  }
  if (typeof row.mode === 'string' && row.mode.trim()) fact.mode = row.mode.trim();
  if (Array.isArray(row.supported_endpoints)) {
    const endpoints = row.supported_endpoints
      .filter((e): e is string => typeof e === 'string' && e.trim().length > 0)
      .map((e) => e.trim());
    if (endpoints.length > 0) fact.supportedEndpoints = endpoints;
  }
  if (typeof row.litellm_provider === 'string' && row.litellm_provider.trim()) {
    fact.provider = row.litellm_provider.trim().toLowerCase();
  }
  const caps = capabilitiesFromCatalogRow(row, fact.maxOutputTokens);
  if (caps) fact.capabilities = caps;
  return fact;
}