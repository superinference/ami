/**
 * Loads the committed catalog JSON into the installed-fact registry for core tests.
 * Reads common/data only — does not import common/src (layer rule).
 */
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type { ModelCapabilities } from '../../src/model-capabilities-get-context-window';
import type { ModelFact } from '../../src/model-facts';
import {
  replaceCatalogProviderBridge,
  replaceInstalledModelFacts,
  replaceLitellmProviderMeta,
  type LitellmProviderMeta,
} from '../../src/model-facts';

const DATA_DIR = join(dirname(fileURLToPath(import.meta.url)), '../../../../common/data');
const CATALOG_PATH = join(DATA_DIR, 'model_prices_and_context_window.json');
const BRIDGE_PATH = join(DATA_DIR, 'ami-litellm-provider-bridge.json');
const PROVIDER_ENDPOINTS_PATH = join(DATA_DIR, 'provider_endpoints_support.json');

function positiveNumber(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return undefined;
  return value;
}

function boolField(row: Record<string, unknown>, key: string): boolean | undefined {
  const value = row[key];
  return typeof value === 'boolean' ? value : undefined;
}

function capabilitiesFromRow(row: Record<string, unknown>, maxOutput?: number): ModelCapabilities | undefined {
  const reasoning = boolField(row, 'supports_reasoning');
  const adaptive = boolField(row, 'supports_adaptive_thinking');
  const alwaysOn = boolField(row, 'thinking_always_on');
  const vision = boolField(row, 'supports_vision');
  const pdf = boolField(row, 'supports_pdf_input');
  const sampling = boolField(row, 'supports_sampling_params');
  const maxEffort = boolField(row, 'supports_max_reasoning_effort');
  const structured = boolField(row, 'supports_native_structured_output');
  const schema = boolField(row, 'supports_response_schema');
  const mode = typeof row.mode === 'string' ? row.mode : '';
  const touched = reasoning !== undefined || adaptive !== undefined || alwaysOn !== undefined
    || vision !== undefined || pdf !== undefined || sampling !== undefined || maxEffort !== undefined
    || structured !== undefined || schema !== undefined || maxOutput !== undefined
    || mode === 'responses';
  if (!touched) return undefined;
  const caps: ModelCapabilities = {
    reasoning: reasoning === true,
    defaultThinkingLevel: 'off',
    supportsAdaptiveThinking: false,
    requiresTemperatureOne: false,
    temperatureMustBeUnset: false,
    maxThinkingBudget: reasoning === true ? 128_000 : 0,
  };
  if (reasoning === false) {
    caps.reasoning = false;
    caps.maxThinkingBudget = 0;
  }
  if (adaptive === true && reasoning === true) caps.supportsAdaptiveThinking = true;
  if (alwaysOn === true && reasoning === true) caps.alwaysOnThinking = true;
  if (sampling === false) caps.temperatureMustBeUnset = true;
  if (maxOutput !== undefined) caps.maxOutputTokens = maxOutput;
  if (maxEffort === true) caps.supportsMaxReasoningEffort = true;
  if (structured === true || schema === true) caps.supportsStructuredOutput = true;
  if (mode === 'responses') caps.requiresResponsesApi = true;
  return caps;
}

function factFromRow(row: Record<string, unknown>): ModelFact {
  const fact: ModelFact = {};
  const input = positiveNumber(row.max_input_tokens);
  if (input !== undefined) fact.contextWindow = Math.floor(input);
  const output = positiveNumber(row.max_output_tokens) ?? positiveNumber(row.max_tokens);
  if (output !== undefined) fact.maxOutputTokens = Math.floor(output);
  const inCost = positiveNumber(row.input_cost_per_token);
  const outCost = positiveNumber(row.output_cost_per_token);
  if (inCost !== undefined) fact.inputPerMillion = inCost * 1_000_000;
  if (outCost !== undefined) fact.outputPerMillion = outCost * 1_000_000;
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
  if (typeof row.litellm_provider === 'string' && row.litellm_provider.trim()) {
    fact.provider = row.litellm_provider.trim().toLowerCase();
  }
  const caps = capabilitiesFromRow(row, fact.maxOutputTokens);
  if (caps) fact.capabilities = caps;
  return fact;
}

function loadProviderEndpointMeta(): Record<string, LitellmProviderMeta> {
  const raw = JSON.parse(readFileSync(PROVIDER_ENDPOINTS_PATH, 'utf8')) as {
    providers?: Record<string, { display_name?: string; url?: string; endpoints?: Record<string, boolean> }>;
  };
  const out: Record<string, LitellmProviderMeta> = {};
  for (const [slug, row] of Object.entries(raw.providers ?? {})) {
    out[slug] = {
      displayName: row.display_name,
      docsUrl: row.url,
      chatCompletions: row.endpoints?.chat_completions === true,
    };
  }
  return out;
}

function loadProviderBridge(): Record<string, readonly string[]> {
  const raw = JSON.parse(readFileSync(BRIDGE_PATH, 'utf8')) as Record<string, unknown>;
  const out: Record<string, readonly string[]> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (key.startsWith('_')) continue;
    if (Array.isArray(value)) out[key] = value as string[];
  }
  return out;
}

export function installBakedCatalogForCoreTests(): void {
  const raw = JSON.parse(readFileSync(CATALOG_PATH, 'utf8')) as Record<string, unknown>;
  const facts: Record<string, ModelFact> = {};
  for (const [key, value] of Object.entries(raw)) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) continue;
    facts[key.toLowerCase()] = factFromRow(value as Record<string, unknown>);
  }
  replaceInstalledModelFacts(facts);
  replaceCatalogProviderBridge(loadProviderBridge());
  replaceLitellmProviderMeta(loadProviderEndpointMeta());
}