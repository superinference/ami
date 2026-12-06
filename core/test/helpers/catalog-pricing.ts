/**
 * Catalog-backed pricing expectations for core tests (reads committed snapshot only).
 */
import * as assert from 'node:assert/strict';
import { lookupInstalledModelFact } from '../../src/model-facts';
import { installBakedCatalogForCoreTests } from './install-baked-catalog';
import {
  CACHED_PRICE_RATIO,
  CACHE_WRITE_PRICE_RATIO,
  DEFAULT_PRICING,
} from '../../src/cost-tracker-cache-diag-request';

export { installBakedCatalogForCoreTests };

export function catalogInputPerMillion(model: string): number {
  const fact = lookupInstalledModelFact(model);
  assert.ok(fact?.inputPerMillion !== undefined, `missing input pricing for ${model}`);
  return fact.inputPerMillion;
}

export function catalogOutputPerMillion(model: string): number {
  const fact = lookupInstalledModelFact(model);
  assert.ok(fact?.outputPerMillion !== undefined, `missing output pricing for ${model}`);
  return fact.outputPerMillion;
}

export function catalogMillionBlendedCost(model: string): number {
  return catalogInputPerMillion(model) + catalogOutputPerMillion(model);
}

/** Input + cache-write surcharge for 1M uncached + 1M cache_creation (no output). */
export function catalogInputPlusCacheWriteMillion(model: string): number {
  const input = catalogInputPerMillion(model);
  return input + input * CACHE_WRITE_PRICE_RATIO;
}

/** Uncached + cached-read + cache-write + output, each 1M tokens. */
export function catalogFullComponentMillion(model: string): number {
  const input = catalogInputPerMillion(model);
  const output = catalogOutputPerMillion(model);
  return input
    + input * CACHED_PRICE_RATIO
    + input * CACHE_WRITE_PRICE_RATIO
    + output;
}

export const DEFAULT_INPUT_PER_MILLION = DEFAULT_PRICING[0];
export const DEFAULT_OUTPUT_PER_MILLION = DEFAULT_PRICING[1];

export { DEFAULT_PRICING, CACHED_PRICE_RATIO, CACHE_WRITE_PRICE_RATIO };
// ---------------------------------------------------------------------------
// Models picked by property, never by name. A test that needs "an OpenAI reasoning
// model" asks the catalog for one, so a refresh or a retirement cannot break it.
// ---------------------------------------------------------------------------
import { catalogModelsForDetectedProvider, installedCatalogModelIds, lookupModelFactForProvider, mergeInstalledModelFacts, type ModelFact } from '../../src/model-facts';

export interface PickWant {
  /** Keep ids whose published row passes this. */
  where?: (fact: ModelFact, id: string) => boolean;
  /** Keep ids that do not match (a family the test must avoid). */
  not?: RegExp;
  /** Keep ids that match. */
  only?: RegExp;
  /** Take the nth match (default 0), so a test can ask for two different models. */
  nth?: number;
}

/** A live, priced chat model of a provider, chosen by what it can do. Throws when none exists. */
export function pickModel(provider: string, want: PickWant = {}): string {
  installBakedCatalogForCoreTests();
  const hits = catalogModelsForDetectedProvider(provider).filter((id) => {
    const fact = lookupModelFactForProvider(provider, id);
    if (!fact || fact.deprecationDate || fact.inputPerMillion === undefined || fact.outputPerMillion === undefined) return false;
    if (want.only && !want.only.test(id)) return false;
    if (want.not && want.not.test(id)) return false;
    return want.where ? want.where(fact, id) : true;
  });
  const id = hits[want.nth ?? 0];
  if (!id) throw new Error(`the catalog lists no ${provider} model matching ${JSON.stringify({ ...want, where: !!want.where })}`);
  return id;
}

/** Facts of a picked model, as the session on that provider sees them. */
export function factOf(provider: string, id: string): ModelFact {
  const fact = lookupModelFactForProvider(provider, id);
  assert.ok(fact, `no published row for ${provider}/${id}`);
  return fact;
}

export const reasoningModel = (provider: string, nth = 0): string =>
  pickModel(provider, { nth, where: (f) => f.capabilities?.reasoning === true });
export const plainModel = (provider: string, nth = 0): string =>
  pickModel(provider, { nth, where: (f) => f.capabilities?.reasoning !== true });
export const visionModel = (provider: string, nth = 0): string =>
  pickModel(provider, { nth, where: (f) => f.capabilities?.supportsVision === true });

const caches = (f: ModelFact): boolean => f.cacheReadPerMillion !== undefined;

/** A mainstream OpenAI chat model that publishes cache pricing. */
export const GPT_MAIN = pickModel('openai', { only: /^gpt-\d[\d.]*$/, where: caches });
/** A small OpenAI chat model that publishes cache pricing. */
export const GPT_SMALL = pickModel('openai', { only: /^gpt-[\d.]+-mini$/, where: caches });
/** An OpenAI reasoning model. */
export const GPT_REASONING = pickModel('openai', { not: /(pro|deep-research|codex|search)/, where: (f) => f.capabilities?.reasoning === true });
/** A second, different OpenAI reasoning model. */
export const GPT_REASONING_2 = pickModel('openai', { not: /(pro|deep-research|codex|search)/, where: (f) => f.capabilities?.reasoning === true, nth: 1 });
/** A fast Gemini model. */
export const GEMINI_FAST = pickModel('google', { only: /flash/, not: /(image|live|tts|audio|lite|preview|exp)/ });
/** A Gemini reasoning model. */
export const GEMINI_PRO = pickModel('google', { only: /pro/, not: /(image|live|tts|audio|preview|exp)/ });
/** Anthropic's top tier and its mid tier, by family. */
export const CLAUDE_TOP = pickModel('anthropic', { only: /^claude-opus-/ });
export const CLAUDE_MID = pickModel('anthropic', { only: /^claude-sonnet-/ });

export function catalogCacheReadPerMillion(model: string): number {
  const fact = lookupInstalledModelFact(model);
  assert.ok(fact?.cacheReadPerMillion !== undefined, `missing cache-read pricing for ${model}`);
  return fact.cacheReadPerMillion;
}

/** A priced catalog key that carries a provider prefix, spelled exactly as published. */
export function pricedSlashKey(): string {
  installBakedCatalogForCoreTests();
  const key = installedCatalogModelIds().find((id) => id.includes('/') && lookupInstalledModelFact(id)?.inputPerMillion !== undefined);
  assert.ok(key, 'the catalog lists no priced provider-prefixed key');
  return key;
}

/** A dated snapshot the catalog publishes for a base model id. */
export function datedSnapshotOf(base: string): string {
  installBakedCatalogForCoreTests();
  const re = new RegExp(`^${base.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')}-\\d{4}-\\d{2}-\\d{2}$`);
  const id = installedCatalogModelIds().find((k) => re.test(k));
  assert.ok(id, `the catalog publishes no dated snapshot of ${base}`);
  return id;
}

/**
 * A model row that belongs to the test, for logic that needs one exact capability shape
 * (a budget-thinking Claude, say) however the published catalog changes. Never a real id.
 */
export function syntheticModel(id: string, provider: string, capabilities: Partial<NonNullable<ModelFact['capabilities']>>, extra: Partial<ModelFact> = {}): string {
  mergeInstalledModelFacts({
    [id]: {
      provider,
      mode: 'chat',
      listed: false,
      inputPerMillion: 1,
      outputPerMillion: 2,
      contextWindow: 200_000,
      maxOutputTokens: 64_000,
      capabilities: {
        reasoning: false,
        defaultThinkingLevel: 'off',
        supportsAdaptiveThinking: false,
        requiresTemperatureOne: false,
        temperatureMustBeUnset: false,
        maxThinkingBudget: 0,
        supportsToolUse: true,
        ...capabilities,
      },
      ...extra,
    },
  });
  return id;
}

/** A Claude that thinks with a token budget, not adaptively. */
export const legacyBudgetClaude = (id = 'ami-test-claude-budget'): string =>
  syntheticModel(id, 'anthropic', { reasoning: true, defaultThinkingLevel: 'medium', maxThinkingBudget: 64_000 });
