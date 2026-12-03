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