/**
 * Loads catalog JSON into the installed-fact registry for core tests.
 * Resolution order: AMI_COMMON_DATA_DIR → ui monorepo common/data →
 * test/catalog-data (synthetic LiteLLM-shaped fixture for public ami CI).
 * Does not import common/src (layer rule).
 */
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { catalogFactFromRow } from '../../src/catalog-fact-from-row';
import type { ModelFact } from '../../src/model-facts';
import {
  replaceCatalogProviderBridge,
  replaceInstalledModelFacts,
  replaceLitellmProviderMeta,
  type LitellmProviderMeta,
} from '../../src/model-facts';

const MARKER = 'model_prices_and_context_window.json';

/** Catalog JSON for core tests (ami CI, monorepo, or AMI_COMMON_DATA_DIR). */
export function resolveCoreTestCatalogDataDir(): string {
  const fromEnv = process.env.AMI_COMMON_DATA_DIR?.trim();
  if (fromEnv && existsSync(join(fromEnv, MARKER))) {
    return fromEnv;
  }
  const helperDir = dirname(fileURLToPath(import.meta.url));
  const bundled = join(helperDir, '../catalog-data');
  if (existsSync(join(bundled, MARKER))) {
    return bundled;
  }
  let dir = helperDir;
  for (let i = 0; i < 10; i++) {
    const candidate = join(dir, 'common', 'data');
    if (existsSync(join(candidate, MARKER))) {
      return candidate;
    }
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  return bundled;
}

const DATA_DIR = resolveCoreTestCatalogDataDir();
const CATALOG_PATH = join(DATA_DIR, 'model_prices_and_context_window.json');
const BRIDGE_PATH = join(DATA_DIR, 'ami-litellm-provider-bridge.json');
const PROVIDER_ENDPOINTS_PATH = join(DATA_DIR, 'provider_endpoints_support.json');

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
      responses: row.endpoints?.responses === true,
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
    facts[key.toLowerCase()] = catalogFactFromRow(value as Record<string, unknown>);
  }
  replaceInstalledModelFacts(facts);
  replaceCatalogProviderBridge(loadProviderBridge());
  replaceLitellmProviderMeta(loadProviderEndpointMeta());
}