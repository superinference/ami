/**
 * Loads core's frozen test fixture (test/fixture-catalog) into the installed-fact registry.
 * Core never walks parent dirs or other repos. Does not import common/src (layer rule).
 */
import { readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { installCatalogRows, installProviderBridge, installProviderEndpoints } from '../../src/catalog-install';

/** Self-contained catalog dir for core tests (see test/fixture-catalog/README.md). */
export function resolveCoreTestCatalogDataDir(): string {
  return join(dirname(fileURLToPath(import.meta.url)), '../fixture-catalog');
}

const DATA_DIR = resolveCoreTestCatalogDataDir();
const CATALOG_PATH = join(DATA_DIR, 'model_prices_and_context_window.json');
const BRIDGE_PATH = join(DATA_DIR, 'ami-litellm-provider-bridge.json');
const PROVIDER_ENDPOINTS_PATH = join(DATA_DIR, 'provider_endpoints_support.json');

function readJson(path: string): Record<string, unknown> {
  return JSON.parse(readFileSync(path, 'utf8')) as Record<string, unknown>;
}

export function installBakedCatalogForCoreTests(): void {
  installCatalogRows(readJson(CATALOG_PATH));
  installProviderBridge(readJson(BRIDGE_PATH));
  installProviderEndpoints(readJson(PROVIDER_ENDPOINTS_PATH));
}
