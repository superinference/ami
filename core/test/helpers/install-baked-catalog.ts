/**
 * Loads catalog JSON into the installed-fact registry for core tests.
 * Uses AMI_COMMON_DATA_DIR when set (optional local override), else the
 * committed mirror at test/catalog-data. Core never walks parent dirs or
 * other repos. Does not import common/src (layer rule).
 */
import { existsSync, readFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { installCatalogRows, installProviderBridge, installProviderEndpoints } from '../../src/catalog-install';

const MARKER = 'model_prices_and_context_window.json';

/** Self-contained catalog dir for core tests (see test/catalog-data/). */
export function resolveCoreTestCatalogDataDir(): string {
  const fromEnv = process.env.AMI_COMMON_DATA_DIR?.trim();
  if (fromEnv && existsSync(join(fromEnv, MARKER))) {
    return fromEnv;
  }
  const bundled = join(dirname(fileURLToPath(import.meta.url)), '../catalog-data');
  if (!existsSync(join(bundled, MARKER))) {
    throw new Error(
      `Core test catalog missing at ${bundled} (${MARKER}). ` +
        'Refresh test/catalog-data from the ui repo (scripts/sync-core-test-catalog.mjs).',
    );
  }
  return bundled;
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
