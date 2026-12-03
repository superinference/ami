#!/usr/bin/env node
// Copy ui common/data catalog JSON into test/catalog-data for public ami CI.
// Run from the ui monorepo after update-model-catalog.mjs (or manually).
import { cpSync, existsSync, mkdirSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const CORE_ROOT = join(dirname(fileURLToPath(import.meta.url)), '..');
const MARKER = 'model_prices_and_context_window.json';
const FILES = [
  'model_prices_and_context_window.json',
  'ami-litellm-provider-bridge.json',
  'provider_endpoints_support.json',
];

function resolveCommonDataDir() {
  const fromEnv = process.env.AMI_COMMON_DATA_DIR?.trim();
  if (fromEnv && existsSync(join(fromEnv, MARKER))) return fromEnv;
  let dir = CORE_ROOT;
  for (let i = 0; i < 12; i++) {
    const candidate = join(dir, 'common', 'data');
    if (existsSync(join(candidate, MARKER))) return candidate;
    const parent = dirname(dir);
    if (parent === dir) break;
    dir = parent;
  }
  throw new Error(`Could not find common/data (${MARKER}); run from the ui monorepo or set AMI_COMMON_DATA_DIR`);
}

const src = resolveCommonDataDir();
const dest = join(CORE_ROOT, 'test/catalog-data');
mkdirSync(dest, { recursive: true });
for (const name of FILES) {
  cpSync(join(src, name), join(dest, name));
}
console.log(`Synced catalog mirror ${src} -> ${dest}`);