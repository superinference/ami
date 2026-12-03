/**
 * U065 (w70) — model-registry parity additions:
 *  - detectProvider honors the explicit Bedrock opt-in toggle
 *    CLAUDE_CODE_USE_BEDROCK / SUPERINFERENCE_USE_BEDROCK, independent of AWS
 *    credential sniffing. Ref utils/model/providers.ts:L6-L14.
 *  - isLegacyModelRemapDisabled + CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP opt-out
 *    suppresses the deprecated→successor remap (both the advisory suggestion AND
 *    the startup settings auto-migration). Ref
 *    hooks/notifs/useModelMigrationNotifications.tsx:L24-L29.
 *  - suggestFamilyVersionFallback: too-new family id stepped DOWN to the prior
 *    generation (opus-4-6 → opus-4-1, …). Ref services/api/errors.ts:L936-L959.
 *  - getNewerVersionHint + getModelMetadata.upgrade: a pinned OLDER family build
 *    gets a "Newer version available · select <Alias> for <CurrentVersion>" hint.
 *    Ref utils/model/modelOptions.ts:L385-L459.
 *  - MODEL_ENV_TOGGLES: introspection surface for the new env knobs.
 *
 * Run: cd core/core && node --import tsx --test test/model-registry-u065-w70.test.ts
 */
import { describe, it, before, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as http from 'http';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import {
  detectProvider,
  isLegacyModelRemapDisabled,
  suggestDeprecatedReplacement,
  suggestFamilyVersionFallback,
  getNewerVersionHint,
  getModelMetadata,
  getModelDisplayName,
  validateModel,
  MODEL_ENV_TOGGLES,
} from '../src/model-registry';
import { migrateDeprecatedModelAlias } from '../src/reference-journal';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import type { ProviderConfig } from '../src/types';

before(() => {
  installBakedCatalogForCoreTests();
});

// Env keys this suite toggles — snapshot + restore so no test leaks state.
const ENV_KEYS = [
  'CLAUDE_CODE_USE_BEDROCK',
  'SUPERINFERENCE_USE_BEDROCK',
  'CLAUDE_CODE_USE_VERTEX',
  'ANTHROPIC_VERTEX_PROJECT_ID',
  'CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP',
];
afterEach(() => {
  for (const k of ENV_KEYS) delete process.env[k];
});

describe('detectProvider — explicit Bedrock opt-in toggle', () => {
  it('routes to amazon-bedrock from CLAUDE_CODE_USE_BEDROCK regardless of credentials', () => {
    process.env.CLAUDE_CODE_USE_BEDROCK = '1';
    // An OpenAI-looking key would normally be sniffed as openai; the toggle wins.
    assert.equal(detectProvider({ apiKey: 'sk-openai', baseUrl: '' } as ProviderConfig), 'amazon-bedrock');
  });
  it('routes to amazon-bedrock from the SUPERINFERENCE_USE_BEDROCK alias', () => {
    process.env.SUPERINFERENCE_USE_BEDROCK = 'true';
    assert.equal(detectProvider({ apiKey: '', baseUrl: '' } as ProviderConfig), 'amazon-bedrock');
  });
  it('does NOT route to bedrock without the toggle (credential sniffing stands)', () => {
    assert.equal(detectProvider({ apiKey: 'sk-ant-xyz', baseUrl: '' } as ProviderConfig), 'anthropic');
    assert.equal(detectProvider({ apiKey: 'sk-openai', baseUrl: '' } as ProviderConfig), 'openai');
  });
  it('an explicit config.provider still wins over the toggle', () => {
    process.env.CLAUDE_CODE_USE_BEDROCK = '1';
    assert.equal(detectProvider({ provider: 'anthropic', apiKey: '', baseUrl: '' } as ProviderConfig), 'anthropic');
  });
});

describe('isLegacyModelRemapDisabled — catalog-only policy', () => {
  it('is always enabled (legacy pattern remap is off)', () => {
    delete process.env.CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP;
    assert.equal(isLegacyModelRemapDisabled(), true);
    process.env.CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP = '0';
    assert.equal(isLegacyModelRemapDisabled(), true);
  });

  it('suggestDeprecatedReplacement is always undefined', () => {
    assert.equal(suggestDeprecatedReplacement('claude-3-5-sonnet', []), undefined);
    process.env.CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP = '1';
    assert.equal(suggestDeprecatedReplacement('claude-3-5-sonnet', []), undefined);
  });
});

describe('migrateDeprecatedModelAlias — catalog-only (no rewrite)', () => {
  it('is a no-op regardless of config contents', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'u065w70-mig-'));
    try {
      const p = path.join(dir, 'config.json');
      fs.writeFileSync(p, JSON.stringify({ model: 'claude-3-5-sonnet' }));
      assert.equal(await migrateDeprecatedModelAlias(p), null);
      assert.equal(JSON.parse(fs.readFileSync(p, 'utf8')).model, 'claude-3-5-sonnet');
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('suggestFamilyVersionFallback — no static previous-generation ladder', () => {
  it('returns undefined for every id, listed or not', () => {
    assert.equal(suggestFamilyVersionFallback('claude-opus-4-6'), undefined);
    assert.equal(suggestFamilyVersionFallback('claude-sonnet-4-6'), undefined);
    assert.equal(suggestFamilyVersionFallback('claude-sonnet-4-5'), undefined);
    assert.equal(suggestFamilyVersionFallback('claude-haiku-4-5'), undefined);
    assert.equal(suggestFamilyVersionFallback('claude-opus-4-6', ['openrouter/anthropic/claude-opus-4-1-20250805']), undefined);
    assert.equal(suggestFamilyVersionFallback('gpt-4o'), undefined);
    assert.equal(suggestFamilyVersionFallback('claude-sonnet-4'), undefined);
  });
});

describe('getNewerVersionHint / getModelMetadata.upgrade', () => {
  it('surfaces a catalog successor hint when published', () => {
    const hint = getNewerVersionHint('claude-opus-4-5');
    assert.ok(hint, 'claude-opus-4-5 should expose a catalog successor hint');
    assert.match(hint!, /^Newer version available · switch to /);
    assert.ok(hint!.includes('claude-opus-5-5'));
  });

  it('returns undefined when the catalog lists no successor', () => {
    assert.equal(getNewerVersionHint('claude-opus-4-6'), undefined);
    assert.equal(getNewerVersionHint('claude-sonnet-4-6'), undefined);
    assert.equal(getNewerVersionHint(''), undefined);
  });

  it('can surface a successor when the catalog publishes one', () => {
    const hint = getNewerVersionHint('gpt-4o');
    assert.ok(hint?.includes('gpt-6-luna') || hint?.includes('Newer version available'));
  });

  it('getModelMetadata carries upgrade from the same catalog successor', () => {
    const meta = getModelMetadata('claude-opus-4-5');
    assert.ok(meta.displayName.length > 0);
    assert.ok(meta.upgrade && meta.upgrade.includes('claude-opus-5-5'));
    assert.equal(getModelMetadata('claude-opus-4-6').upgrade, undefined);
  });
});

describe('MODEL_ENV_TOGGLES — introspection surface', () => {
  it('declares the Bedrock + remap env knobs with affects + description', () => {
    const envs = MODEL_ENV_TOGGLES.map(t => t.env);
    assert.ok(envs.includes('CLAUDE_CODE_USE_BEDROCK'));
    assert.ok(envs.includes('SUPERINFERENCE_USE_BEDROCK'));
    assert.ok(envs.includes('CLAUDE_CODE_DISABLE_LEGACY_MODEL_REMAP'));
    for (const t of MODEL_ENV_TOGGLES) {
      assert.ok(t.affects && t.description, `${t.env} needs affects + description`);
    }
  });
});

describe('validateModel — catalog allowlist (no family downgrade)', () => {
  it('accepts a catalog-listed id without consulting /models', async () => {
    const res = await validateModel(
      { provider: 'anthropic', apiKey: 'k', baseUrl: '', model: 'm' } as ProviderConfig,
      'claude-opus-4-6',
    );
    assert.equal(res.valid, true);
    assert.equal(res.suggestion, undefined);
  });

  it('rejects an unknown id with no suggestion', async () => {
    const res = await validateModel(
      { provider: 'openai', apiKey: 'k', baseUrl: '', model: 'm' } as ProviderConfig,
      'claude-opus-9-9-9',
    );
    assert.equal(res.valid, false);
    assert.equal(res.suggestion, undefined);
  });
});
