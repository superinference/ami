/**
 * Behavioral gate for config.ts hand-extraction wave (fs hooks, JSONC parse, managed policy).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'path';
import { parseJsonc, clearJsoncParseCache } from '../src/config-parse-jsonc';
import { fsHooks, jsonHooks } from '../src/config-fs-hooks';
import { getManagedConfigPath, getManagedDropInDir } from '../src/config-managed-policy-paths';
import { loadManagedConfig, clearManagedConfigCache } from '../src/config-managed-policy-load';
import { resetConfigCache } from '../src/config';

describe('config split chunks', () => {
  it('parseJsonc strips JSONC comments and memoizes identical input', () => {
    const raw = '{ "model": "x" // comment\n}';
    const a = parseJsonc(raw) as { model: string };
    const b = parseJsonc(raw) as { model: string };
    assert.equal(a.model, 'x');
    assert.notEqual(a, b, 'callers receive independent clones');
    clearJsoncParseCache();
  });

  it('fsHooks and jsonHooks default to real fs/JSON.parse', () => {
    assert.equal(typeof fsHooks.readFileSync, 'function');
    assert.equal((jsonHooks.parse('{"ok":true}') as { ok: boolean }).ok, true);
  });

  it('getManagedConfigPath and drop-in dir resolve consistently', () => {
    const base = getManagedConfigPath();
    assert.ok(base.includes('config.json'));
    assert.equal(getManagedDropInDir(), path.join(path.dirname(base), 'config.d'));
  });

  it('resetConfigCache runs without throwing after a managed read attempt', () => {
    clearManagedConfigCache();
    loadManagedConfig();
    resetConfigCache();
    assert.equal(loadManagedConfig(), null);
  });
});