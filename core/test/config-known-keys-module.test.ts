import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  KNOWN_CONFIG_KEYS,
  detectIntendedConfigKeys,
  findUnknownConfigKeys,
  rawConfigContainsKey,
  suggestKnownConfigKey,
} from '../src/config-known-keys';
import {
  backupCorruptConfig,
  findMostRecentBackup,
  loadConfigFileChecked,
} from '../src/config-load-file-checked';

describe('config-known-keys (direct module)', () => {
  it('flags unknown keys and suggests near-misses', () => {
    assert.deepEqual(findUnknownConfigKeys({ modle: 'x' } as never), ['modle']);
    assert.equal(suggestKnownConfigKey('modle'), 'model');
    assert.equal(suggestKnownConfigKey('model'), undefined);
  });

  it('detects intended keys in broken JSONC via raw scan', () => {
    const raw = '{ "safeMode": true, "modle": "bad" ';
    assert.ok(rawConfigContainsKey(raw, 'safeMode'));
    assert.deepEqual(detectIntendedConfigKeys(raw), ['safeMode'].filter(k => KNOWN_CONFIG_KEYS.has(k)));
  });
});

describe('config-load-file-checked (direct module)', () => {
  it('returns null without diagnostic when config path is absent', () => {
    const missing = path.join(os.tmpdir(), `ami-missing-cfg-${process.pid}-${Date.now()}.json`);
    const out = loadConfigFileChecked(missing);
    assert.equal(out.config, null);
    assert.equal(out.diagnostic, undefined);
  });

  it('dedupes identical corrupt quarantine backups', () => {
    const dir = fs.mkdtempSync(path.join(process.cwd(), 'tmp-config-load-'));
    const cfg = path.join(dir, 'config.json');
    const broken = '{ not json';
    try {
      const bak1 = backupCorruptConfig(cfg, broken);
      const bak2 = backupCorruptConfig(cfg, broken);
      assert.ok(bak1);
      assert.equal(bak1, bak2);
      assert.equal(findMostRecentBackup(cfg), bak1);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});