import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mergeConfigs, findUnknownConfigKeys, validateProjectConfigValues, type ProjectConfig } from '../src/config';

describe('permissionAutoAnswer / lspAutoInstall config keys', () => {
  it('are recognised (no unknown-key warning) and base-type validated', () => {
    const cfg = { permissionAutoAnswer: { answer: 'deny', seconds: 30 }, lspAutoInstall: 'always' } as ProjectConfig;
    assert.deepEqual(findUnknownConfigKeys(cfg as Record<string, unknown>), []);
    assert.deepEqual(validateProjectConfigValues(cfg as Record<string, unknown>).filter(d => /permissionAutoAnswer|lspAutoInstall/.test(JSON.stringify(d))), []);
    const bad = validateProjectConfigValues({ permissionAutoAnswer: 'allow', lspAutoInstall: 3 } as never);
    assert.ok(bad.length >= 2, 'wrong base types are reported');
  });
  it('merge copies them instead of dropping them, key-wise for the object', () => {
    const global = { permissionAutoAnswer: { answer: 'deny', seconds: 30 }, lspAutoInstall: 'never' } as ProjectConfig;
    const project = { permissionAutoAnswer: { seconds: 5 } } as ProjectConfig;
    const merged = mergeConfigs({}, {}, project, global);
    assert.deepEqual(merged.permissionAutoAnswer, { answer: 'deny', seconds: 5 });
    assert.equal(merged.lspAutoInstall, 'never');
    const higher = mergeConfigs({}, {}, { lspAutoInstall: "always" } as ProjectConfig, global);
    assert.equal(higher.lspAutoInstall, 'always');
  });
});
