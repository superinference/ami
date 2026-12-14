import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { CONFIG_KEY_DESCRIPTIONS, POLICY_KEY_DESCRIPTIONS, describeSettingsKey } from '../src/config-key-descriptions';
import { KNOWN_CONFIG_KEYS, getConfigJSONSchema } from '../src/config-known-keys';
import { getSettingsJSONSchema } from '../src/settings-guard';

describe('settings key descriptions', () => {
  it('describes every recognized config key', () => {
    const missing = [...KNOWN_CONFIG_KEYS].filter((k) => k !== '$schema' && describeSettingsKey(k) === '');
    assert.deepEqual(missing, []);
  });

  it('describes every governed policy key, from either table', () => {
    const missing = Object.keys(getSettingsJSONSchema().properties).filter((k) => describeSettingsKey(k) === '');
    assert.deepEqual(missing, []);
  });

  it('puts the description of each key into both JSON Schemas', () => {
    for (const [k, p] of Object.entries(getConfigJSONSchema().properties)) {
      assert.equal(p.description, CONFIG_KEY_DESCRIPTIONS[k as keyof typeof CONFIG_KEY_DESCRIPTIONS], k);
    }
    for (const [k, p] of Object.entries(getSettingsJSONSchema().properties)) {
      assert.ok(p.description?.startsWith(describeSettingsKey(k)), k);
    }
  });

  it('says in the settings schema when a value cannot be overridden or runs a command', () => {
    const props = getSettingsJSONSchema().properties;
    assert.match(props.maxTurns!.description!, /lower settings layer cannot override/);
    assert.match(props.apiKeyHelper!.description!, /runs a shell command/);
  });

  it('keeps policy-only keys out of the config table and returns empty for unknown keys', () => {
    for (const k of Object.keys(POLICY_KEY_DESCRIPTIONS)) assert.ok(!(k in CONFIG_KEY_DESCRIPTIONS), k);
    assert.equal(describeSettingsKey('notAKey'), '');
  });
});
