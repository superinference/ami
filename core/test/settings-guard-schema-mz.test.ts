import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { TIER_LOCKED_KEYS, getSettingsJSONSchema } from '../src/settings-guard';

describe('settings schema: a key both managed-only and tier-locked', () => {
  it('keeps the managed flag and adds tierLocked', () => {
    TIER_LOCKED_KEYS.add('disableAllHooks');
    try {
      const p = getSettingsJSONSchema().properties.disableAllHooks;
      assert.equal(p.managed, true);
      assert.equal(p.tierLocked, true);
      assert.equal(getSettingsJSONSchema().properties.maxTurns.managed, undefined);
    } finally {
      TIER_LOCKED_KEYS.delete('disableAllHooks');
    }
  });
});
