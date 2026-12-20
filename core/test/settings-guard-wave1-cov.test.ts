import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { canOverride, filterManagedKeys, MANAGED_ONLY_KEYS, TIER_LOCKED_KEYS } from '../src/settings-guard';

// Wave-1 coverage: pins branch behavior that existing tests leave uncovered.
// Each test discriminates real guard behavior (would fail if the guard logic
// were removed/inverted), not just touches a line.

describe('canOverride — guard discrimination', () => {
  it('blocks a managed-only key even when overriding the lowest tier', () => {
    // If MANAGED_ONLY guard were removed this would wrongly return true.
    assert.equal(canOverride('processWrapper', 'cli', 'cli'), false);
  });

  it('allows a managed-only key set by managed over any existing tier', () => {
    assert.equal(canOverride('processWrapper', 'managed', 'cli'), true);
  });

  it('allows tier-locked downward (lower priority number overriding higher)', () => {
    // managed (0) overriding an existing local (3): 0 > 3 is false -> allowed.
    assert.equal(canOverride('maxTurns', 'managed', 'local'), true);
  });

  it('blocks tier-locked upward (higher priority number vs lower)', () => {
    // local (3) overriding existing global (1): 3 > 1 -> blocked.
    assert.equal(canOverride('maxTurns', 'local', 'global'), false);
  });
});

describe('filterManagedKeys — rejection vs passthrough', () => {
  it('rejects every managed-only key for a non-managed tier and keeps the rest', () => {
    const config = {
      allowManagedModsOnly: true,
      allowedMcpServers: ['a'],
      theme: 'dark',
      maxTurns: 10,
    };
    const { filtered, rejected } = filterManagedKeys(config, 'global');
    // theme and maxTurns are NOT managed-only, so they survive.
    assert.deepEqual(filtered, { theme: 'dark', maxTurns: 10 });
    assert.deepEqual(rejected.sort(), ['allowManagedModsOnly', 'allowedMcpServers']);
  });

  it('passes all keys through for the managed tier', () => {
    const config = { allowManagedModsOnly: true, theme: 'dark' };
    const { filtered, rejected } = filterManagedKeys(config, 'managed');
    assert.deepEqual(filtered, config);
    assert.deepEqual(rejected, []);
  });

  it('returns empty structures for empty config', () => {
    const { filtered, rejected } = filterManagedKeys({}, 'project');
    assert.deepEqual(filtered, {});
    assert.deepEqual(rejected, []);
  });
});

describe('constant sets are frozen contracts', () => {
  it('managed-only and tier-locked sets are disjoint', () => {
    for (const k of MANAGED_ONLY_KEYS) {
      assert.ok(!TIER_LOCKED_KEYS.has(k), `${k} must not be in both sets`);
    }
  });
});
