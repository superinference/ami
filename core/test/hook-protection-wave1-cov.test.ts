import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PROTECTED_EVENTS, PASSTHROUGH_EVENTS, isProtectedEvent, canHookEvent, type HookTier, type HookRegistration } from '../src/hook-protection';

const ALL_TIERS: HookTier[] = ['builtin', 'prepend', 'user', 'append', 'core'];

describe('canHookEvent — protected-event guard is exact-match (no bypass via case/whitespace)', () => {
  it('blocks ONLY the user tier for every protected event; all other tiers pass', () => {
    for (const event of PROTECTED_EVENTS) {
      for (const tier of ALL_TIERS) {
        const expected = tier !== 'user';
        assert.equal(
          canHookEvent(event, tier),
          expected,
          `tier=${tier} on protected event=${event} should be ${expected}`,
        );
      }
    }
  });

  it('case-variation does NOT make a protected name count as protected (exact match), so a user hook on the mutated string is NOT the real protected event', () => {
    // SECURITY: 'Session.Compact' / 'SESSION.COMPACT' are distinct strings. The guard
    // must treat them as unprotected custom events — they are NOT aliases that let a
    // user-tier hook intercept the real 'session.compact' dispatch.
    for (const mutated of ['Session.Compact', 'SESSION.COMPACT', 'session.Compact']) {
      assert.equal(isProtectedEvent(mutated), false, `${mutated} must not be protected`);
      assert.equal(canHookEvent(mutated, 'user'), true, `${mutated} is a different event`);
    }
    // The real, exactly-cased event stays locked for user tier.
    assert.equal(canHookEvent('session.compact', 'user'), false);
  });

  it('whitespace/padding variants of a protected name are NOT protected (exact match)', () => {
    for (const mutated of [' session.compact', 'session.compact ', 'session.compact\t', '\nsession.compact']) {
      assert.equal(isProtectedEvent(mutated), false, `"${mutated}" must not match`);
      assert.equal(canHookEvent(mutated, 'user'), true);
    }
    assert.equal(canHookEvent('session.compact', 'user'), false);
  });

  it('a passthrough event with a protected-looking suffix is not confused for protected', () => {
    // substring / prefix tricks must not trip the Set membership check
    assert.equal(isProtectedEvent('xsession.compact'), false);
    assert.equal(isProtectedEvent('session.compact.extra'), false);
    assert.equal(canHookEvent('session.compact.extra', 'user'), true);
  });

  it('PROTECTED_EVENTS and PASSTHROUGH_EVENTS are disjoint', () => {
    for (const e of PASSTHROUGH_EVENTS) {
      assert.equal(PROTECTED_EVENTS.has(e), false, `${e} must not be in both sets`);
      assert.equal(canHookEvent(e, 'user'), true, `passthrough ${e} must allow user tier`);
    }
  });
});

