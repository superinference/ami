import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PROTECTED_EVENTS, PASSTHROUGH_EVENTS, HOOK_TIERS, isProtectedEvent, canHookEvent, type HookRegistration } from '../src/hook-protection';

describe('PROTECTED_EVENTS', () => {
  it('contains session.compact', () => {
    assert.ok(PROTECTED_EVENTS.has('session.compact'));
  });
  it('contains prompt.compose', () => {
    assert.ok(PROTECTED_EVENTS.has('prompt.compose'));
  });
  it('contains prompt.section', () => {
    assert.ok(PROTECTED_EVENTS.has('prompt.section'));
  });
  it('contains prompt.context', () => {
    assert.ok(PROTECTED_EVENTS.has('prompt.context'));
  });
  it('contains prompt.attachment', () => {
    assert.ok(PROTECTED_EVENTS.has('prompt.attachment'));
  });
  it('contains settings.read', () => {
    assert.ok(PROTECTED_EVENTS.has('settings.read'));
  });
});

describe('PASSTHROUGH_EVENTS', () => {
  it('contains prompt.submit', () => {
    assert.ok(PASSTHROUGH_EVENTS.has('prompt.submit'));
  });
  it('contains tool.call', () => {
    assert.ok(PASSTHROUGH_EVENTS.has('tool.call'));
  });
  it('contains turn.start', () => {
    assert.ok(PASSTHROUGH_EVENTS.has('turn.start'));
  });
  it('contains command.run', () => {
    assert.ok(PASSTHROUGH_EVENTS.has('command.run'));
  });
});

describe('isProtectedEvent', () => {
  it('returns true for protected events', () => {
    assert.equal(isProtectedEvent('session.compact'), true);
    assert.equal(isProtectedEvent('prompt.compose'), true);
    assert.equal(isProtectedEvent('settings.read'), true);
  });
  it('returns false for passthrough events', () => {
    assert.equal(isProtectedEvent('prompt.submit'), false);
    assert.equal(isProtectedEvent('tool.call'), false);
  });
  it('returns false for unknown events', () => {
    assert.equal(isProtectedEvent('custom.event'), false);
    assert.equal(isProtectedEvent(''), false);
  });
});

describe('canHookEvent', () => {
  it('allows builtin on protected events', () => {
    assert.equal(canHookEvent('session.compact', 'builtin'), true);
  });
  it('allows prepend on protected events', () => {
    assert.equal(canHookEvent('session.compact', 'prepend'), true);
  });
  it('denies user on protected events', () => {
    assert.equal(canHookEvent('session.compact', 'user'), false);
    assert.equal(canHookEvent('prompt.compose', 'user'), false);
    assert.equal(canHookEvent('settings.read', 'user'), false);
  });
  it('allows user on passthrough events', () => {
    assert.equal(canHookEvent('prompt.submit', 'user'), true);
    assert.equal(canHookEvent('tool.call', 'user'), true);
  });
  it('allows append on protected events', () => {
    assert.equal(canHookEvent('session.compact', 'append'), true);
  });
  it('allows core on protected events', () => {
    assert.equal(canHookEvent('prompt.compose', 'core'), true);
  });
  it('allows all tiers on unknown events', () => {
    assert.equal(canHookEvent('custom.event', 'user'), true);
    assert.equal(canHookEvent('custom.event', 'builtin'), true);
  });
});

describe('HOOK_TIERS', () => {
  it('contains all 5 tiers', () => {
    assert.equal(HOOK_TIERS.length, 5);
    assert.ok(HOOK_TIERS.includes('builtin'));
    assert.ok(HOOK_TIERS.includes('prepend'));
    assert.ok(HOOK_TIERS.includes('user'));
    assert.ok(HOOK_TIERS.includes('append'));
    assert.ok(HOOK_TIERS.includes('core'));
  });

  it('is ordered by priority (builtin first, core last)', () => {
    assert.equal(HOOK_TIERS[0], 'builtin');
    assert.equal(HOOK_TIERS[HOOK_TIERS.length - 1], 'core');
  });
});
