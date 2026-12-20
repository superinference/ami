import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { isBlockedInSafeMode, isPartiallyBlocked, shouldEnableSafeMode } from '../src/safe-mode';
import type { BlockedResource } from '../src/safe-mode';

describe('isBlockedInSafeMode', () => {
  it('returns true for prompt_override', () => {
    assert.equal(isBlockedInSafeMode('prompt_override'), true);
  });

  it('returns true for project_memory', () => {
    assert.equal(isBlockedInSafeMode('project_memory'), true);
  });

  it('returns true for project_skills', () => {
    assert.equal(isBlockedInSafeMode('project_skills'), true);
  });

  it('returns true for mcp_servers', () => {
    assert.equal(isBlockedInSafeMode('mcp_servers'), true);
  });

  it('returns true for hooks', () => {
    assert.equal(isBlockedInSafeMode('hooks'), true);
  });

  it('returns true for plugins', () => {
    assert.equal(isBlockedInSafeMode('plugins'), true);
  });

  it('returns false for project_config (partially blocked)', () => {
    assert.equal(isBlockedInSafeMode('project_config'), false);
  });
});

describe('isPartiallyBlocked', () => {
  it('returns true for project_config', () => {
    assert.equal(isPartiallyBlocked('project_config'), true);
  });

  it('returns false for prompt_override', () => {
    assert.equal(isPartiallyBlocked('prompt_override'), false);
  });

  it('returns false for plugins', () => {
    assert.equal(isPartiallyBlocked('plugins'), false);
  });
});

describe('shouldEnableSafeMode', () => {
  it('returns true for untrusted project', () => {
    assert.equal(shouldEnableSafeMode('/tmp', { untrustedProject: true }), true);
  });

  it('returns true for unknown clone', () => {
    assert.equal(shouldEnableSafeMode('/tmp', { clonedFromUnknown: true }), true);
  });

  it('returns false with no indicators', () => {
    assert.equal(shouldEnableSafeMode('/tmp', {}), false);
  });

  it('returns false with all indicators false', () => {
    assert.equal(shouldEnableSafeMode('/tmp', {
      untrustedProject: false,
      clonedFromUnknown: false,
      hasPromptOverride: false,
      hasUntrustedMcp: false,
    }), false);
  });

  it('returns true for combined override + untrusted mcp', () => {
    assert.equal(shouldEnableSafeMode('/tmp', {
      hasPromptOverride: true,
      hasUntrustedMcp: true,
    }), true);
  });

  it('returns false for override alone', () => {
    assert.equal(shouldEnableSafeMode('/tmp', { hasPromptOverride: true }), false);
  });

  it('returns false for untrusted mcp alone', () => {
    assert.equal(shouldEnableSafeMode('/tmp', { hasUntrustedMcp: true }), false);
  });
});

