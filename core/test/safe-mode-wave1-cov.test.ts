import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { shouldEnableSafeMode } from '../src/safe-mode';

// Wave 1 coverage: pin remaining uncovered branches in safe-mode.ts.
// Each test asserts real guard behavior so a deleted/weakened guard would fail it.

describe('shouldEnableSafeMode — branch variants', () => {
  // untrustedProject true must win regardless of other (falsy) indicators.
  it('untrustedProject true short-circuits before clone/override checks', () => {
    assert.equal(shouldEnableSafeMode('/repo', {
      untrustedProject: true,
      clonedFromUnknown: false,
      hasPromptOverride: false,
      hasUntrustedMcp: false,
    }), true);
  });

  // untrustedProject false, clonedFromUnknown true → second guard fires.
  it('clonedFromUnknown true fires when untrustedProject is false', () => {
    assert.equal(shouldEnableSafeMode('/repo', {
      untrustedProject: false,
      clonedFromUnknown: true,
    }), true);
  });

  // hasPromptOverride true but hasUntrustedMcp explicitly undefined → && right
  // operand is evaluated and falsy → no safe mode. (override alone is not enough)
  it('hasPromptOverride true with hasUntrustedMcp undefined does NOT enable', () => {
    assert.equal(shouldEnableSafeMode('/repo', {
      hasPromptOverride: true,
      hasUntrustedMcp: undefined,
    }), false);
  });

  // hasPromptOverride undefined (falsy) short-circuits && before mcp is read.
  it('hasPromptOverride undefined short-circuits even with untrusted mcp', () => {
    assert.equal(shouldEnableSafeMode('/repo', {
      hasPromptOverride: undefined,
      hasUntrustedMcp: true,
    }), false);
  });

  // Both true → enable via the compound guard (right operand truthy).
  it('both prompt override and untrusted mcp true enables safe mode', () => {
    assert.equal(shouldEnableSafeMode('/repo', {
      hasPromptOverride: true,
      hasUntrustedMcp: true,
    }), true);
  });
});

