import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SECURITY_PATTERNS, type SecurityFinding } from '../src/code-security-patterns';

// ---------------------------------------------------------------------------
// Parity: additional insecure-pattern detectors + the new 'low' severity tier.
// Observable-behavior assertions only (call the real scanner).
// ---------------------------------------------------------------------------

describe('code-security-patterns parity :: new severity tier', () => {
  it('exposes at least one low-severity pattern', () => {
    // Discriminator for the re-applied fix: before it, no pattern was 'low'.
    assert.ok(SECURITY_PATTERNS.some(p => p.severity === 'low'));
  });

  it('every pattern severity is one of high|medium|low', () => {
    for (const p of SECURITY_PATTERNS) {
      assert.ok(['high', 'medium', 'low'].includes(p.severity), `${p.id}: ${p.severity}`);
    }
  });

  });

