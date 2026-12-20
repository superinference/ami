import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SECURITY_PATTERNS, type SecurityFinding } from '../src/code-security-patterns';

// ---------------------------------------------------------------------------
// U238 parity (security-review.ts:69-74, 112-123):
//   (1) Hardcoded secrets / credential detection as a first-class HIGH category.
//   (2) Structured per-finding fields: `category` + separate `remediation`.
// Observable-behavior assertions only (call the real scanner).
// ---------------------------------------------------------------------------

describe('U238 :: structured finding fields (category + remediation)', () => {
  it('every pattern declares a non-empty category and remediation', () => {
    for (const p of SECURITY_PATTERNS) {
      assert.ok(p.category && p.category.length > 0, `${p.id}: missing category`);
      assert.ok(p.remediation && p.remediation.length > 0, `${p.id}: missing remediation`);
    }
  });

      });
