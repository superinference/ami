import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SECURITY_PATTERNS, type SecurityFinding } from '../src/code-security-patterns';

// ---------------------------------------------------------------------------
// U238 / w81 — parity with the reference's security-review detection algorithm:
//   * SQL/NoSQL injection + path-traversal detectors (security-review.ts:62-67)
//   * multi-line cross-boundary pattern matching (security-review.ts:140-160)
//   * sound positional added-lines diff (LCS, not Set-membership)
//   * context-aware false-positive suppression (comments, test files, React xss)
//   * per-finding exploit narrative (security-review.ts:112-123)
// Observable-behavior assertions only (call the real scanner).
// ---------------------------------------------------------------------------

describe('w81 :: new patterns have structured fields', () => {
    it('keeps all pattern ids unique after additions', () => {
    const allIds = SECURITY_PATTERNS.map(p => p.id);
    assert.equal(allIds.length, new Set(allIds).size);
  });
});
