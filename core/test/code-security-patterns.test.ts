import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SECURITY_PATTERNS } from '../src/code-security-patterns';

describe('SECURITY_PATTERNS', () => {
  it('has unique IDs', () => {
    const ids = SECURITY_PATTERNS.map(p => p.id);
    assert.equal(ids.length, new Set(ids).size, 'duplicate pattern IDs');
  });

  it('all have required fields', () => {
    for (const p of SECURITY_PATTERNS) {
      assert.ok(p.id, 'missing id');
      assert.ok(p.regex, 'missing regex');
      assert.ok(
        p.severity === 'high' || p.severity === 'medium' || p.severity === 'low',
        `invalid severity: ${p.severity}`,
      );
      assert.ok(p.message, 'missing message');
    }
  });
});

