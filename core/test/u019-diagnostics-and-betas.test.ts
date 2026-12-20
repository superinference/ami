import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { captureApiRequest, getLastApiRequests, resetApiRequestCache, MAX_CACHED_API_REQUESTS, logApiCall } from '../src/logger';
import { describeAnthropicBetas } from '../src/provider';
import {
  ONE_MILLION_CONTEXT_BETA,
  EXTENDED_CACHE_TTL_BETA,
} from '../src/provider';

// U019 G6: bounded ring buffer of the last N API requests (parity: the reference's
// dumpPrompts MAX_CACHED_REQUESTS cache). AMI previously kept only the single
// latest request; this keeps the most recent MAX_CACHED_API_REQUESTS for a
// bug-report / diagnostic surface.
// U019 G12: active/available Anthropic betas surfaced as introspectable metadata
// (parity: the reference's getSdkBetas session field).
describe('U019 G12: describeAnthropicBetas', () => {
  const saved = process.env.ANTHROPIC_BETAS;
  afterEach(() => {
    if (saved === undefined) delete process.env.ANTHROPIC_BETAS;
    else process.env.ANTHROPIC_BETAS = saved;
  });

  it('exposes a catalog of beta tokens each with an activation condition', () => {
    delete process.env.ANTHROPIC_BETAS;
    const { catalog, operatorBetas } = describeAnthropicBetas();
    assert.ok(Array.isArray(catalog) && catalog.length >= 2);
    for (const entry of catalog) {
      assert.ok(typeof entry.token === 'string' && entry.token.length > 0);
      assert.ok(typeof entry.condition === 'string' && entry.condition.length > 0);
    }
    const tokens = catalog.map((c) => c.token);
    assert.ok(tokens.includes(ONE_MILLION_CONTEXT_BETA), 'catalog must include the 1M-context beta');
    assert.ok(tokens.includes(EXTENDED_CACHE_TTL_BETA), 'catalog must include the extended-cache-ttl beta');
    assert.deepEqual(operatorBetas, [], 'no operator betas when ANTHROPIC_BETAS is unset');
  });

  it('reflects the ANTHROPIC_BETAS operator escape hatch', () => {
    process.env.ANTHROPIC_BETAS = 'my-custom-beta-2026-01-01, another-beta';
    const { operatorBetas } = describeAnthropicBetas();
    assert.deepEqual(operatorBetas, ['my-custom-beta-2026-01-01', 'another-beta']);
  });
});
