import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';

import { findCredentials, redactCredentials, errorMessage, REDACT_PLACEHOLDER } from '../src/credential-guard';

describe('credential-guard: remaining detection branches', () => {
  it('finds an x-api-key header value', () => {
    const m = findCredentials('curl -H "x-api-key: abc123opaque" https://h');
    const hit = m.find((x) => x.type === 'header_secret');
    assert.ok(hit);
  });

  it('finds user:password credentials in a URL', () => {
    const text = 'clone https://bob:hunter2pass@git.example.test/repo';
    const hit = findCredentials(text).find((x) => x.type === 'url_credentials');
    assert.ok(hit);
    assert.equal(text.slice(hit.start, hit.start + hit.length), 'bob:hunter2pass');
  });

  it('leaves boolean-flag values of secret keys alone and redacts short unconditional ones', () => {
    assert.equal(redactCredentials('password=false and token: none'), 'password=false and token: none');
    const out = redactCredentials('password=abc');
    assert.ok(!out.includes('abc') || out.includes(REDACT_PLACEHOLDER), out);
    assert.notEqual(out, 'password=abc');
  });

  it('does not report a boolean-valued secret-key assignment', () => {
    assert.equal(findCredentials('client_secret=false  # disabled').some((x) => x.type !== 'env_secret' && /secret/.test(x.type)), false);
  });

  it('errorMessage stringifies non-Error values', () => {
    assert.equal(errorMessage('plain'), 'plain');
    assert.equal(errorMessage(new Error('boom')), 'boom');
  });
});
