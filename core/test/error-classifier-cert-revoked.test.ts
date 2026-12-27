import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { classifyError } from '../src/error-classifier';
import { friendlyErrorMessage } from '../src/error-classifier-friendly-error-message';
import { formatSslError } from '../src/provider-generate-text-to-stream-adapter';

// A revoked certificate must get revocation-specific advice, not the generic
// "SSL/TLS certificate error" line or a hint to trust another CA, also when
// the TLS code sits only on the error (or its cause) under a generic message.
function revokedUnder(message: string, onCause: boolean): Error {
  const tls = Object.assign(new Error('certificate status check failed'), { code: 'CERT_REVOKED' });
  return onCause
    ? Object.assign(new Error(message), { cause: tls })
    : Object.assign(new Error(message), { code: 'CERT_REVOKED' });
}

describe('CERT_REVOKED gets a specific, actionable message', () => {
  for (const onCause of [true, false]) {
    it(`friendly message names the revocation (code on ${onCause ? 'cause' : 'error'})`, () => {
      const c = classifyError(revokedUnder('fetch failed', onCause));
      assert.equal(c.category, 'ssl_error');
      const msg = friendlyErrorMessage(c);
      assert.match(msg, /revoked/);
      assert.doesNotMatch(msg, /NODE_TLS_REJECT_UNAUTHORIZED=0/);
    });
  }

  it('the provider fail-fast message does not suggest trusting another CA', () => {
    const msg = formatSslError('fetch failed', 'CERT_REVOKED');
    assert.match(msg, /revoked/);
    assert.match(msg, /do not bypass/i);
    assert.doesNotMatch(msg, /NODE_EXTRA_CA_CERTS/);
  });

  it('the provider message spots a revocation from the text alone', () => {
    assert.match(formatSslError('certificate revoked'), /do not bypass/i);
  });

  it('other TLS failures keep the CA/mTLS remedies', () => {
    assert.match(formatSslError('self signed certificate', 'DEPTH_ZERO_SELF_SIGNED_CERT'), /NODE_EXTRA_CA_CERTS/);
  });
});
