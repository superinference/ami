import { test } from 'node:test';
import assert from 'node:assert/strict';
import { isAbortError, extractNestedErrorMessage } from '../src/error-classifier-classified-error.ts';
import { classifySafetyCheckFailure, classifyError } from '../src/error-classifier.ts';
import { friendlyErrorMessage } from '../src/error-classifier-friendly-error-message.ts';

test('isAbortError: DOMException carrying ABORT_ERR code under another name', () => {
  class Renamed extends DOMException { override get name() { return 'Renamed'; } }
  const e = new Renamed('stopped', 'AbortError');
  assert.equal(e.code, DOMException.ABORT_ERR);
  assert.equal(isAbortError(e), true);
});

test('isAbortError: works when DOMException is unavailable', () => {
  const saved = globalThis.DOMException;
  (globalThis as { DOMException?: unknown }).DOMException = undefined;
  try {
    assert.equal(isAbortError({ message: 'request cancelled' }), true);
    assert.equal(isAbortError({ message: 7 }), false);
  } finally {
    globalThis.DOMException = saved;
  }
});

test('extractNestedErrorMessage: messages that sanitize to empty yield null', () => {
  assert.equal(extractNestedErrorMessage({ error: { error: { message: '<html><body></body></html>' }, message: '<html>x</html>' } }), null);
  assert.equal(extractNestedErrorMessage({ error: { message: 'mid' } }), 'mid');
});

test('classifySafetyCheckFailure: overflow is never retryable; duration kept', () => {
  const f = classifySafetyCheckFailure('prompt is too long: 300000 tokens > 200000 maximum', { durationMs: 12 });
  assert.equal(f.transcriptTooLong, true);
  assert.equal(f.retryable, false);
  assert.equal(f.durationMs, 12);
  const g = classifySafetyCheckFailure('HTTP 429 rate limit');
  assert.equal(g.transcriptTooLong, false);
  assert.equal(g.retryable, classifyError('HTTP 429 rate limit').retryable);
  assert.equal('durationMs' in g, false);
});

test('friendlyErrorMessage: revoked certificate wording', () => {
  const out = friendlyErrorMessage(classifyError(Object.assign(new Error('fetch failed'), { code: 'CERT_REVOKED' })));
  assert.match(out, /certificate has been revoked/);
});

import { sanitizeMessageHTML, normalizeErrorMessage, getPromptTooLongTokenGap, parseMaxTokensContextOverflow } from '../src/error-classifier-classified-error.ts';
import { getSSLErrorHint } from '../src/error-classifier-friendly-error-message.ts';
import { isMediaSizeError, getPdfPasswordProtectedErrorMessage, getPdfInvalidErrorMessage, getMediaSizeErrorMessage } from '../src/error-classifier-safety-classifier-failure.ts';

test('classified-error helpers: non-string and edge inputs', () => {
  assert.equal(sanitizeMessageHTML(5 as unknown as string), '');
  assert.equal(extractNestedErrorMessage(null), null);
  assert.equal(extractNestedErrorMessage('x'), null);
  const e = Object.assign(new Error('top'), { error: { message: 'inner' } });
  assert.equal(normalizeErrorMessage(e), 'inner');
  assert.equal(normalizeErrorMessage(undefined), '');
  assert.equal(normalizeErrorMessage(42), '42');
  assert.equal(getPromptTooLongTokenGap('prompt is too long: 100 tokens > 200 maximum'), undefined);
  assert.equal(getPromptTooLongTokenGap(7 as unknown as string), undefined);
  assert.equal(parseMaxTokensContextOverflow(3 as unknown as string), null);
  assert.equal(parseMaxTokensContextOverflow('input length and `max_tokens` exceed context limit: garbage'), null);
});

test('getSSLErrorHint: non-string and rejected/untrusted variants', () => {
  assert.equal(typeof getSSLErrorHint(undefined as unknown as string), 'string');
  for (const m of ['certificate rejected', 'certificate untrusted', 'CERT_UNTRUSTED']) {
    assert.match(getSSLErrorHint(m), /SSL|TLS|certificate/i);
  }
});

test('media-size helpers: all variants and modes', () => {
  for (const m of ['pdf could not be parsed', 'pdf not valid', 'request exceeds', 'request is too large', 'image is too large', 'image too large', 'password-protected', 'pdf too large']) {
    assert.equal(isMediaSizeError(m), true, m);
  }
  assert.equal(isMediaSizeError('pdf fine'), false);
  assert.equal(isMediaSizeError(undefined as unknown as string), false);
  assert.notEqual(getPdfPasswordProtectedErrorMessage(true), getPdfPasswordProtectedErrorMessage(false));
  assert.notEqual(getPdfInvalidErrorMessage(true), getPdfInvalidErrorMessage(false));
  assert.equal(getMediaSizeErrorMessage(undefined as unknown as string), undefined);
});

test('classifyError: budget without exceeded, certificate sub-variants', () => {
  assert.notEqual(classifyError('budget report ready').category, 'plan_limit');
  for (const w of ['expired', 'invalid', 'self-signed', 'verify', 'not yet valid', 'revoked', 'hostname', 'untrusted', 'rejected']) {
    assert.equal(classifyError(`certificate ${w}`).category, 'ssl_error', w);
  }
});
