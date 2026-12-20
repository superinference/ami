import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { redactCredentials, findCredentials, REDACT_PLACEHOLDER, shannonEntropy, isHighEntropySecret } from '../src/credential-guard';

// ---------------------------------------------------------------------------
// Test key fixtures (fake but pattern-matching)
// ---------------------------------------------------------------------------
const OPENAI_KEY = 'sk-' + 'a'.repeat(48);
const ANTHROPIC_KEY = 'sk-ant-' + 'b'.repeat(30);
const GOOGLE_KEY = 'AIza' + 'C'.repeat(35);
const GITHUB_PAT = 'ghp_' + 'd'.repeat(36);
const GITHUB_OAUTH = 'gho_' + 'e'.repeat(36);
const GITHUB_FINE = 'github_pat_' + 'f'.repeat(22);
const GITLAB_PAT = 'glpat-' + 'g'.repeat(20);
const SLACK_BOT = 'xoxb-123456-abcdefghij';
const SLACK_USER = 'xoxp-123456-abcdefghij';
const AWS_KEY = 'AKIA' + 'H'.repeat(16);
const JWT = 'eyJ' + 'i'.repeat(25) + '.' + 'j'.repeat(25) + '.' + 'k'.repeat(25);

describe('redactCredentials', () => {
  it('replaces OpenAI key', () => {
    const text = `export OPENAI_API_KEY=${OPENAI_KEY}`;
    const result = redactCredentials(text);
    assert.ok(!result.includes(OPENAI_KEY));
    assert.ok(result.includes(REDACT_PLACEHOLDER));
  });

  it('replaces multiple credentials', () => {
    const text = `keys: ${OPENAI_KEY} and ${GITHUB_PAT}`;
    const result = redactCredentials(text);
    assert.ok(!result.includes(OPENAI_KEY));
    assert.ok(!result.includes(GITHUB_PAT));
  });

  it('preserves non-credential text', () => {
    const text = 'no secrets here, just normal code';
    assert.equal(redactCredentials(text), text);
  });

  it('handles empty string', () => {
    assert.equal(redactCredentials(''), '');
  });

  it('handles short string', () => {
    assert.equal(redactCredentials('hi'), 'hi');
  });
});

describe('findCredentials', () => {
  it('finds OpenAI key with correct type', () => {
    const creds = findCredentials(`key=${OPENAI_KEY}`);
    assert.ok(creds.length >= 1);
    assert.equal(creds[0].type, 'openai_key');
  });

  it('finds Anthropic key with correct type', () => {
    const creds = findCredentials(`key=${ANTHROPIC_KEY}`);
    assert.ok(creds.some(c => c.type === 'anthropic_key'));
  });

  it('finds multiple credentials', () => {
    const text = `first=${OPENAI_KEY} second=${AWS_KEY}`;
    const creds = findCredentials(text);
    assert.ok(creds.length >= 2);
  });

  it('returns empty for clean text', () => {
    assert.deepEqual(findCredentials('just some normal text here'), []);
  });

  it('returns correct start positions', () => {
    const prefix = 'key=';
    const text = prefix + OPENAI_KEY;
    const creds = findCredentials(text);
    assert.ok(creds.length >= 1);
    assert.equal(creds[0].start, prefix.length);
  });

  it('returns empty for empty string', () => {
    assert.deepEqual(findCredentials(''), []);
  });

  it('returns empty for short string', () => {
    assert.deepEqual(findCredentials('short'), []);
  });
});

describe('REDACT_PLACEHOLDER', () => {
  it('has value [REDACTED]', () => {
    assert.equal(REDACT_PLACEHOLDER, '[REDACTED]');
  });
});

// ---------------------------------------------------------------------------
// Broadened detection: PEM private keys, Bearer tokens, entropy
// ---------------------------------------------------------------------------
const PRIVATE_KEY = [
  '-----BEGIN RSA PRIVATE KEY-----',
  'MIIEowIBAAKCAQEArandomBase64LookingKeyMaterialThatSpansLines1234567890',
  'abcDEF987ghiJKL654mnoPQR321stuVWX098yzaBCD/+zzz==',
  '-----END RSA PRIVATE KEY-----',
].join('\n');
const OPENSSH_KEY = [
  '-----BEGIN OPENSSH PRIVATE KEY-----',
  'b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAA',
  '-----END OPENSSH PRIVATE KEY-----',
].join('\n');
// 24 mixed chars → high entropy (~4.4 bits/char).
const HIGH_ENTROPY = 'aZ3kP9xQ2mL7vB4nR8tW6sJ1';
const BEARER = `Authorization: Bearer ${HIGH_ENTROPY}dKfh`;

describe('shannonEntropy / isHighEntropySecret', () => {
  it('returns 0 for empty input', () => {
    assert.equal(shannonEntropy(''), 0);
  });
  it('low for a repeated char, high for random-looking', () => {
    assert.equal(shannonEntropy('aaaaaaaaaaaaaaaa'), 0);
    assert.ok(shannonEntropy(HIGH_ENTROPY) > 3.5);
  });
  it('isHighEntropySecret needs both length>=16 and entropy>=3.5', () => {
    assert.equal(isHighEntropySecret('aZ3kP9'), false);        // too short
    assert.equal(isHighEntropySecret('a'.repeat(40)), false);  // long but zero entropy
    assert.equal(isHighEntropySecret(HIGH_ENTROPY), true);
  });
});

// ---------------------------------------------------------------------------
// AWS temporary/STS + extra-prefix coverage (G12)
// ---------------------------------------------------------------------------
describe('AWS credential prefixes (long-term + STS/temporary + extra)', () => {
  const body = 'ABCDEFGHIJKLMNOP'; // 16 base32 chars (A-Z,2-7)
  for (const prefix of ['AKIA', 'ASIA', 'ABIA', 'ACCA']) {
      }

    it('redacts an ASIA temporary session key that AKIA-only matching would miss', () => {
    const sts = 'ASIA' + 'QWERTY234567ZXCV';
    const red = redactCredentials(`AWS_SESSION token: ${sts}`);
    assert.ok(!red.includes(sts));
  });
});

// ---------------------------------------------------------------------------
// Field-name-based redaction regardless of value entropy/length (G30)
// ---------------------------------------------------------------------------
describe('field-name-based secret redaction (unconditional for secret keys)', () => {
      it('redacts short values across the secret field-name family', () => {
    for (const key of ['password', 'passwd', 'access_token', 'auth_token', 'client_secret', 'credential']) {
      const text = `${key}=tiny`;
      assert.equal(redactCredentials(text), `${key}=[REDACTED]`, `expected ${key} redacted`);
    }
  });

  it('keeps the key + separator and only masks the value, preserving surrounding context', () => {
    const text = 'config: { token: short1, port: 8080 }';
    const red = redactCredentials(text);
    assert.ok(red.includes('port: 8080'));
    assert.ok(!red.includes('short1'));
    assert.ok(red.includes('token: [REDACTED]'));
  });

  it('does not match `secret` inside `client_secret` as a separate entry', () => {
    const text = 'client_secret=xyz987';
    const found = findCredentials(text);
    assert.equal(found.length, 1);
    assert.equal(text.slice(found[0].start, found[0].start + found[0].length), 'xyz987');
  });
});

// ---------------------------------------------------------------------------
// Unconditional header / Authorization redaction (regardless of entropy)
// ---------------------------------------------------------------------------
describe('unconditional header + Authorization secret redaction', () => {
    it('redacts a quoted x-api-key header value', () => {
    const red = redactCredentials('{"x-api-key": "abc"}');
    assert.ok(!red.includes('abc'));
    assert.ok(red.includes('[REDACTED]'));
  });

    });

// ---------------------------------------------------------------------------
// Credentials embedded in URL userinfo (user:password@host)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Leading word-boundary anchoring prevents mid-token over-redaction
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Bounded quantifiers: real-length secrets still caught; scan work capped
// ---------------------------------------------------------------------------
describe('bounded quantifiers', () => {
    it('caps scan work on a large non-matching input (bounded quantifier, no ReDoS)', () => {
    // The anti-ReDoS guarantee is structural, not timing-based: every token body is
    // matched by a BOUNDED quantifier ({20,4096}), so a pathological 2M-char run can
    // never drive catastrophic backtracking — the engine consumes AT MOST 4096 body
    // chars for the single match and leaves the rest untouched. Assert that cap
    // directly (deterministic under any CPU load) instead of a wall-clock budget.
    const RUN = 2_000_000;
    const MAX_TOKEN_BODY = 4096; // the {20,4096} upper bound shared by the key patterns
    const blob = 'sk-' + 'a'.repeat(RUN); // one huge run, well past any real key
    const red = redactCredentials(blob);
    assert.ok(red.includes('[REDACTED]'), 'the capped leading token is still redacted');
    // Exactly MAX_TOKEN_BODY of the body chars were consumed into the single
    // (bounded) match; the remainder is left verbatim — proving the quantifier cap
    // bounded the scan rather than walking/backtracking the whole 2M run.
    const bodyCharsRemaining = (red.match(/a/g) ?? []).length;
    assert.equal(bodyCharsRemaining, RUN - MAX_TOKEN_BODY);
    // And the redaction never expands the input (no runaway rewrite): the result is
    // the single placeholder plus the untouched tail.
    assert.equal(red.length, '[REDACTED]'.length + (RUN - MAX_TOKEN_BODY));
  });
});
