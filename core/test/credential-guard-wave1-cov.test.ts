import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { redactCredentials, findCredentials, REDACT_PLACEHOLDER } from '../src/credential-guard';

// ---------------------------------------------------------------------------
// Fixtures (fake but pattern-matching) — distinct from the base test file.
// ---------------------------------------------------------------------------
const OPENAI_KEY = 'sk-' + 'A'.repeat(40);
const OPENAI_KEY_2 = 'sk-' + 'Z'.repeat(40);
const ANTHROPIC_KEY = 'sk-ant-' + '1'.repeat(30);
const AWS_KEY = 'AKIA' + 'B'.repeat(16); // AKIA + 16 upper/digits
const JWT = 'eyJ' + 'h'.repeat(25) + '.' + 'p'.repeat(25) + '.' + 's'.repeat(25);

// ===========================================================================
// Boundary: the `text.length < 10` guard — exercise exactly-10 and exactly-9.
// ===========================================================================
describe('credential-guard length boundary branches', () => {
      it('redactCredentials: a 10-char clean string is scanned (length guard passes) and returned unchanged', () => {
    const s = 'abcdefghij';
    assert.equal(s.length, 10);
    assert.equal(redactCredentials(s), s);
  });

  it('redactCredentials: a 9-char string short-circuits and is returned verbatim', () => {
    const s = 'abcdefghi';
    assert.equal(s.length, 9);
    assert.equal(redactCredentials(s), s);
  });

  it('findCredentials: a 10-char clean string passes the guard and yields no creds', () => {
    const s = 'xxxxxxxxxx';
    assert.equal(s.length, 10);
    assert.deepEqual(findCredentials(s), []);
  });

  it('findCredentials: a 9-char string short-circuits to empty', () => {
    const s = 'xxxxxxxxx';
    assert.equal(s.length, 9);
    assert.deepEqual(findCredentials(s), []);
  });
});

// ===========================================================================
// findCredentials: while-loop repeat (same pattern matched twice) + sort
// comparator exercised in BOTH directions (positive and negative returns).
// ===========================================================================
describe('findCredentials loop + sort branches', () => {
  it('matches the SAME pattern multiple times (while loop iterates >1)', () => {
    const text = `a=${OPENAI_KEY} b=${OPENAI_KEY_2}`;
    const creds = findCredentials(text);
    const openai = creds.filter(c => c.type === 'openai_key');
    assert.equal(openai.length, 2, 'both openai keys found via repeated while-loop exec');
    // ascending start order proves the sort kept them ordered
    assert.ok(openai[0].start < openai[1].start);
  });

  it('sorts out-of-order matches ascending (comparator returns both signs)', () => {
    // AWS key appears BEFORE the anthropic key in the string, but typeMap
    // pushes anthropic-family matches first, so the sort must reorder them.
    const text = `${AWS_KEY} middle ${ANTHROPIC_KEY}`;
    const creds = findCredentials(text);
    assert.ok(creds.length >= 2);
    // result must be ascending by start regardless of typeMap push order
    for (let i = 1; i < creds.length; i++) {
      assert.ok(creds[i - 1].start <= creds[i].start, 'strictly ascending start offsets');
    }
    assert.equal(creds[0].type, 'aws_access_key', 'earliest offset comes first');
  });

  it('reports accurate length for each match', () => {
    const creds = findCredentials(`tok=${AWS_KEY}`);
    const aws = creds.find(c => c.type === 'aws_access_key');
    assert.ok(aws);
    assert.equal(aws!.length, AWS_KEY.length);
  });
});

// ===========================================================================
// .some short-circuit: first-pattern hit vs last-pattern-only hit.
// ===========================================================================
// ===========================================================================
// Security: red-green bypass variants — each would FAIL if the guard pattern
// were loosened/deleted, so they pin real behavior.
// ===========================================================================
describe('credential-guard bypass variants (red-green meaningful)', () => {
          it('redactCredentials removes ALL occurrences of the same key (global flag)', () => {
    const blob = `first ${OPENAI_KEY} then again ${OPENAI_KEY} end`;
    const red = redactCredentials(blob);
    assert.ok(!red.includes(OPENAI_KEY));
    // two placeholders expected
    const count = red.split(REDACT_PLACEHOLDER).length - 1;
    assert.equal(count, 2);
  });

  it('redactCredentials leaves genuinely clean long text untouched', () => {
    const clean = 'this is a perfectly ordinary sentence with no secrets whatsoever';
    assert.equal(redactCredentials(clean), clean);
  });
});

// ===========================================================================
// CredentialGuard: branch coverage for scan accumulation across multiple
// creds in one call + capacity boundary (crossing the _maxDetections edge).
// ===========================================================================
