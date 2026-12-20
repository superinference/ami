import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SUPPORTED_SIGNATURE_ALGORITHMS } from '../src/request-signature';

const secret = 'parity-secret-key';

// --- G-SECRET: empty / non-string HMAC key rejection --------------------------
// --- G-TS: non-finite / non-integer / negative timestamp bypass ---------------
// --- G-NONCE: empty / non-string nonce rejection ------------------------------
// --- G-ALGO: algorithm agility with a strict allowlist ------------------------
describe('G-ALGO algorithm agility', () => {
          it('the allowlist is exactly sha256/sha384/sha512', () => {
    assert.deepEqual([...SUPPORTED_SIGNATURE_ALGORITHMS], ['sha256', 'sha384', 'sha512']);
  });
});
