/**
 * Every flag spelling the wrapper analysis understands must leave the wrapped
 * command visible; a spelling it does not understand must fail closed.
 * Classification only: nothing is executed.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { detectUnsafeWrapperFlags, validateBashSecurity } from '../src/tools/bash-security';
import { classifyError } from '../src/error-classifier';

const understood = [
  'env -u HOME make', 'env --unset=HOME make', 'env -i -0 -v A=1 make',
  'timeout --foreground 5 make', 'timeout -k=1 5 make', 'timeout -s KILL 5 make', 'timeout -k5 5 make', 'timeout -sKILL 5 make',
  'stdbuf -oL make', 'stdbuf --output=L make', 'stdbuf -o L make',
  'nice --adjustment=5 make', 'nice -n 5 make', 'nice -5 make', 'nice 5 make',
];

describe('safe-wrapper flags', () => {
  for (const command of understood) {
    it(`sees through: ${command}`, () => {
      assert.deepEqual(detectUnsafeWrapperFlags(command), { blocked: false });
      assert.equal(validateBashSecurity(command).safe, true);
    });
  }

  for (const [command, reason] of [
    ['env -S "make all" x', /env flag/],
    ['timeout --weird 5 make', /unrecognised timeout flag/],
    ['timeout inf make', /duration 'inf' is malformed/],
    ['stdbuf --weird make', /unrecognised stdbuf flag/],
    ['nice --weird make', /unrecognised nice flag/],
  ] as const) {
    it(`fails closed for: ${command}`, () => {
      const r = detectUnsafeWrapperFlags(command);
      assert.equal(r.blocked, true);
      assert.match(r.reason ?? '', reason);
      assert.equal(validateBashSecurity(command).safe, false);
    });
  }

  for (const trailing of ['stdbuf --weird', 'nice --weird', 'timeout --weird', 'env --weird']) {
    it(`allows a flag that hides nothing: ${trailing}`, () => {
      assert.deepEqual(detectUnsafeWrapperFlags(trailing), { blocked: false });
    });
  }
});

describe('certificate failures described only in words', () => {
  for (const word of ['not yet valid', 'revoked', 'hostname mismatch', 'untrusted', 'rejected', 'verify failed', 'self-signed']) {
    it(`classifies "certificate ${word}" the same way as a failed verification`, () => {
      assert.deepEqual(
        classifyError(`certificate ${word}`).category,
        classifyError('certificate verify failed').category,
      );
    });
  }
});
