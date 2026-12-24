import { test } from 'node:test';
import assert from 'node:assert/strict';
import { stripSafeWrappers, detectUnsafeWrapperFlags } from '../src/tools/bash-security-safe-wrappers.ts';

test('stripSafeWrappers: unset= form and bare wrappers with nothing to wrap', () => {
  assert.equal(stripSafeWrappers('env -u=X ls -la'), 'ls -la');
  assert.equal(stripSafeWrappers('timeout 5'), 'timeout 5');
  assert.equal(stripSafeWrappers('srun -N'), 'srun -N');
  assert.equal(stripSafeWrappers('nohup'), 'nohup');
});

test('detectUnsafeWrapperFlags: accepted flag forms are not blocked', () => {
  for (const c of ['env -u=X ls', 'timeout --foreground 5 ls', 'timeout -k5 5 ls', 'stdbuf --output=L ls', 'nice -n=5 ls', 'nice -5 ls']) {
    assert.deepEqual(detectUnsafeWrapperFlags(c), { blocked: false }, c);
  }
});

test('detectUnsafeWrapperFlags: an unknown trailing flag with no command after it is not an offense', () => {
  for (const c of ['env --bogus', 'timeout --bogus', 'stdbuf --bogus', 'nice --bogus']) {
    assert.equal(detectUnsafeWrapperFlags(c).blocked, false, c);
  }
});

test('detectUnsafeWrapperFlags: an unknown flag before a command is blocked', () => {
  for (const c of ['stdbuf --bogus ls', 'nice --bogus ls']) {
    assert.equal(detectUnsafeWrapperFlags(c).blocked, true, c);
  }
});
