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

test('stripSafeWrappers: every wrapper form unwraps to the command', () => {
  const cases: Array<[string, string]> = [
    ['env FOO=1 -i -u X ls', 'ls'],
    ['env', 'env'],
    ['timeout -s KILL 5 ls', 'ls'],
    ['timeout --foreground', 'timeout --foreground'],
    ['nice -n 5 ls', 'ls'],
    ['nice 10 ls', 'ls'],
    ['stdbuf -oL ls', 'ls'],
    ['srun -N 2 --exclusive ls', 'ls'],
    ['nohup ls', 'ls'],
    ['time nohup ls', 'ls'],
  ];
  for (const [i, o] of cases) assert.equal(stripSafeWrappers(i), o, i);
});

test('detectUnsafeWrapperFlags: full flag matrix', () => {
  const ok = [
    'env FOO=1 -i -u X ls', 'timeout -k=5 5 ls', 'timeout -s KILL 5 ls', 'timeout --signal=KILL 5 ls',
    'stdbuf -oL ls', 'stdbuf -o L ls', 'nice -n 5 ls', 'nice 5 ls', 'nohup ls', 'time ls', '/usr/bin/env ls',
  ];
  for (const c of ok) assert.deepEqual(detectUnsafeWrapperFlags(c), { blocked: false }, c);
  const bad = ['env -S "a b" ls', 'timeout --bogus 5 ls', 'timeout abc ls'];
  for (const c of bad) assert.equal(detectUnsafeWrapperFlags(c).blocked, true, c);
  assert.equal(detectUnsafeWrapperFlags('timeout abc').blocked, false);
  const deep = Array(12).fill('nohup').join(' ') + ' ls';
  assert.match(String(detectUnsafeWrapperFlags(deep).reason), /excessive safe-wrapper nesting/);
});

test('detectUnsafeWrapperFlags: time/nohup/srun in front do not hide an unsafe inner wrapper', () => {
  assert.equal(detectUnsafeWrapperFlags('nohup env -S "a b" ls').blocked, true);
  assert.equal(detectUnsafeWrapperFlags('time -p timeout --bogus 5 ls').blocked, true);
  assert.equal(detectUnsafeWrapperFlags('srun -N 2 env -S "a b" ls').blocked, true);
  assert.equal(detectUnsafeWrapperFlags('nohup time -p ls').blocked, false);
});

test('detectUnsafeWrapperFlags: glued nice -n5 is accepted', () => {
  assert.equal(detectUnsafeWrapperFlags('nice -n5 ls').blocked, false);
  assert.equal(detectUnsafeWrapperFlags('nice -n-5 ls').blocked, false);
});
