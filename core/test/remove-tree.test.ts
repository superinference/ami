import { describe, it, mock, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { removeTree } from './remove-tree';

/** Make deleting fail with `code` the first `times` times; returns how often it was tried. */
function failing(code: string, times: number): () => number {
  let tries = 0;
  mock.method(fs, 'rmSync', () => {
    if (++tries <= times) throw Object.assign(new Error(code), { code });
  });
  syncBuiltinESMExports();
  return () => tries;
}

describe('removeTree', () => {
  afterEach(() => { mock.restoreAll(); syncBuiltinESMExports(); });

  it('tries again while the folder is locked', () => {
    const tries = failing('EPERM', 2);
    removeTree('/nowhere');
    assert.equal(tries(), 3);
  });

  it('gives up after its wait, with the error', () => {
    failing('EBUSY', Infinity);
    assert.throws(() => removeTree('/nowhere', 150), { code: 'EBUSY' });
  });

  it('does not retry any other error', () => {
    const tries = failing('EACCES', Infinity);
    assert.throws(() => removeTree('/nowhere'), { code: 'EACCES' });
    assert.equal(tries(), 1);
  });
});
