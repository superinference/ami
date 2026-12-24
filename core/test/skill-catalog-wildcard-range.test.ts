import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { isAmiVersionCompatible } from '../src/skill-catalog';

describe('isAmiVersionCompatible wildcard segments', () => {
  it('treats an all-wildcard dotted range as unbounded', () => {
    assert.equal(isAmiVersionCompatible('x.x', '1.2.3'), true);
    assert.equal(isAmiVersionCompatible('*.*.*', '0.0.1'), true);
  });
  it('hyphen ranges fill missing segments and reject a wildcard bound', () => {
    assert.equal(isAmiVersionCompatible('1 - 2', '2.0.0'), true);
    assert.equal(isAmiVersionCompatible('1 - 2', '2.0.1'), false);
    assert.equal(isAmiVersionCompatible('1.2.3 - 2.3.4', '2.3.4'), true);
    assert.equal(isAmiVersionCompatible('1.2.3 - 2.3.4', '1.2.2'), false);
    assert.equal(isAmiVersionCompatible('x - 2', '1.0.0'), false);
    assert.equal(isAmiVersionCompatible('1 - x', '1.0.0'), false);
  });
  it('rejects an operator with no lower bound', () => {
    assert.equal(isAmiVersionCompatible('>=x.x', '1.2.3'), false);
  });
});
