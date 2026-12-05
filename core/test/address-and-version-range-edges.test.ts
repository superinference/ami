// Malformed and boundary inputs of the IPv6 expander (SSRF checks) and of the
// skill version-range matcher: both must fail closed.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { expandIPv6Groups, extractMappedIPv4, isPrivateIP } from '../src/tools/web-utils-strip-html';
import { satisfies } from '../src/skill-catalog';

describe('IPv6 expansion', () => {
  it('rejects malformed literals', () => {
    for (const bad of ['1.2.3.4', '::1.2.3', '::1.2.3.999', '::1.2.3.x', '1:2:3', '1:2:3:4:5:6:7:8::', '::zz', '']) {
      assert.equal(expandIPv6Groups(bad), null, bad);
      assert.equal(extractMappedIPv4(bad), null, bad);
    }
  });

  it('expands compressed, full and mapped literals', () => {
    assert.deepEqual(expandIPv6Groups('::'), [0, 0, 0, 0, 0, 0, 0, 0]);
    assert.deepEqual(expandIPv6Groups('1::'), [1, 0, 0, 0, 0, 0, 0, 0]);
    assert.deepEqual(expandIPv6Groups('1:2:3:4:5:6:7:8'), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.equal(extractMappedIPv4('::ffff:169.254.169.254'), '169.254.169.254');
    assert.equal(isPrivateIP('2001:db8::1'), false);
  });
});

describe('version ranges', () => {
  it('fills the missing parts of a hyphen range and rejects a non-version bound', () => {
    assert.equal(satisfies('1.5.0', '1 - 2'), true);
    assert.equal(satisfies('2.0.1', '1.2 - 2'), false);
    assert.equal(satisfies('1.5.0', 'a - 2'), false);
    assert.equal(satisfies('1.5.0', '1 - b'), false);
  });

  it('handles wildcards with and without an operator', () => {
    assert.equal(satisfies('1.5.0', '1.5.0 x'), true);
    assert.equal(satisfies('1.5.0', '^x'), false);
    assert.equal(satisfies('1.5.0', 'x.1'), true);
    assert.equal(satisfies('0.0.3', '^0.0.3'), true);
    assert.equal(satisfies('1.5.0', '~1'), true);
  });
});
