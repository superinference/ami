import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { expandIPv6Groups, extractMappedIPv4, fromCodePointSafe, delay, isPrivateIP } from '../src/tools/web-utils-strip-html';

describe('web-utils-strip-html edges', () => {
  it('expandIPv6Groups rejects malformed forms', () => {
    assert.equal(expandIPv6Groups('1.2.3.4'), null); // dotted tail without a colon
    assert.equal(expandIPv6Groups('::ffff:1.2.3'), null);
    assert.equal(expandIPv6Groups('::ffff:1.2.3.999'), null);
    assert.equal(expandIPv6Groups('1:2:3'), null); // no :: and too few groups
    assert.equal(expandIPv6Groups('1:2:3:4:5:6:7:8::'), null); // :: with no room
    assert.equal(expandIPv6Groups('g::1'), null);
    assert.deepEqual(expandIPv6Groups('1:2:3:4:5:6:7:8'), [1, 2, 3, 4, 5, 6, 7, 8]);
    assert.deepEqual(expandIPv6Groups('::'), [0, 0, 0, 0, 0, 0, 0, 0]);
    assert.equal(extractMappedIPv4('0:0:0:0:0:ffff:a9fe:a9fe'), '169.254.169.254');
    assert.equal(isPrivateIP('::ffff:a9fe:a9fe'), true);
  });
  it('fromCodePointSafe', () => {
    assert.equal(fromCodePointSafe(65), 'A');
    assert.equal(fromCodePointSafe(0x110000), '');
    assert.equal(fromCodePointSafe(1.5), '');
  });
  it('delay rejects immediately on a pre-aborted signal', async () => {
    const ac = new AbortController();
    ac.abort();
    await assert.rejects(delay(1000, ac.signal), /Aborted/);
  });
});
