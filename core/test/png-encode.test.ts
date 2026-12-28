import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { crc32, inflateSync } from 'node:zlib';
import { encodePng } from '../src/png-encode';

/** The chunks of a PNG file, each checked against its CRC. */
function chunks(png: Buffer): Array<{ type: string; data: Buffer }> {
  assert.deepEqual([...png.subarray(0, 8)], [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);
  const out: Array<{ type: string; data: Buffer }> = [];
  for (let at = 8; at < png.length;) {
    const len = png.readUInt32BE(at);
    const type = png.toString('latin1', at + 4, at + 8);
    const data = png.subarray(at + 8, at + 8 + len);
    assert.equal(png.readUInt32BE(at + 8 + len), crc32(png.subarray(at + 4, at + 8 + len)), `${type} CRC`);
    out.push({ type, data });
    at += 12 + len;
  }
  return out;
}

describe('encodePng', () => {
  it('writes IHDR (8-bit RGBA), one IDAT of unfiltered rows, and IEND, every CRC valid', () => {
    const rgba = Uint8Array.from([255, 0, 0, 255, 0, 255, 0, 128, 0, 0, 255, 0, 9, 8, 7, 6, 1, 2, 3, 4, 5, 6, 7, 8]);
    const parts = chunks(encodePng({ width: 3, height: 2, rgba }));
    assert.deepEqual(parts.map((c) => c.type), ['IHDR', 'IDAT', 'IEND']);
    const ihdr = parts[0]!.data;
    assert.deepEqual([ihdr.readUInt32BE(0), ihdr.readUInt32BE(4), ...ihdr.subarray(8)], [3, 2, 8, 6, 0, 0, 0]);
    assert.deepEqual([...inflateSync(parts[1]!.data)], [0, ...rgba.subarray(0, 12), 0, ...rgba.subarray(12)]);
    assert.equal(parts[2]!.data.length, 0);
  });

  it('refuses a size that does not match the pixels', () => {
    assert.throws(() => encodePng({ width: 2, height: 2, rgba: new Uint8Array(15) }), /2×2 needs 16 RGBA bytes, got 15/);
    assert.throws(() => encodePng({ width: 0, height: 1, rgba: new Uint8Array(0) }), RangeError);
    assert.throws(() => encodePng({ width: 1, height: 0, rgba: new Uint8Array(0) }), RangeError);
  });
});
