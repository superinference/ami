import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BmpDecodeError, decodeBmp, isBmpBuffer } from '../src/bmp-decode';
import { BMP_FIXTURES } from './helpers/bmp-fixtures';

/** Assemble a BMP: file header, an info header of `headerSize` bytes, optional masks/palette, pixel data. */
function bmp(o: {
  width: number; height: number; bpp: number; compression?: number; headerSize?: number;
  palette?: number[][]; masks?: number[]; pixels: number[]; clrUsed?: number;
}): Buffer {
  const headerSize = o.headerSize ?? 40;
  const core = headerSize === 12;
  const info = Buffer.alloc(headerSize);
  info.writeUInt32LE(headerSize, 0);
  if (core) {
    info.writeUInt16LE(o.width, 4); info.writeInt16LE(o.height, 6); info.writeUInt16LE(1, 8); info.writeUInt16LE(o.bpp, 10);
  } else {
    info.writeInt32LE(o.width, 4); info.writeInt32LE(o.height, 8); info.writeUInt16LE(1, 12); info.writeUInt16LE(o.bpp, 14);
    if (headerSize >= 20) info.writeUInt32LE(o.compression ?? 0, 16);
    if (headerSize >= 36) info.writeUInt32LE(o.clrUsed ?? 0, 32);
    if (headerSize >= 52 && o.masks) o.masks.forEach((m, i) => { if (40 + i * 4 + 4 <= headerSize) info.writeUInt32LE(m >>> 0, 40 + i * 4); });
  }
  const extra = headerSize === 40 && o.masks ? Buffer.concat(o.masks.map((m) => { const b = Buffer.alloc(4); b.writeUInt32LE(m >>> 0); return b; })) : Buffer.alloc(0);
  const pal = Buffer.from((o.palette ?? []).flatMap(([r, g, b]) => (core ? [b!, g!, r!] : [b!, g!, r!, 0])));
  const off = 14 + headerSize + extra.length + pal.length;
  const file = Buffer.alloc(14);
  file.write('BM', 0, 'latin1');
  file.writeUInt32LE(off + o.pixels.length, 2);
  file.writeUInt32LE(off, 10);
  return Buffer.concat([file, info, extra, pal, Buffer.from(o.pixels)]);
}

const px = (img: { rgba: Uint8Array; width: number }, x: number, y: number) => [...img.rgba.subarray((y * img.width + x) * 4, (y * img.width + x) * 4 + 4)];
const RED = [255, 0, 0], GREEN = [0, 255, 0], BLUE = [0, 0, 255], WHITE = [255, 255, 255];

describe('decodeBmp: files ImageMagick writes', () => {
  for (const [name, f] of Object.entries(BMP_FIXTURES)) {
    it(`${name} decodes to the pixels ImageMagick reads back`, () => {
      const img = decodeBmp(Buffer.from(f.bmp, 'base64'));
      assert.equal(img.width, 7);
      assert.equal(img.height, 5);
      const want = Buffer.from(f.rgba, 'hex');
      // A fully transparent pixel's colour does not matter; compare it by alpha alone.
      for (let i = 0; i < want.length; i += 4) {
        if (want[i + 3] === 0) assert.equal(img.rgba[i + 3], 0, `${name} pixel ${i / 4} alpha`);
        // ImageMagick widens a 4-bit channel by x16 (15 -> 240); the exact widening is x255/15 (15 -> 255).
        else if (name === 'argb4444') for (let c = 0; c < 4; c++) assert.ok(Math.abs(img.rgba[i + c]! - want[i + c]!) <= 17, `${name} pixel ${i / 4}`);
        else assert.deepEqual([...img.rgba.subarray(i, i + 4)], [...want.subarray(i, i + 4)], `${name} pixel ${i / 4}`);
      }
    });
  }
});

describe('decodeBmp: layouts and depths', () => {
  it('reads bottom-up rows (the default) and top-down rows (negative height)', () => {
    // Two rows, 24-bit, each padded to 4 bytes: stored first is the bottom row.
    const pixels = [0, 0, 255, 0 /* red, stored first */, 255, 0, 0, 0 /* blue */];
    const up = decodeBmp(bmp({ width: 1, height: 2, bpp: 24, pixels }));
    assert.deepEqual([px(up, 0, 0), px(up, 0, 1)], [[...BLUE, 255], [...RED, 255]]);
    const down = decodeBmp(bmp({ width: 1, height: -2, bpp: 24, pixels }));
    assert.deepEqual([px(down, 0, 0), px(down, 0, 1)], [[...RED, 255], [...BLUE, 255]]);
  });

  it('reads 1, 2, 4 and 8 bits per pixel through the palette, packed from the high bit', () => {
    const palette = [RED, GREEN, BLUE, WHITE];
    const one = decodeBmp(bmp({ width: 3, height: 1, bpp: 1, palette: palette.slice(0, 2), pixels: [0b10100000, 0, 0, 0] }));
    assert.deepEqual([0, 1, 2].map((x) => px(one, x, 0)), [[...GREEN, 255], [...RED, 255], [...GREEN, 255]]);
    const two = decodeBmp(bmp({ width: 4, height: 1, bpp: 2, palette, pixels: [0b00011011, 0, 0, 0] }));
    assert.deepEqual([0, 1, 2, 3].map((x) => px(two, x, 0).slice(0, 3)), [RED, GREEN, BLUE, WHITE]);
    const four = decodeBmp(bmp({ width: 2, height: 1, bpp: 4, palette, pixels: [0x32, 0, 0, 0] }));
    assert.deepEqual([px(four, 0, 0).slice(0, 3), px(four, 1, 0).slice(0, 3)], [WHITE, BLUE]);
    const eight = decodeBmp(bmp({ width: 2, height: 1, bpp: 8, palette, pixels: [2, 1, 0, 0] }));
    assert.deepEqual([px(eight, 0, 0).slice(0, 3), px(eight, 1, 0).slice(0, 3)], [BLUE, GREEN]);
  });

  it('reads only biClrUsed palette entries, and an index past the palette is black', () => {
    const img = decodeBmp(bmp({ width: 2, height: 1, bpp: 8, palette: [RED], clrUsed: 1, pixels: [0, 9, 0, 0] }));
    assert.deepEqual([px(img, 0, 0), px(img, 1, 0)], [[...RED, 255], [0, 0, 0, 255]]);
    // A biClrUsed larger than the depth allows means "the full palette".
    const big = decodeBmp(bmp({ width: 1, height: 1, bpp: 1, palette: [RED, BLUE], clrUsed: 300, pixels: [0x80, 0, 0, 0] }));
    assert.deepEqual(px(big, 0, 0).slice(0, 3), BLUE);
  });

  it('reads an OS/2 core header (12 bytes, 3-byte palette entries)', () => {
    const img = decodeBmp(bmp({ headerSize: 12, width: 2, height: 1, bpp: 8, palette: [GREEN, BLUE], pixels: [1, 0, 0, 0] }));
    assert.deepEqual([px(img, 0, 0).slice(0, 3), px(img, 1, 0).slice(0, 3)], [BLUE, GREEN]);
  });

  it('reads a 16-byte OS/2 header, without taking palette bytes for a colour count', () => {
    const img = decodeBmp(bmp({ headerSize: 16, width: 1, height: 1, bpp: 1, palette: [RED, GREEN], pixels: [0x80, 0, 0, 0] }));
    assert.deepEqual(px(img, 0, 0).slice(0, 3), GREEN);
  });

  it('reads 16-bit pixels as 5-5-5 by default and through 5-6-5 masks', () => {
    const def = decodeBmp(bmp({ width: 2, height: 1, bpp: 16, pixels: [0x00, 0x7c, 0x1f, 0x00] }));
    assert.deepEqual([px(def, 0, 0), px(def, 1, 0)], [[...RED, 255], [...BLUE, 255]]);
    const m565 = decodeBmp(bmp({ width: 1, height: 1, bpp: 16, compression: 3, masks: [0xf800, 0x07e0, 0x001f], pixels: [0xe0, 0x07, 0, 0] }));
    assert.deepEqual(px(m565, 0, 0), [...GREEN, 255]);
  });

  it('reads 32-bit pixels: no alpha by default, a V3+ alpha mask, and ALPHABITFIELDS', () => {
    const plain = decodeBmp(bmp({ width: 1, height: 1, bpp: 32, pixels: [0x10, 0x20, 0x30, 0x00] }));
    assert.deepEqual(px(plain, 0, 0), [0x30, 0x20, 0x10, 255]);
    const v4 = decodeBmp(bmp({ headerSize: 108, width: 2, height: 1, bpp: 32, compression: 3, masks: [0xff0000, 0xff00, 0xff, 0xff000000], pixels: [0, 0, 255, 128, 0, 0, 0, 0] }));
    assert.deepEqual([px(v4, 0, 0), px(v4, 1, 0)], [[...RED, 128], [0, 0, 0, 0]]);
    const abf = decodeBmp(bmp({ width: 1, height: 1, bpp: 32, compression: 6, masks: [0xff0000, 0xff00, 0xff, 0xff000000], pixels: [0, 255, 0, 64] }));
    assert.deepEqual(px(abf, 0, 0), [...GREEN, 64]);
    // V3+ BI_RGB names the alpha mask in its header.
    const v5 = decodeBmp(bmp({ headerSize: 124, width: 1, height: 1, bpp: 32, masks: [0, 0, 0, 0xff000000], pixels: [0, 0, 255, 200] }));
    assert.deepEqual(px(v5, 0, 0), [...RED, 200]);
    const v5none = decodeBmp(bmp({ headerSize: 124, width: 1, height: 1, bpp: 32, masks: [0, 0, 0, 0], pixels: [0, 0, 255, 200] }));
    assert.deepEqual(px(v5none, 0, 0), [...RED, 255]);
  });

  it('treats an alpha channel that is zero everywhere as opaque', () => {
    const img = decodeBmp(bmp({ headerSize: 108, width: 2, height: 1, bpp: 32, compression: 3, masks: [0xff0000, 0xff00, 0xff, 0xff000000], pixels: [0, 0, 255, 0, 255, 0, 0, 0] }));
    assert.deepEqual([px(img, 0, 0), px(img, 1, 0)], [[...RED, 255], [...BLUE, 255]]);
  });

  it('a mask with no bits gives that channel 0', () => {
    const img = decodeBmp(bmp({ width: 1, height: 1, bpp: 16, compression: 3, masks: [0, 0x07e0, 0], pixels: [0xe0, 0x07, 0, 0] }));
    assert.deepEqual(px(img, 0, 0), [0, 255, 0, 255]);
  });
});

describe('decodeBmp: RLE', () => {
  const palette = [RED, GREEN, BLUE, WHITE];
  it('RLE8: runs, literal runs (padded to even), end of line, delta and end of bitmap', () => {
    const pixels = [
      2, 1, // two green
      0, 3, 2, 0, 1, 0, // literal blue, red, green (3 bytes + 1 pad)
      0, 0, // end of line
      0, 2, 1, 0, // delta: right 1, down 0
      1, 3, // one white
      0, 1, // end of bitmap
    ];
    const img = decodeBmp(bmp({ width: 5, height: 2, bpp: 8, compression: 1, palette, pixels }));
    // Bottom row (y=1 on screen) is decoded first.
    assert.deepEqual([0, 1, 2, 3, 4].map((x) => px(img, x, 1).slice(0, 3)), [GREEN, GREEN, BLUE, RED, GREEN]);
    assert.deepEqual(px(img, 0, 0), [0, 0, 0, 0], 'skipped by the delta');
    assert.deepEqual(px(img, 1, 0).slice(0, 3), WHITE);
  });

  it('RLE4: alternating nibble runs and literal nibbles; a run past the row is clipped', () => {
    const pixels = [3, 0x12, 0, 3, 0x30, 0x00, 0, 0, 9, 0x00, 0, 1];
    const img = decodeBmp(bmp({ width: 6, height: 2, bpp: 4, compression: 2, palette, pixels }));
    assert.deepEqual([0, 1, 2, 3, 4, 5].map((x) => px(img, x, 1).slice(0, 3)), [GREEN, BLUE, GREEN, WHITE, RED, RED]);
    assert.deepEqual(px(img, 5, 0).slice(0, 3), RED);
  });

  it('stops at the last row without an end-of-bitmap marker', () => {
    const img = decodeBmp(bmp({ width: 1, height: 1, bpp: 8, compression: 1, palette, pixels: [1, 2, 0, 0] }));
    assert.deepEqual(px(img, 0, 0).slice(0, 3), BLUE);
  });
});

describe('decodeBmp: what it refuses', () => {
  const ok = { width: 1, height: 1, bpp: 24, pixels: [0, 0, 0, 0] };
  const cases: Array<[string, Buffer, RegExp]> = [
    ['not a BMP', Buffer.from('GIF89a........................'), /not a BMP/],
    ['an unknown header size', (() => { const b = bmp(ok); b.writeUInt32LE(99, 14); return b; })(), /not a BMP/],
    ['a zero width', bmp({ ...ok, width: 0 }), /bad size/],
    ['a zero height', bmp({ ...ok, height: 0 }), /bad size/],
    ['too many pixels', bmp({ ...ok, width: 5000, height: 5000 }), /too large/],
    ['JPEG inside', bmp({ ...ok, compression: 4 }), /JPEG or PNG/],
    ['PNG inside', bmp({ ...ok, compression: 5 }), /JPEG or PNG/],
    ['OS/2 Huffman', bmp({ ...ok, headerSize: 64, compression: 3 }), /OS\/2/],
    ['OS/2 RLE24', bmp({ ...ok, headerSize: 64, compression: 4 }), /OS\/2/],
    ['an unknown compression', bmp({ ...ok, compression: 9 }), /unknown compression/],
    ['an unsupported depth', bmp({ ...ok, bpp: 7 }), /unsupported depth/],
    ['RLE8 on a 4-bit image', bmp({ ...ok, bpp: 4, compression: 1, palette: [RED] }), /wrong depth/],
    ['top-down RLE', bmp({ width: 1, height: -1, bpp: 8, compression: 1, palette: [RED], pixels: [0, 1] }), /top-down RLE/],
    ['a palette image without a palette', bmp({ width: 1, height: 1, bpp: 8, pixels: [0, 0, 0, 0] }), /missing palette/],
    ['a non-contiguous mask', bmp({ width: 1, height: 1, bpp: 16, compression: 3, masks: [0b101, 0, 0], pixels: [0, 0, 0, 0] }), /non-contiguous/],
    ['truncated pixels', bmp({ width: 4, height: 4, bpp: 24, pixels: [0, 0, 0] }), /truncated/],
    ['a truncated RLE stream', bmp({ width: 2, height: 2, bpp: 8, compression: 1, palette: [RED], pixels: [0, 3, 1] }), /truncated/],
    ['a truncated RLE delta', bmp({ width: 2, height: 2, bpp: 8, compression: 1, palette: [RED], pixels: [0, 2, 1] }), /truncated/],
    ['a truncated header', bmp(ok).subarray(0, 30), /truncated/],
    ['truncated masks', bmp({ width: 1, height: 1, bpp: 32, compression: 6, masks: [0xff], pixels: [] }).subarray(0, 60), /truncated/],
  ];
  for (const [name, buf, re] of cases) {
    it(`refuses ${name}`, () => assert.throws(() => decodeBmp(buf), (e: unknown) => e instanceof BmpDecodeError && re.test(e.message)));
  }

  it('recognises a BMP by its signature and header size', () => {
    assert.equal(isBmpBuffer(bmp(ok)), true);
    assert.equal(isBmpBuffer(Buffer.from('BM')), false);
    assert.equal(isBmpBuffer(Buffer.alloc(30)), false);
  });

  it('honours a smaller maxPixels', () => {
    assert.throws(() => decodeBmp(bmp({ width: 2, height: 1, bpp: 24, pixels: [0, 0, 0, 0, 0, 0, 0, 0] }), { maxPixels: 1 }), /too large/);
  });
});
