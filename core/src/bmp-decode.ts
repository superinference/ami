/**
 * A BMP decoder for image previews and for turning a BMP into PNG when it is read: Windows and OS/2 bitmaps as screenshot tools and
 * older programs write them.
 *
 * Reads every header in use (CORE 12, INFO 40, V2 52, V3 56, OS/2 64, V4 108, V5 124), bit depths
 * 1, 2, 4, 8 (palette), 16, 24 and 32 (direct colour, default or BITFIELDS / ALPHABITFIELDS masks),
 * RLE8 and RLE4 compression, and bottom-up or top-down rows. A 32-bit image whose alpha channel is
 * zero everywhere is opaque, as Windows shows it. JPEG- and PNG-in-BMP are refused.
 */
/** Decoded pixels: RGBA, row-major, top-down. */
export interface DecodedImage {
  width: number;
  height: number;
  rgba: Uint8Array;
}

export class BmpDecodeError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'BmpDecodeError';
  }
}

export const BMP_MAX_PIXELS = 10_000_000;

/** `BM`, followed by a plausible header size. */
export function isBmpBuffer(buf: Uint8Array): boolean {
  if (buf.length < 18 || buf[0] !== 0x42 || buf[1] !== 0x4d) return false;
  const size = buf[14]! | (buf[15]! << 8) | (buf[16]! << 16) | (buf[17]! << 24);
  return [12, 16, 40, 52, 56, 64, 108, 124].includes(size);
}

const BI_RGB = 0, BI_RLE8 = 1, BI_RLE4 = 2, BI_BITFIELDS = 3, BI_ALPHABITFIELDS = 6;

/** A channel mask: where it sits and how to widen its value to 8 bits. */
interface Channel { shift: number; max: number }

function channel(mask: number): Channel | null {
  if (mask === 0) return null;
  let shift = 0;
  while (((mask >>> shift) & 1) === 0) shift++;
  const max = mask >>> shift;
  // Only a contiguous mask has a meaningful value.
  if ((max & (max + 1)) !== 0) throw new BmpDecodeError('non-contiguous colour mask');
  return { shift, max };
}

function read(px: number, c: Channel | null, fallback: number): number {
  if (!c) return fallback;
  return Math.round((((px >>> c.shift) & c.max) * 255) / c.max);
}

export function decodeBmp(buf: Uint8Array, opts: { maxPixels?: number } = {}): DecodedImage {
  if (!isBmpBuffer(buf)) throw new BmpDecodeError('not a BMP');
  const dv = new DataView(buf.buffer, buf.byteOffset, buf.byteLength);
  const need = (end: number): void => { if (end > buf.length) throw new BmpDecodeError('truncated BMP'); };
  const dataOffset = dv.getUint32(10, true);
  const headerSize = dv.getUint32(14, true);
  need(14 + headerSize);
  const core = headerSize === 12;
  const width = core ? dv.getUint16(18, true) : dv.getInt32(18, true);
  const rawHeight = core ? dv.getInt16(20, true) : dv.getInt32(22, true);
  const bpp = dv.getUint16(core ? 24 : 28, true);
  const compression = core || headerSize === 16 ? BI_RGB : dv.getUint32(30, true);
  const topDown = rawHeight < 0;
  const height = Math.abs(rawHeight);
  if (width <= 0 || height === 0) throw new BmpDecodeError(`bad size ${width}x${rawHeight}`);
  if (width * height > (opts.maxPixels ?? BMP_MAX_PIXELS)) throw new BmpDecodeError(`image too large (${width}x${height})`);
  if (headerSize === 64 && (compression === 3 || compression === 4)) throw new BmpDecodeError('OS/2 Huffman and RLE24 bitmaps are not read');
  if (compression === 4 || compression === 5) throw new BmpDecodeError('JPEG or PNG inside a BMP is not read');
  if (![BI_RGB, BI_RLE8, BI_RLE4, BI_BITFIELDS, BI_ALPHABITFIELDS].includes(compression)) {
    throw new BmpDecodeError(`unknown compression ${compression}`);
  }
  if (![1, 2, 4, 8, 16, 24, 32].includes(bpp)) throw new BmpDecodeError(`unsupported depth ${bpp}`);
  if ((compression === BI_RLE8 && bpp !== 8) || (compression === BI_RLE4 && bpp !== 4)) throw new BmpDecodeError('RLE with the wrong depth');

  // Palette: after the header (and, for INFO with BITFIELDS, after the three or four masks).
  const masksInHeader = headerSize >= 52;
  const extraMasks = !masksInHeader && headerSize === 40 ? (compression === BI_BITFIELDS ? 12 : compression === BI_ALPHABITFIELDS ? 16 : 0) : 0;
  const palette: number[][] = [];
  if (bpp <= 8) {
    const used = headerSize >= 36 ? dv.getUint32(46, true) : 0;
    const count = used > 0 && used <= 1 << bpp ? used : 1 << bpp;
    const entry = core ? 3 : 4;
    const start = 14 + headerSize + extraMasks;
    const avail = Math.max(0, Math.min(count, Math.floor((dataOffset - start) / entry)));
    need(start + avail * entry);
    for (let i = 0; i < avail; i++) {
      const o = start + i * entry;
      palette.push([buf[o + 2]!, buf[o + 1]!, buf[o]!]);
    }
    if (palette.length === 0) throw new BmpDecodeError('missing palette');
  }

  // Direct-colour masks.
  let r: Channel | null = null, g: Channel | null = null, b: Channel | null = null, a: Channel | null = null;
  if (bpp === 16 || bpp === 32) {
    if (compression === BI_BITFIELDS || compression === BI_ALPHABITFIELDS) {
      const m = 14 + (masksInHeader ? 40 : headerSize);
      need(m + 12);
      r = channel(dv.getUint32(m, true));
      g = channel(dv.getUint32(m + 4, true));
      b = channel(dv.getUint32(m + 8, true));
      if (headerSize >= 56 || compression === BI_ALPHABITFIELDS) { need(m + 16); a = channel(dv.getUint32(m + 12, true)); }
    } else if (bpp === 16) {
      r = { shift: 10, max: 31 }; g = { shift: 5, max: 31 }; b = { shift: 0, max: 31 };
    } else {
      r = { shift: 16, max: 255 }; g = { shift: 8, max: 255 }; b = { shift: 0, max: 255 };
      // A V3+ header names the alpha mask even for BI_RGB.
      if (headerSize >= 56) { const m = dv.getUint32(54 + 12, true); a = m ? channel(m) : null; }
    }
  }

  const rgba = new Uint8Array(width * height * 4);
  const put = (x: number, y: number, c: number[], alpha = 255): void => {
    const row = topDown ? y : height - 1 - y;
    const o = (row * width + x) * 4;
    rgba[o] = c[0]!; rgba[o + 1] = c[1]!; rgba[o + 2] = c[2]!; rgba[o + 3] = alpha;
  };
  const pal = (i: number): number[] => palette[i] ?? [0, 0, 0];

  if (compression === BI_RLE8 || compression === BI_RLE4) {
    if (topDown) throw new BmpDecodeError('top-down RLE is not valid');
    // Pixels an RLE stream skips over (delta, early end of line) are transparent.
    let p = dataOffset, x = 0, y = 0;
    const set = (i: number): void => { if (x < width && y < height) put(x, y, pal(i)); x++; };
    while (y < height) {
      need(p + 2);
      const n = buf[p]!, v = buf[p + 1]!;
      p += 2;
      if (n > 0) {
        for (let i = 0; i < n; i++) set(compression === BI_RLE8 ? v : i % 2 === 0 ? v >> 4 : v & 15);
      } else if (v === 0) { x = 0; y++; }
      else if (v === 1) break;
      else if (v === 2) { need(p + 2); x += buf[p]!; y += buf[p + 1]!; p += 2; }
      else {
        const bytes = compression === BI_RLE8 ? v : (v + 1) >> 1;
        need(p + bytes);
        for (let i = 0; i < v; i++) set(compression === BI_RLE8 ? buf[p + i]! : i % 2 === 0 ? buf[p + (i >> 1)]! >> 4 : buf[p + (i >> 1)]! & 15);
        p += bytes + (bytes & 1);
      }
    }
    return { width, height, rgba };
  }

  const stride = Math.ceil((width * bpp) / 32) * 4;
  need(dataOffset + stride * (height - 1) + Math.ceil((width * bpp) / 8));
  let anyAlpha = false;
  for (let y = 0; y < height; y++) {
    const rowStart = dataOffset + y * stride;
    for (let x = 0; x < width; x++) {
      if (bpp <= 8) {
        const bit = x * bpp;
        const byte = buf[rowStart + (bit >> 3)]!;
        put(x, y, pal((byte >> (8 - bpp - (bit & 7))) & ((1 << bpp) - 1)));
      } else if (bpp === 24) {
        const o = rowStart + x * 3;
        put(x, y, [buf[o + 2]!, buf[o + 1]!, buf[o]!]);
      } else {
        const px = bpp === 16 ? dv.getUint16(rowStart + x * 2, true) : dv.getUint32(rowStart + x * 4, true);
        const alpha = read(px, a, 255);
        if (a && alpha !== 0) anyAlpha = true;
        put(x, y, [read(px, r, 0), read(px, g, 0), read(px, b, 0)], alpha);
      }
    }
  }
  // An alpha channel that is zero everywhere was never filled in: the image is opaque.
  if (a && !anyAlpha) for (let i = 3; i < rgba.length; i += 4) rgba[i] = 255;
  return { width, height, rgba };
}
