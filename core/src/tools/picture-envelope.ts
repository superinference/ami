/**
 * The shape of a tool result that carries pictures, and the check of an image's real format. A leaf module:
 * anything that must tell pictures from text imports it.
 */
import type { ImageContent } from '../types';

/**
 * Detect an image's real media type from its leading magic bytes, independent of
 * the file extension (which an untrusted/mislabeled file can lie about). Returns
 * the canonical `image/*` media type, or null when the bytes match no known
 * image signature. This is the single source of truth for content-based image
 * format detection (file reads, pasted images, attachment normalization) so the
 * logic is never re-implemented per call site. Mirrors the reference's
 * detectImageFormatFromBuffer / detectImageFormatFromBase64.
 */
export function detectImageFormatFromBuffer(buf: Buffer): string | null {
  if (buf.length >= 8
      && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47
      && buf[4] === 0x0d && buf[5] === 0x0a && buf[6] === 0x1a && buf[7] === 0x0a) {
    return 'image/png';
  }
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    return 'image/jpeg';
  }
  // "GIF87a" / "GIF89a"
  if (buf.length >= 6
      && buf[0] === 0x47 && buf[1] === 0x49 && buf[2] === 0x46 && buf[3] === 0x38
      && (buf[4] === 0x37 || buf[4] === 0x39) && buf[5] === 0x61) {
    return 'image/gif';
  }
  // "RIFF"...."WEBP"
  if (buf.length >= 12
      && buf[0] === 0x52 && buf[1] === 0x49 && buf[2] === 0x46 && buf[3] === 0x46
      && buf[8] === 0x57 && buf[9] === 0x45 && buf[10] === 0x42 && buf[11] === 0x50) {
    return 'image/webp';
  }
  // "BM" — Windows bitmap (WSL2/Windows clipboard emits these; the API rejects BMP).
  if (buf.length >= 2 && buf[0] === 0x42 && buf[1] === 0x4d) {
    return 'image/bmp';
  }
  return null;
}

/** Detect an image's media type from a base64 payload via its decoded magic bytes. */
export function detectImageFormatFromBase64(data: string): string | null {
  // Only the leading bytes are needed; decode a short prefix to avoid materializing
  // a large buffer just to read a signature.
  const prefix = data.slice(0, 24);
  // Base64 decoding of a string never throws (invalid characters are skipped).
  return detectImageFormatFromBuffer(Buffer.from(prefix, 'base64'));
}

/**
 * Parse a tool-result output string into ImageContent block(s) when it is the
 * image JSON that file_read emits ({type:'image',source:{type:'base64',...}}),
 * else null. Fast-guarded so ordinary text outputs are never JSON.parsed.
 */
export function parseImageToolOutput(output: string): ImageContent[] | null {
  if (typeof output !== 'string') return null;
  const t = output.trimStart();
  if (!t.startsWith('{')) return null;
  if (!t.includes('"type":"image"') && !t.includes('"type": "image"')) return null;
  try {
    const parsed = JSON.parse(output);
    if (parsed && parsed.type === 'image' && parsed.source && parsed.source.type === 'base64'
        && typeof parsed.source.media_type === 'string' && typeof parsed.source.data === 'string') {
      // Normalize an untrusted image block: trust the actual magic bytes over the
      // declared media_type so a mislabeled block (e.g. JPEG tagged image/png) is
      // corrected before it reaches the provider, which would otherwise reject it.
      const sniffed = detectImageFormatFromBase64(parsed.source.data);
      if (sniffed && sniffed !== parsed.source.media_type) {
        parsed.source.media_type = sniffed;
      }
      return [parsed as ImageContent];
    }
  } catch {}
  return null;
}

/** Kind of tool output that carried extracted images (drives the engine's note).
 *  `notebook`/`pdf`/`video` are file reads (a video's are frames, with their times);
 *  `mcp` is an MCP tool result whose image content blocks are forwarded as
 *  first-class multimodal content (see mcp-tool.ts). */
export const FILE_IMAGES_KINDS = ['notebook', 'pdf', 'mcp', 'video'] as const;

export type FileImagesKind = (typeof FILE_IMAGES_KINDS)[number];

/**
 * Build a file_read output that carries extracted images (notebook cell outputs,
 * rendered PDF pages) alongside the text. The engine renders `text` as the tool
 * result and queues `images` as multimodal blocks. Single canonical shape so each
 * image-bearing reader (notebook, PDF, video) reuses the same protocol. A video's
 * frames carry `frameTimes`, the second each was taken at.
 */
export function buildFileImagesOutput(kind: FileImagesKind, text: string, images: ImageContent[], extra: { frameTimes?: number[] } = {}): string {
  return JSON.stringify({ type: 'file_images', kind, text, images, ...(extra.frameTimes ? { frameTimes: extra.frameTimes } : {}) });
}

/**
 * Parse a file_read output that carries extracted images, returning the kind, the
 * text, and the image blocks. Returns null for any other output. Mirrors the reference's
 * notebook/PDF image-output extraction.
 */
export function parseFileImagesOutput(output: string): { kind: FileImagesKind; text: string; images: ImageContent[]; frameTimes?: number[] } | null {
  if (typeof output !== 'string') return null;
  const t = output.trimStart();
  if (!t.startsWith('{') || !t.includes('"type":"file_images"')) return null;
  try {
    const parsed = JSON.parse(output);
    if (parsed && parsed.type === 'file_images' && (FILE_IMAGES_KINDS as readonly string[]).includes(parsed.kind)
        && typeof parsed.text === 'string' && Array.isArray(parsed.images)) {
      const images = (parsed.images as unknown[]).filter((i): i is ImageContent =>
        !!i && typeof i === 'object'
        && (i as ImageContent).type === 'image'
        && !!(i as ImageContent).source
        && (i as ImageContent).source.type === 'base64'
        && typeof (i as ImageContent).source.media_type === 'string'
        && typeof (i as ImageContent).source.data === 'string');
      if (images.length === 0) return null;
      // Frame times count only when there is one, a number, for every image kept.
      const times = parsed.frameTimes;
      const frameTimes = Array.isArray(times) && times.length === images.length && images.length === parsed.images.length
        && times.every((t: unknown) => typeof t === 'number' && Number.isFinite(t)) ? times as number[] : undefined;
      return { kind: parsed.kind, text: parsed.text, images, ...(frameTimes ? { frameTimes } : {}) };
    }
  } catch {}
  return null;
}

/**
 * Extract the coordinate-mapping metadata note from a file_read image output, if
 * present, so the engine can surface it to the model alongside the image block.
 * Returns null for non-image outputs or images with no metadata.
 */
export function parseImageToolMetadata(output: string): string | null {
  if (typeof output !== 'string') return null;
  const t = output.trimStart();
  if (!t.startsWith('{') || !t.includes('"metadata"')) return null;
  try {
    const parsed = JSON.parse(output);
    if (parsed && parsed.type === 'image' && typeof parsed.metadata === 'string') {
      return parsed.metadata;
    }
  } catch {}
  return null;
}
