// Extracted from client.ts
import { MIN_MCP_BUFFER } from './client-mcp-elicitation-request';

export const DEFAULT_MCP_MAX_RESPONSE_BYTES = 10 * 1024 * 1024; // 10 MB
const MAX_MCP_BUFFER = 100 * 1024 * 1024; // 100 MB

/**
 * Hard cap on the stdio read buffer (L31). A stdio MCP server streams
 * newline-delimited JSON over stdout and we accumulate bytes in `this.buffer`
 * until a newline completes a message. A malicious/buggy server that never
 * sends a newline (or emits one gigantic line) would otherwise grow this buffer
 * without bound → memory-exhaustion DoS. When the un-terminated remainder left
 * after extracting complete messages exceeds this cap, the buffer is dropped and
 * a `protocol-error` is emitted; complete messages parsed on the same pass are
 * unaffected, so normal framing keeps working.
 */
export const MCP_MAX_STDIO_BUFFER = 16 * 1024 * 1024; // 16 MiB

export function boundMcpResponse(
  content: string,
  maxBytes: number = DEFAULT_MCP_MAX_RESPONSE_BYTES,
): { content: string; truncated: boolean; originalBytes: number } {
  const originalBytes = Buffer.byteLength(content, 'utf-8');
  if (originalBytes <= maxBytes) {
    return { content, truncated: false, originalBytes };
  }
  const buf = Buffer.from(content, 'utf-8');
  let end = maxBytes;
  // Walk back to avoid splitting a multi-byte UTF-8 character
  while (end > 0 && (buf[end] & 0xc0) === 0x80) end--;
  const truncated = buf.subarray(0, end).toString('utf-8');
  return {
    content: `${truncated}\n\n[Response truncated: ${originalBytes} bytes → ${maxBytes} bytes. Set MCP_MAX_RESPONSE_BYTES to increase limit.]\n\nThe tool output was truncated. If this MCP server provides pagination or filtering tools, use them to retrieve specific portions of the data. If pagination is not available, inform the user that you are working with truncated output and results may be incomplete.`,
    truncated: true,
    originalBytes,
  };
}

export function validateMcpBufferSize(size: unknown): number {
  if (size === undefined || size === null) return DEFAULT_MCP_MAX_RESPONSE_BYTES;
  const n = typeof size === 'string' ? Number(size) : Number(size);
  if (!Number.isFinite(n)) return DEFAULT_MCP_MAX_RESPONSE_BYTES;
  if (n < MIN_MCP_BUFFER) return MIN_MCP_BUFFER;
  if (n > MAX_MCP_BUFFER) return MAX_MCP_BUFFER;
  return n;
}

/**
 * HTTP status codes on the GET stream that indicate a PERMANENT server-side
 * rejection of the credential — retrying would just re-send the same rejected
 * bearer/session in a loop. On any of these the stream closes immediately
 * without reconnecting. (404 is handled separately as "stream unsupported →
 * degrade to POST-only", so it is NOT in this set.) Mirrors the reference's
 * SSETransport PERMANENT_HTTP_CODES minus the 404 special-case.
 */
export const PERMANENT_HTTP_STREAM_CODES = new Set([401, 403]);