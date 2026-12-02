// Extracted from client.ts
import type { McpOAuthProvider } from './oauth';
import { getMcpUserAgent } from './client-mcp-elicitation-request';
import { MCP_STDERR_TAIL_LINES } from './client-validate-mcp-notification-params';

export function formatMcpRequestTimeoutMessage(
  method: string,
  params: Record<string, unknown>,
  timeoutMs: number,
  serverName: string | undefined,
): string {
  if (method === 'tools/call') {
    const server = serverName ?? 'unknown';
    const tool = typeof params.name === 'string' ? params.name : 'unknown';
    return `MCP server "${server}" tool "${tool}" timed out after ${Math.max(1, Math.floor(timeoutMs / 1000))}s`;
  }
  return `MCP request '${method}' timed out after ${timeoutMs}ms`;
}

/** Retain the last `maxLines` non-empty stderr lines (mutates `tail` in place). */
export function appendMcpStderrTailLines(tail: string[], text: string, maxLines: number = MCP_STDERR_TAIL_LINES): void {
  for (const line of text.split('\n')) {
    if (line.length === 0) continue;
    tail.push(line);
  }
  if (tail.length > maxLines) {
    tail.splice(0, tail.length - maxLines);
  }
}

export async function buildMcpStreamHeaders(options: {
  accept: string;
  headers: Record<string, string>;
  protocolVersion: string | null;
  httpSessionId: string | null;
  oauth?: McpOAuthProvider;
}): Promise<Record<string, string>> {
  const authHeader = options.oauth ? await options.oauth.authorizationHeader() : null;
  const headers: Record<string, string> = {
    Accept: options.accept,
    'User-Agent': getMcpUserAgent(),
    ...options.headers,
  };
  if (options.protocolVersion) headers['MCP-Protocol-Version'] = options.protocolVersion;
  if (options.httpSessionId) headers['Mcp-Session-Id'] = options.httpSessionId;
  if (authHeader && !headers.Authorization && !headers.authorization) headers.Authorization = authHeader;
  return headers;
}

/** POST a JSON-RPC response back to the HTTP endpoint for a server→client request (best-effort). */
export function postMcpHttpServerResponse(
  url: string,
  id: number,
  payload: { result: unknown } | { error: { code: number; message: string } },
  requestTimeout: number,
  buildHeaders: (accept: string) => Promise<Record<string, string>>,
): void {
  const http = url.startsWith('https') ? require('https') : require('http');
  buildHeaders('application/json, text/event-stream').then((streamHeaders) => {
    const headers = { 'Content-Type': 'application/json', ...streamHeaders };
    const req = http.request(new URL(url), { method: 'POST', headers, timeout: requestTimeout }, (res: { resume: () => void }) => res.resume());
    req.on('error', () => { /* best-effort */ });
    req.on('timeout', () => { try { req.destroy(); } catch { /* ignore */ } });
    req.write(JSON.stringify({ jsonrpc: '2.0', id, ...payload }));
    req.end();
  }).catch(() => { /* best-effort */ });
}