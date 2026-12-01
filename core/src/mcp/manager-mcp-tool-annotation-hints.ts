// Split from manager.ts — tool annotation heuristics for MCP tools.

import { normalizeMcpToolName } from './manager-resolve-mcp-server-headers';
import { classifyMcpToolForCollapse } from './classify-collapse';

const READ_ONLY_VERBS = ['get', 'list', 'search', 'find', 'read', 'view', 'show', 'describe', 'fetch', 'query'];
const DESTRUCTIVE_VERBS = ['delete', 'remove', 'drop', 'destroy', 'purge', 'clear', 'truncate'];
const OPEN_WORLD_VERBS = ['web', 'fetch', 'http', 'curl', 'download', 'upload', 'send', 'post'];

export type McpToolAnnotationHints = {
  readOnlyHint?: boolean;
  destructiveHint?: boolean;
  openWorldHint?: boolean;
};

/**
 * Derive read-only/destructive/open-world hints for an MCP tool name when the
 * server did not supply `annotations`. Unions verb heuristics with the curated
 * collapse classifier so low-signal read/search ops still classify correctly.
 */
export function deriveMcpToolAnnotationHints(toolName: string): McpToolAnnotationHints {
  const lower = toolName.toLowerCase();
  const tokens = new Set(normalizeMcpToolName(toolName).split('_').filter(Boolean));
  const classify = (verbs: string[]) => verbs.some((v) => tokens.has(v) || lower.startsWith(v));
  const collapse = classifyMcpToolForCollapse('', toolName);
  const isReadOnly = classify(READ_ONLY_VERBS) || collapse.isRead || collapse.isSearch;
  const isDestructive = classify(DESTRUCTIVE_VERBS);
  const isOpenWorld = classify(OPEN_WORLD_VERBS);
  return {
    readOnlyHint: isReadOnly || undefined,
    destructiveHint: isDestructive || undefined,
    openWorldHint: isOpenWorld || undefined,
  };
}