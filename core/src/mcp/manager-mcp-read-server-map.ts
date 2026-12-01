// Split from manager.ts — read/parse MCP JSON config files + fatal diagnostics.

import * as fs from 'fs';
import { stripJsonBom } from './manager-find-mcp-config-scopes';
import type { McpConfigError } from './manager-resolve-disabled-mcp-servers';

export type ReadMcpServerMapHooks = {
  /** Clear a prior parse error for `configPath` (missing file or clean parse). */
  clearFileError: (configPath: string) => void;
  /** Record a fatal whole-file diagnostic and notify listeners. */
  recordFatalError: (diag: McpConfigError) => void;
  log: (message: string) => void;
};

/**
 * Read + parse an MCP config file into its `{ name: entry }` server map, with the
 * same diagnostics as {@link McpManager.loadFromConfig}: a MISSING file returns `null`
 * silently (expected); an UNREADABLE file (EACCES/EISDIR) and a MALFORMED file
 * (invalid JSON) each record a distinct fatal {@link McpConfigError} and return
 * `null`; a clean parse clears any stale error for the path and returns the server
 * map (or `null` when the top level is not an object).
 */
export function readMcpServerMap(
  configPath: string,
  hooks: ReadMcpServerMapHooks,
): Record<string, unknown> | null {
  if (!fs.existsSync(configPath)) {
    hooks.clearFileError(configPath);
    return null;
  }
  let raw: string;
  try {
    raw = fs.readFileSync(configPath, 'utf-8');
  } catch (err) {
    const code = (err as { code?: string })?.code;
    const hint = code === 'EACCES'
      ? 'Check the file permissions (it is not readable by the current user).'
      : code === 'EISDIR'
        ? 'A directory exists at this path where an MCP config file was expected — remove it or point MCP at the file.'
        : 'Ensure the path is a readable MCP config file.';
    const message = `Cannot read MCP config "${configPath}"${code ? ` (${code})` : ''}: ${err instanceof Error ? err.message : String(err)}. ${hint}`;
    const diag: McpConfigError = { path: configPath, message, severity: 'fatal' };
    hooks.recordFatalError(diag);
    hooks.log(message);
    return null;
  }
  try {
    const stripped = stripJsonBom(raw).replace(/^\s*\/\/.*$/gm, '');
    const config = JSON.parse(stripped);
    hooks.clearFileError(configPath);
    const servers = config?.mcpServers ?? config;
    if (typeof servers !== 'object' || servers === null || Array.isArray(servers)) return null;
    return servers as Record<string, unknown>;
  } catch (err) {
    const reason = err instanceof Error ? err.message : String(err);
    const message = `Failed to parse MCP config "${configPath}" as JSON: ${reason}. `
      + 'Check for a trailing comma, an unquoted key, a missing comma between entries, or an unclosed brace/bracket.';
    const diag: McpConfigError = { path: configPath, message, severity: 'fatal' };
    hooks.recordFatalError(diag);
    hooks.log(message);
    return null;
  }
}