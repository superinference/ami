// Split from manager.ts — unified MCP config diagnostics list builder.

import type { McpConfigDiagnostic, McpConfigError } from './manager-resolve-disabled-mcp-servers';

export type McpConfigDiagnosticsInput = {
  fileErrors: Iterable<McpConfigError>;
  validationErrors: Iterable<readonly [string, string]>;
  validationSources: ReadonlyMap<string, string>;
  serverSources: ReadonlyMap<string, string>;
  configWarnings: Iterable<readonly [string, string[]]>;
  suppressedDuplicates: Iterable<readonly [string, string]>;
};

/**
 * Unified, severity-tagged, per-entry MCP config diagnostics: one flat list that
 * merges whole-file PARSE failures, per-server VALIDATION errors, recoverable
 * WARNINGS, and suppressed-duplicate notices. Fatal diagnostics sort before
 * warnings; within a severity, entries order by server name.
 */
export function buildMcpConfigDiagnostics(input: McpConfigDiagnosticsInput): McpConfigDiagnostic[] {
  const fatal: McpConfigDiagnostic[] = [];
  const warnings: McpConfigDiagnostic[] = [];
  for (const err of input.fileErrors) {
    fatal.push({ severity: 'fatal', path: err.path, message: err.message });
  }
  for (const [name, message] of input.validationErrors) {
    fatal.push({
      severity: 'fatal',
      serverName: name,
      path: input.validationSources.get(name) ?? input.serverSources.get(name),
      jsonPath: `mcpServers.${name}`,
      message,
    });
  }
  for (const [name, list] of input.configWarnings) {
    for (const message of list) {
      warnings.push({
        severity: 'warning',
        serverName: name,
        path: input.serverSources.get(name),
        jsonPath: `mcpServers.${name}`,
        message,
      });
    }
  }
  for (const [name, duplicateOf] of input.suppressedDuplicates) {
    warnings.push({
      severity: 'warning',
      serverName: name,
      jsonPath: `mcpServers.${name}`,
      message: `MCP server "${name}" was suppressed: it duplicates the already-configured "${duplicateOf}" (first-wins precedence).`,
    });
  }
  const byServer = (a: McpConfigDiagnostic, b: McpConfigDiagnostic): number =>
    (a.serverName ?? '').localeCompare(b.serverName ?? '');
  fatal.sort(byServer);
  warnings.sort(byServer);
  return [...fatal, ...warnings];
}