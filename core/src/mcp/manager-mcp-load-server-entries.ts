// Split from manager.ts — load MCP server entries from a config map.

import { hashMcpServerEntry } from './manager-find-mcp-config-scopes';
import { normalizeMcpServerEntry, detectWindowsNpxWrapperWarning } from './manager-resolve-mcp-server-headers';
import { validateMcpServerConfigShape } from './manager-mcp-server-validation';
import type { McpServerScope } from './manager-resolve-disabled-mcp-servers';
import type { McpServerConfig } from './manager-mcp-server-config';

export type LoadMcpServerEntriesCtx = {
  scope: McpServerScope;
  sourcePath?: string;
  projectScoped?: boolean;
  platform: NodeJS.Platform;
  allowManagedServersOnly: boolean;
  isServerDenied: (name: string, config: McpServerConfig) => boolean;
  isLive: (name: string) => boolean;
  projectMcpStatus: (name: string) => 'approved' | 'rejected' | 'pending';
  expandConfig: (cfg: McpServerConfig, missing: Set<string>) => McpServerConfig;
  recordServerScope: (name: string, scope: McpServerScope, sourcePath?: string) => void;
  recordConfigHash: (name: string, hash: string) => void;
  setValidationError: (name: string, message: string, sourcePath?: string) => void;
  clearValidationError: (name: string) => void;
  setConfigWarnings: (name: string, warnings: string[]) => void;
  clearConfigWarnings: (name: string) => void;
  recordSuppressedDuplicate: (name: string, duplicateOf: string) => void;
  addPendingServer: (name: string, config: McpServerConfig, opts?: { needsApproval?: boolean }) => void;
  addServer: (name: string, config: McpServerConfig) => void;
  log: (message: string) => void;
  emit: (event: string, ...args: unknown[]) => boolean;
};

/**
 * Load a map of `{ name: serverConfig }` entries with per-server isolation, validation,
 * env expansion, denylist skipping, and project approval gating.
 */
export function loadMcpServerEntries(
  servers: Record<string, unknown>,
  ctx: LoadMcpServerEntriesCtx,
): void {
  for (const [name, serverConfig] of Object.entries(servers)) {
    if (ctx.allowManagedServersOnly && ctx.scope !== 'enterprise') {
      ctx.log(`skipping non-managed MCP server "${name}": only admin-managed MCP servers are allowed (allowManagedMcpServersOnly)`);
      ctx.emit('config-blocked', name, 'allowManagedMcpServersOnly');
      continue;
    }
    try {
      const normalized = normalizeMcpServerEntry(serverConfig);
      const issues = validateMcpServerConfigShape(normalized);
      if (issues.length > 0) {
        const msg = issues.join('; ');
        ctx.setValidationError(name, msg, ctx.sourcePath);
        ctx.log(`invalid MCP server "${name}": ${msg}`);
        ctx.emit('config-invalid', name, issues);
        continue;
      }
      ctx.clearValidationError(name);
      const cfg = normalized as McpServerConfig;
      if (!cfg.command && !cfg.url) continue;
      const missing = new Set<string>();
      const expanded = ctx.expandConfig(cfg, missing);
      const warnings: string[] = [];
      if (missing.size > 0) {
        const list = [...missing];
        ctx.log(`MCP server "${name}" references unset env var(s): ${list.join(', ')}`);
        warnings.push(...list);
      }
      const npxWarning = detectWindowsNpxWrapperWarning(expanded, ctx.platform);
      if (npxWarning) {
        ctx.log(`MCP server "${name}": ${npxWarning}`);
        warnings.push(npxWarning);
      }
      if (warnings.length > 0) {
        ctx.setConfigWarnings(name, warnings);
        ctx.emit('config-warning', name, warnings);
      } else {
        ctx.clearConfigWarnings(name);
      }
      if (ctx.isServerDenied(name, expanded)) {
        ctx.log(`skipping denied MCP server "${name}"`);
        continue;
      }
      if (ctx.projectScoped && ctx.projectMcpStatus(name) === 'rejected') {
        ctx.log(`skipping rejected project MCP server "${name}"`);
        continue;
      }
      if (ctx.isLive(name)) {
        ctx.recordSuppressedDuplicate(name, name);
        ctx.log(`suppressing duplicate MCP server "${name}": a server with this name is already configured (first-wins)`);
        ctx.emit('duplicate-suppressed', name, name);
        continue;
      }
      ctx.recordServerScope(name, ctx.scope, ctx.sourcePath);
      ctx.recordConfigHash(name, hashMcpServerEntry(serverConfig));
      if (ctx.projectScoped && ctx.projectMcpStatus(name) === 'pending') {
        ctx.log(`project MCP server "${name}" requires approval — registered pending`);
        ctx.addPendingServer(name, expanded, { needsApproval: true });
        continue;
      }
      ctx.addServer(name, expanded);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      ctx.setValidationError(name, message, ctx.sourcePath);
      ctx.log(`failed to load MCP server "${name}": ${message}`);
      ctx.emit('config-invalid', name, [message]);
    }
  }
}