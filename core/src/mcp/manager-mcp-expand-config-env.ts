// Split from manager.ts — env + plugin var expansion for MCP server configs.

import { expandEnvVarsTracked } from './manager-resolve-mcp-server-headers';
import { substitutePluginMcpVars } from './manager-find-mcp-config-scopes';
import type { PluginMcpVars } from './manager-find-mcp-config-scopes';
import type { McpServerConfig } from './manager-mcp-server-config';

/**
 * Expand `${ENV}` references and plugin substitution tokens in a server config's
 * command/args/url/env fields and
 * container build directory. Collects unset env var names into `missingOut` when
 * provided. Injects `CLAUDE_PLUGIN_ROOT` / `CLAUDE_PLUGIN_DATA` for stdio plugin
 * servers without running those paths through env expansion (reference parity).
 */
export function expandMcpServerConfigEnv(
  config: McpServerConfig,
  missingOut?: Set<string>,
): McpServerConfig {
  const result = { ...config };
  const pluginVars: PluginMcpVars = {
    userConfig: config.userConfig,
    pluginRoot: config.pluginRoot,
    pluginDataDir: config.pluginDataDir,
  };
  const hasPluginVars = config.userConfig !== undefined || config.pluginRoot !== undefined || config.pluginDataDir !== undefined;
  const expand = (v: string): string => {
    const substituted = hasPluginVars ? substitutePluginMcpVars(v, pluginVars) : v;
    const { expanded, missingVars } = expandEnvVarsTracked(substituted);
    if (missingOut) for (const m of missingVars) missingOut.add(m);
    return expanded;
  };

  if (result.command) {
    result.command = expand(result.command);
  }
  if (result.args) {
    result.args = result.args.map(expand);
  }
  if (result.url) {
    result.url = expand(result.url);
  }
  if (result.containerConfig?.build) {
    result.containerConfig = { ...result.containerConfig, build: expand(result.containerConfig.build) };
  }
  if (result.env) {
    const expanded: Record<string, string> = {};
    for (const [k, v] of Object.entries(result.env)) {
      expanded[k] = expand(v);
    }
    result.env = expanded;
  }

  const isStdio = !result.url && (result.transport === undefined || result.transport === 'stdio');
  if (isStdio && (config.pluginRoot !== undefined || config.pluginDataDir !== undefined)) {
    const injected: Record<string, string> = {};
    if (config.pluginRoot !== undefined) injected.CLAUDE_PLUGIN_ROOT = config.pluginRoot;
    if (config.pluginDataDir !== undefined) injected.CLAUDE_PLUGIN_DATA = config.pluginDataDir;
    result.env = { ...injected, ...(result.env ?? {}) };
  }

  return result;
}