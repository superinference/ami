// Split from manager.ts — hot-reload diff for MCP config files.

import { hashMcpServerEntry } from './manager-find-mcp-config-scopes';

export type McpConfigReloadLiveState = {
  /** Whether a server name has a live client or pending registration. */
  isLive: (name: string) => boolean;
  /** Content hash recorded at last register for config-loaded servers. */
  configHash: (name: string) => string | undefined;
  /** Server names previously loaded from the target config path. */
  namesFromSourcePath: (configPath: string) => string[];
};

export type McpConfigReloadPlan = {
  added: string[];
  changed: string[];
  removed: string[];
  unchanged: string[];
  /** Entries to pass to loadServerEntries (added + changed only). */
  toLoad: Record<string, unknown>;
  /** Names that should be removed before re-load (changed entries). */
  tearDownBeforeLoad: string[];
  /** Names absent from the new file but previously from this path. */
  staleRemovals: string[];
};

/**
 * Diff a freshly-read MCP server map against live state for {@link McpManager.reloadFromConfig}.
 * Does not mutate the manager — callers apply `tearDownBeforeLoad`, `staleRemovals`, and `toLoad`.
 */
export function planMcpConfigReload(
  configPath: string,
  servers: Record<string, unknown>,
  live: McpConfigReloadLiveState,
): McpConfigReloadPlan {
  const newNames = new Set(Object.keys(servers));
  const previouslyFromThisFile = live.namesFromSourcePath(configPath);

  const added: string[] = [];
  const changed: string[] = [];
  const removed: string[] = [];
  const unchanged: string[] = [];
  const tearDownBeforeLoad: string[] = [];
  const toLoad: Record<string, unknown> = {};

  for (const [name, entry] of Object.entries(servers)) {
    const hash = hashMcpServerEntry(entry);
    const isLive = live.isLive(name);
    if (isLive && live.configHash(name) === hash) {
      unchanged.push(name);
      continue;
    }
    if (isLive) {
      tearDownBeforeLoad.push(name);
      changed.push(name);
    } else {
      added.push(name);
    }
    toLoad[name] = entry;
  }

  const staleRemovals: string[] = [];
  for (const name of previouslyFromThisFile) {
    if (!newNames.has(name)) {
      staleRemovals.push(name);
      removed.push(name);
    }
  }

  return { added, changed, removed, unchanged, toLoad, tearDownBeforeLoad, staleRemovals };
}