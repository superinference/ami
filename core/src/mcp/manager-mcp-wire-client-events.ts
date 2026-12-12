// Split from manager.ts — attach MCP client transport events to the manager bus.

import type {
  McpClient,
  McpElicitationRequest,
  McpElicitationResult,
  McpLogMessage,
  McpSamplingRequest,
  McpSamplingResult,
  McpTerminalError,
  McpIdeSelection,
  McpIdeAtMention,
} from './client';
import type { McpLogSinkOptions } from './log-sink';
import { isRemoteMcpTransport } from './manager-resolve-mcp-server-headers';
import type { McpServerConfig } from './manager-mcp-server-config';

export type WireMcpClientEventsDeps = {
  name: string;
  client: McpClient;
  getConfig: () => McpServerConfig | undefined;
  effectiveTransport: (config: McpServerConfig | undefined) => McpServerConfig['transport'];
  isIntentionalDisconnect: () => boolean;
  markIntentionalDisconnect: () => void;
  clearIntentionalDisconnect: () => void;
  isDisabled: (name: string) => boolean;
  clientsMap: Map<string, McpClient>;
  log: (message: string) => void;
  logMcpError: (name: string, err: unknown, opts?: McpLogSinkOptions) => void;
  logMcpDebug: (name: string, msg: string, opts?: McpLogSinkOptions) => void;
  mcpLogOpts: () => McpLogSinkOptions | undefined;
  emit: (event: string, ...args: unknown[]) => boolean;
  toolPollerUnregister: (name: string) => void;
  toolPollerRegister: (name: string, pollTools: McpServerConfig['pollTools']) => void;
  markEverConnected: (name: string) => boolean;
  scheduleReconnect: (name: string) => void;
  invalidateToolCache: (name: string) => void;
  refreshToolsForServer: (name: string) => Promise<void>;
  getElicitationHandler: () => ((serverName: string, request: McpElicitationRequest) => Promise<McpElicitationResult>) | null;
  getSamplingHandler: () => ((serverName: string, request: McpSamplingRequest, signal?: AbortSignal) => Promise<McpSamplingResult>) | null;
};

/** Wire every transport/client event for one server onto the manager's public bus. */
export function wireMcpClientEvents(deps: WireMcpClientEventsDeps): void {
  const { name, client } = deps;

  client.on('error', (err) => {
    deps.logMcpError(name, err, deps.mcpLogOpts());
    deps.emit('server-error', name, err);
  });
  client.on('close', (code, uptimeMs) => {
    deps.toolPollerUnregister(name);
    deps.emit('server-close', name, code, uptimeMs);
    // A close nobody asked for is a connection change: report it so the drop is not
    // silent (a later successful reconnect reports `ready` again → recovered).
    if (!deps.isIntentionalDisconnect() && deps.clientsMap.get(name) === client) {
      deps.emit('server-state-changed', name, code === 0 ? 'stopped' : 'error');
    }
    const cfg = deps.getConfig();
    const t = deps.effectiveTransport(cfg);
    if (isRemoteMcpTransport(t)
      && cfg?.autoReconnect !== false
      && !deps.isIntentionalDisconnect()
      && deps.clientsMap.get(name) === client
      && !deps.isDisabled(name)) {
      deps.log(`remote MCP '${name}' transport closed, scheduling reconnect`);
      deps.scheduleReconnect(name);
    }
  });
  client.on('ready', () => {
    deps.markEverConnected(name);
    deps.toolPollerRegister(name, deps.getConfig()?.pollTools);
    deps.emit('server-ready', name);
  });
  client.on('needs-auth', () => {
    deps.log(`MCP '${name}' needs re-authentication (token revoked/expired)`);
    deps.emit('server-state-changed', name, 'needs-auth');
  });
  client.on('notification', (method: string, params: unknown) => deps.emit('notification', name, method, params));

  client.on('terminal-error', (classified: McpTerminalError) => {
    deps.log(`Terminal error for ${name}: [${classified.code}] ${classified.message}`);
    deps.logMcpError(name, `[${classified.code}] ${classified.message}`, deps.mcpLogOpts());
    deps.emit('terminal-error', name, classified);
  });

  client.on('session-expired', () => {
    deps.log(`Session expired for ${name}, clearing cache and reconnecting`);
    deps.invalidateToolCache(name);
    deps.emit('session-expired', name);
  });

  client.on('tools-changed', () => {
    deps.log(`Tool list changed for ${name}, refreshing`);
    void deps.refreshToolsForServer(name).catch(() => {});
    deps.emit('tools-changed', name);
  });

  client.on('resources-changed', () => {
    deps.log(`Resource list changed for ${name}`);
    deps.emit('resources-changed', name);
  });

  client.on('prompts-changed', () => {
    deps.log(`Prompt list changed for ${name}`);
    deps.emit('prompts-changed', name);
  });

  client.on('log', (msg: McpLogMessage) => {
    const text = typeof msg.data === 'string' ? msg.data : JSON.stringify(msg.data);
    if (msg.level === 'error') deps.logMcpError(name, text, deps.mcpLogOpts());
    else deps.logMcpDebug(name, text, deps.mcpLogOpts());
    deps.emit('server-log', name, msg);
  });
  client.on('resource-updated', (uri: string) => deps.emit('resource-updated', name, uri));
  client.on('tool-progress', (p: { name: string; percent?: number; message?: string }) => deps.emit('tool-progress', name, p));
  client.on('pagination-capped', (method: string, count: number) => {
    deps.log(`Pagination cap hit for ${name} on ${method} (${count} items)`);
    deps.emit('pagination-capped', name, method, count);
  });
  client.on('ide-selection', (sel: McpIdeSelection) => deps.emit('ide-selection', name, sel));
  client.on('ide-at-mentioned', (m: McpIdeAtMention) => deps.emit('ide-at-mentioned', name, m));
  client.on('notification-error', (method: string, err: Error) => {
    deps.log(`Notification handler error for ${name} on ${method}: ${err.message}`);
    deps.emit('notification-error', name, method, err);
  });

  client.onElicitation = (request) => {
    const handler = deps.getElicitationHandler();
    return handler
      ? handler(name, request)
      : Promise.resolve({ action: 'decline' as const });
  };
  client.onSampling = (request, signal) => {
    const handler = deps.getSamplingHandler();
    return handler
      ? handler(name, request, signal)
      : Promise.reject(new Error(`sampling not supported (no handler) for server '${name}'`));
  };

  deps.clearIntentionalDisconnect();
}