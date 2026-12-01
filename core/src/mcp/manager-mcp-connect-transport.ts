// Split from manager.ts — MCP remote transport connect dispatch + transient retry.

import type { McpClient } from './client';
import { headersHaveKeychainSecretRef } from './secret-store';
import type { McpSecretStore } from './secret-store';
import { resolveMcpServerHeaders } from './manager-resolve-mcp-server-headers';
import { isRemoteMcpTransport } from './manager-resolve-mcp-server-headers';
import { isHandshakeFailure, isTransientConnectError } from './manager-mcp-policy-compile';
import { handshakeError, isAuthRequiredError } from './manager-resolve-disabled-mcp-servers';
import type { McpLogSinkOptions } from './log-sink';
import type { McpServerConfig } from './manager-mcp-server-config';

export type ConnectMcpTransportHooks = {
  isHeadersHelperTrusted: (name: string) => boolean;
  log: (message: string) => void;
  logMcpDebug: (name: string, msg: string, opts?: McpLogSinkOptions) => void;
  logMcpError: (name: string, err: unknown, opts?: McpLogSinkOptions) => void;
  recordConfigWarning: (name: string, warning: string) => void;
  recordNeedsAuth: (name: string) => void;
  clearNeedsAuth: (name: string) => void;
  mcpLogOpts: () => McpLogSinkOptions | undefined;
  secretStore: McpSecretStore;
};

const DEFAULT_MAX_RETRIES = 3;

/**
 * Establish an MCP session for one server: refresh auth headers when needed, dispatch
 * over the resolved transport, ingest tools on success, and retry transient failures.
 * Throws the final error when retries are exhausted or the failure is not transient.
 */
export async function connectMcpClientTransport(
  name: string,
  client: McpClient,
  config: McpServerConfig | undefined,
  transport: McpServerConfig['transport'],
  hooks: ConnectMcpTransportHooks,
  onToolsListed: (tools: Awaited<ReturnType<McpClient['listTools']>>) => void,
): Promise<void> {
  const maxRetries = DEFAULT_MAX_RETRIES;
  let lastErr: unknown;

  for (let attempt = 0; attempt <= maxRetries; attempt++) {
    try {
      const needsKeychain = headersHaveKeychainSecretRef(config?.headers);
      if ((config?.headersHelper || needsKeychain) && (config?.transport === 'http' || config?.transport === 'sse')) {
        if (hooks.isHeadersHelperTrusted(name)) {
          client.setHeaders(await resolveMcpServerHeaders(name, config, undefined, {
            onDebug: (msg) => hooks.logMcpDebug(name, msg, hooks.mcpLogOpts()),
            onError: (err) => hooks.logMcpError(name, err, hooks.mcpLogOpts()),
          }, hooks.secretStore));
        } else {
          const what = config?.headersHelper ? 'config-supplied helper script' : 'OS-keychain secret references';
          const warning = `${config?.headersHelper ? 'headersHelper' : 'keychain secret refs'} not resolved: the project MCP server "${name}" must be approved before its ${what} can run (workspace-trust boundary)`;
          hooks.log(warning);
          hooks.recordConfigWarning(name, warning);
        }
      }
      if (transport === 'http' && config?.url) {
        await client.connectHTTP(config.url);
      } else if (transport === 'sse' && config?.url) {
        await client.connectSSE(config.url);
      } else if ((transport === 'ws' || transport === 'wss') && config?.url) {
        await client.connectWebSocket(config.url);
      } else {
        await client.connect();
      }

      const tools = await client.listTools();
      onToolsListed(tools);
      if (isRemoteMcpTransport(transport)) hooks.clearNeedsAuth(name);
      return;
    } catch (err) {
      lastErr = err;
      if (attempt < maxRetries && isTransientConnectError(err)) {
        const delay = 1000 * Math.pow(2, attempt);
        hooks.log(`transient connect error for ${name} (attempt ${attempt + 1}/${maxRetries + 1}): ${err instanceof Error ? err.message : err}, retrying in ${delay}ms`);
        await new Promise((r) => setTimeout(r, delay));
        continue;
      }
      if (isRemoteMcpTransport(transport) && isAuthRequiredError(err)) hooks.recordNeedsAuth(name);
      const finalErr = isHandshakeFailure(err) ? handshakeError(name, err) : err;
      hooks.logMcpError(name, finalErr, hooks.mcpLogOpts());
      throw finalErr;
    }
  }
  throw lastErr;
}