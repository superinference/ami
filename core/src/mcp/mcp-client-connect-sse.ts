// Extracted from client.ts
import { AMI_CLIENT_INFO } from '../version';
import { MCP_PROTOCOL_VERSION, getMcpUserAgent } from './client-mcp-elicitation-request';
import { McpSessionExpiredError } from './client-validate-mcp-notification-params';
import type { McpClientState, McpTerminalError } from './client-validate-mcp-notification-params';
import { isMcpSessionExpiredBody } from './client-mcp-terminal-error';

export interface McpConnectSseHost {
  getState(): McpClientState;
  setState(state: McpClientState): void;
  getConnectTimeout(): number;
  getRequestTimeout(): number;
  getHeaders(): Record<string, string>;
  buildClientCapabilities(): Record<string, unknown>;
  classifyError(err: Error): McpTerminalError;
  emit(event: string, ...args: unknown[]): boolean;
  onInitializeSuccess(result: {
    serverInfo?: { name: string; version: string };
    capabilities?: Record<string, unknown>;
    protocolVersion?: string;
    instructions?: string;
  }): void;
}

/** Legacy SSE transport: POST initialize and parse a single JSON response body. */
export function connectMcpViaSse(url: string, host: McpConnectSseHost): Promise<void> {
  if (host.getState() === 'ready') return Promise.resolve();
  host.setState('connecting');

  const http = url.startsWith('https') ? require('https') : require('http');
  const urlObj = new URL(url);

  const initBody = JSON.stringify({
    jsonrpc: '2.0',
    id: 1,
    method: 'initialize',
    params: {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: host.buildClientCapabilities(),
      clientInfo: AMI_CLIENT_INFO,
    },
  });

  const connectTimeout = host.getConnectTimeout();

  return new Promise((resolve, reject) => {
    const timer = setTimeout(() => {
      req.destroy();
      host.setState('error');
      reject(new Error(`MCP SSE connection timed out after ${connectTimeout}ms`));
    }, connectTimeout);
    timer.unref?.();

    const req = http.request(urlObj, {
      method: 'POST',
      headers: {
        'Content-Type': 'application/json',
        'Accept': 'application/json, text/event-stream',
        'User-Agent': getMcpUserAgent(),
        ...host.getHeaders(),
      },
      timeout: host.getRequestTimeout(),
    }, (res: { statusCode?: number; on: (ev: string, fn: (...a: unknown[]) => void) => void }) => {
      const statusCode = res.statusCode;
      let body = '';
      res.on('data', (d: unknown) => { body += String(d); });
      res.on('end', () => {
        clearTimeout(timer);
        if (statusCode === 404 && isMcpSessionExpiredBody(body)) {
          host.setState('error');
          reject(new McpSessionExpiredError());
          return;
        }
        try {
          const result = JSON.parse(body);
          if (result.error) {
            if (result.error.code === -32001) {
              host.setState('error');
              reject(new McpSessionExpiredError());
              return;
            }
            host.setState('error');
            reject(new Error(`MCP SSE init error ${result.error.code}: ${result.error.message}`));
            return;
          }
          host.onInitializeSuccess(result.result ?? {});
          host.setState('ready');
          host.emit('ready');
          resolve();
        } catch {
          host.setState('error');
          reject(new Error('Invalid SSE init response'));
        }
      });
    });
    req.on('error', (err: Error) => {
      clearTimeout(timer);
      const classified = host.classifyError(err);
      host.setState('error');
      host.emit('terminal-error', classified);
      reject(err);
    });
    req.write(initBody);
    req.end();
  });
}