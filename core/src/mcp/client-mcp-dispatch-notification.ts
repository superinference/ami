// Extracted from client.ts
import type { McpElicitationRequest, McpElicitationResult, McpLogMessage, McpSamplingRequest, McpSamplingResult } from './client-mcp-elicitation-request';
import type { JsonRpcNotification, McpSelectionChangedParams } from './client-validate-mcp-notification-params';
import { normalizeIdeAtMention, normalizeIdeSelection, validateMcpNotificationParams } from './client-validate-mcp-notification-params';
import { handleMcpServerElicitation, handleMcpServerSampling, type McpInboundRequestHost } from './client-mcp-server-inbound-requests';

export interface McpNotificationDispatchHost extends McpInboundRequestHost {
  emit(event: string, ...args: unknown[]): boolean;
  getRoots(): Array<{ uri: string; name?: string }>;
  invalidateToolsList(): void;
  invalidateResourcesList(): void;
  invalidatePromptsList(): void;
  getProgressCallback(token: string): ((progress: { percent?: number; message?: string }) => void) | undefined;
  abortInboundRequest(requestId: number | string): void;
  onElicitation?: (request: McpElicitationRequest) => Promise<McpElicitationResult>;
  onSampling?: (request: McpSamplingRequest, signal?: AbortSignal) => Promise<McpSamplingResult>;
}

export function dispatchMcpServerNotification(
  host: McpNotificationDispatchHost,
  notification: JsonRpcNotification,
): void {
  const id = (notification as JsonRpcNotification & { id?: number }).id;

  const paramsCheck = validateMcpNotificationParams(notification.method, notification.params);
  if (!paramsCheck.ok) {
    host.emit('notification-error', notification.method, new Error(paramsCheck.error));
    return;
  }

  if (notification.method === 'elicitation/create' || notification.method === 'notifications/elicitation') {
    void handleMcpServerElicitation(host, notification as JsonRpcNotification & { id?: number });
  }

  if (notification.method === 'sampling/createMessage') {
    void handleMcpServerSampling(host, notification as JsonRpcNotification & { id?: number });
  }

  if (notification.method === 'notifications/cancelled') {
    const params = notification.params as { requestId?: number | string } | undefined;
    if (params?.requestId !== undefined) {
      host.abortInboundRequest(params.requestId);
    }
  }

  if (notification.method === 'ping' && id !== undefined) {
    host.respondToServerRequest(id, { result: {} });
  }

  if (notification.method === 'roots/list' && id !== undefined) {
    host.respondToServerRequest(id, { result: { roots: host.getRoots() } });
  }

  if (notification.method === 'notifications/tools/list_changed') {
    host.invalidateToolsList();
    host.emit('tools-changed');
  }

  if (notification.method === 'notifications/resources/list_changed') {
    host.invalidateResourcesList();
    host.emit('resources-changed');
  }

  if (notification.method === 'notifications/resources/updated') {
    const params = notification.params as { uri?: string } | undefined;
    if (params?.uri) host.emit('resource-updated', params.uri);
  }

  if (notification.method === 'notifications/prompts/list_changed') {
    host.invalidatePromptsList();
    host.emit('prompts-changed');
  }

  if (notification.method === 'notifications/elicitation/complete') {
    const params = notification.params as { elicitationId?: string } | undefined;
    if (params?.elicitationId) host.emit('elicitation-complete', params.elicitationId);
  }

  if (notification.method === 'notifications/message') {
    const params = notification.params as Partial<McpLogMessage> | undefined;
    if (params) {
      host.emit('log', { level: params.level ?? 'info', logger: params.logger, data: params.data } as McpLogMessage);
    }
  }

  if (notification.method === 'notifications/progress') {
    const params = notification.params as { progressToken?: string; progress?: number; total?: number; message?: string } | undefined;
    if (params?.progressToken) {
      const cb = host.getProgressCallback(String(params.progressToken));
      if (cb) {
        const percent = params.progress != null && params.total
          ? Math.round((params.progress / params.total) * 100)
          : undefined;
        cb({ percent, message: params.message });
      }
    }
  }

  if (notification.method === 'selection_changed') {
    const sel = normalizeIdeSelection(notification.params as unknown as McpSelectionChangedParams);
    if (sel) host.emit('ide-selection', sel);
  }

  if (notification.method === 'at_mentioned') {
    host.emit(
      'ide-at-mentioned',
      normalizeIdeAtMention(notification.params as unknown as { filePath: string; lineStart?: number; lineEnd?: number }),
    );
  }

  host.emit('notification', notification.method, notification.params);
}