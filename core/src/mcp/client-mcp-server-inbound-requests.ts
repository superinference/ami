// Extracted from client.ts
import type { McpElicitationRequest, McpElicitationResult, McpSamplingRequest, McpSamplingResult } from './client-mcp-elicitation-request';
import type { JsonRpcNotification } from './client-validate-mcp-notification-params';

export interface McpInboundRequestHost {
  onElicitation?: (request: McpElicitationRequest) => Promise<McpElicitationResult>;
  onSampling?: (request: McpSamplingRequest, signal?: AbortSignal) => Promise<McpSamplingResult>;
  registerInboundAbort(id: number | string, controller: AbortController): void;
  deleteInboundAbort(id: number | string): void;
  respondToServerRequest(
    id: number,
    payload: { result: unknown } | { error: { code: number; message: string } },
  ): void;
}

export async function handleMcpServerElicitation(
  host: McpInboundRequestHost,
  notification: JsonRpcNotification & { id?: number },
): Promise<void> {
  const raw = (notification.params ?? {}) as Partial<McpElicitationRequest>;
  const id = notification.id;
  let controller: AbortController | undefined;
  if (id !== undefined && id !== null) {
    controller = new AbortController();
    host.registerInboundAbort(id, controller);
  }
  const request: McpElicitationRequest = {
    message: typeof raw.message === 'string' ? raw.message : '',
    requestedSchema:
      raw.requestedSchema && typeof raw.requestedSchema === 'object'
        ? (raw.requestedSchema as Record<string, unknown>)
        : {},
    signal: controller?.signal,
    ...(raw.mode === 'url' ? { mode: 'url' as const } : {}),
    ...(typeof raw.url === 'string' ? { url: raw.url } : {}),
    ...(typeof raw.actionLabel === 'string' ? { actionLabel: raw.actionLabel } : {}),
    ...(raw.showCancel === true ? { showCancel: true } : {}),
    ...(raw.completed === true ? { completed: true } : {}),
  };
  let result: McpElicitationResult;
  let serverCancelled = false;
  if (host.onElicitation) {
    try {
      const abortPromise = controller
        ? new Promise<McpElicitationResult>((resolve) => {
            controller!.signal.addEventListener('abort', () => { serverCancelled = true; resolve({ action: 'cancel' }); }, { once: true });
          })
        : undefined;
      result = abortPromise
        ? await Promise.race([host.onElicitation(request), abortPromise])
        : await host.onElicitation(request);
    } catch {
      result = { action: 'cancel' };
    }
  } else {
    result = { action: 'decline' };
  }
  if (id !== undefined && id !== null) {
    host.deleteInboundAbort(id);
    if (!serverCancelled) host.respondToServerRequest(id, { result });
  }
}

export async function handleMcpServerSampling(
  host: McpInboundRequestHost,
  notification: JsonRpcNotification & { id?: number },
): Promise<void> {
  const id = notification.id;
  if (id === undefined || id === null) return;
  if (!host.onSampling) {
    host.respondToServerRequest(id, { error: { code: -32601, message: 'sampling not supported by this client' } });
    return;
  }
  const controller = new AbortController();
  host.registerInboundAbort(id, controller);
  let serverCancelled = false;
  const params = (notification.params ?? {}) as unknown as McpSamplingRequest;
  try {
    const samplingPromise = host.onSampling(params, controller.signal);
    samplingPromise.catch(() => {});
    const abortPromise = new Promise<never>((_, reject) => {
      controller.signal.addEventListener('abort', () => {
        serverCancelled = true;
        reject(new Error('sampling request cancelled by server'));
      }, { once: true });
    });
    const result = await Promise.race([samplingPromise, abortPromise]);
    if (!serverCancelled) host.respondToServerRequest(id, { result });
  } catch (err) {
    if (!serverCancelled) {
      host.respondToServerRequest(id, {
        error: { code: -32603, message: err instanceof Error ? err.message : 'sampling failed' },
      });
    }
  } finally {
    host.deleteInboundAbort(id);
  }
}