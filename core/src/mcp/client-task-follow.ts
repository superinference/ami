/**
 * client-task-follow.ts — follow an MCP task-augmented `tools/call` to completion.
 *
 * The MCP "tasks" utility lets a server answer a request with a task handle
 * (`{ task: { taskId, status, pollInterval?, ttl?, statusMessage? } }`) instead of
 * the result. The client then polls `tasks/get` until the task reaches a terminal
 * status, fetches the payload with `tasks/result`, and may send `tasks/cancel`.
 * {@link followMcpTask} implements that loop over an injected request function so
 * {@link McpClient.callTool} returns the final tool result exactly as if the server
 * had answered inline.
 */

/** Task status values defined by the MCP tasks utility. */
export const MCP_TASK_STATUS = ['working', 'input_required', 'completed', 'failed', 'cancelled'] as const;
export type McpTaskStatus = typeof MCP_TASK_STATUS[number];

export interface McpTaskInfo {
  taskId: string;
  status: McpTaskStatus;
  statusMessage?: string;
  pollInterval?: number;
  ttl?: number | null;
}

const STATUSES: ReadonlySet<string> = new Set(MCP_TASK_STATUS);

/** Poll interval used when the server gives none (ms). */
export const DEFAULT_MCP_TASK_POLL_MS = 1000;
/** Bounds on a server-provided poll interval so a bad value cannot spin or stall. */
export const MIN_MCP_TASK_POLL_MS = 10;
export const MAX_MCP_TASK_POLL_MS = 30_000;

function asTaskInfo(value: unknown): McpTaskInfo | undefined {
  if (!value || typeof value !== 'object') return undefined;
  const t = value as Record<string, unknown>;
  if (typeof t.taskId !== 'string' || t.taskId.length === 0) return undefined;
  if (typeof t.status !== 'string' || !STATUSES.has(t.status)) return undefined;
  return t as unknown as McpTaskInfo;
}

/**
 * The task handle in a `tools/call` response, or `undefined` for an ordinary
 * result. A response that carries `content` is an inline result even if it also
 * has a `task` field.
 */
export function extractCreatedTask(result: unknown): McpTaskInfo | undefined {
  if (!result || typeof result !== 'object') return undefined;
  const r = result as Record<string, unknown>;
  if (Array.isArray(r.content)) return undefined;
  return asTaskInfo(r.task);
}

function clampPoll(ms: number | undefined): number {
  if (typeof ms !== 'number' || !Number.isFinite(ms)) return DEFAULT_MCP_TASK_POLL_MS;
  return Math.min(MAX_MCP_TASK_POLL_MS, Math.max(MIN_MCP_TASK_POLL_MS, ms));
}

function abortableSleep(ms: number, signal?: AbortSignal): Promise<void> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(new Error('MCP tool call aborted')); return; }
    const onAbort = () => { clearTimeout(timer); reject(new Error('MCP tool call aborted')); };
    const timer = setTimeout(() => { signal?.removeEventListener('abort', onAbort); resolve(); }, ms);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}

export interface FollowMcpTaskDeps {
  request: (method: string, params: Record<string, unknown>, signal?: AbortSignal) => Promise<unknown>;
  signal?: AbortSignal;
  /** Called with each status the client observes (initial handle included). */
  onStatus?: (task: McpTaskInfo) => void;
  /** Injectable clock for tests. */
  now?: () => number;
}

/**
 * Poll `task` until it is terminal, then return the `tasks/result` payload.
 * A `failed`/`cancelled` task, an expired ttl, or the abort signal ends the call
 * with an error; on abort or expiry the client sends `tasks/cancel` (best effort).
 */
export async function followMcpTask(initial: McpTaskInfo, deps: FollowMcpTaskDeps): Promise<unknown> {
  const { request, signal, onStatus } = deps;
  const now = deps.now ?? Date.now;
  const started = now();
  const taskId = initial.taskId;
  const ttl = typeof initial.ttl === 'number' && initial.ttl > 0 ? initial.ttl : undefined;
  const cancel = async () => {
    try { await request('tasks/cancel', { taskId }); } catch { /* best effort */ }
  };
  let task = initial;
  onStatus?.(task);
  try {
    while (task.status === 'working') {
      if (ttl !== undefined && now() - started > ttl) {
        await cancel();
        throw new Error(`MCP task ${taskId} exceeded its ttl of ${ttl}ms`);
      }
      await abortableSleep(clampPoll(task.pollInterval), signal);
      const next = asTaskInfo(await request('tasks/get', { taskId }, signal));
      if (!next) throw new Error(`MCP task ${taskId}: malformed tasks/get response`);
      task = { ...next, pollInterval: next.pollInterval ?? task.pollInterval };
      onStatus?.(task);
    }
  } catch (err) {
    if (signal?.aborted) await cancel();
    throw err;
  }
  if (task.status === 'failed' || task.status === 'cancelled') {
    const detail = task.statusMessage ? `: ${task.statusMessage}` : '';
    throw new Error(`MCP task ${taskId} ${task.status}${detail}`);
  }
  // completed or input_required: tasks/result returns the payload (for
  // input_required it blocks while the server drives its elicitation requests).
  try {
    return await request('tasks/result', { taskId }, signal);
  } catch (err) {
    if (signal?.aborted) await cancel();
    throw err;
  }
}
