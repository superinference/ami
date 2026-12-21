import type { TaskStatus } from './process-manager-build-completion-summary';
import { parseWorkflowProgress } from './workflow-progress';

/** One background workflow run as the TUI shows it: a named group of agents with a phase and a count. */
export interface WorkflowRunView {
  /** The run's task id. */
  id: string;
  /** The workflow's own name ("audit"), without the "Workflow: " framing. */
  name: string;
  status: TaskStatus;
  /** The phase the run is in, once it has declared one. */
  phase?: string;
  /** Agents the run has finished. */
  done: number;
  /** Agents the run has started so far. */
  total: number;
  startTime: number;
  endTime?: number;
  tokenCount?: number;
}

/** The fields of a process-manager entry a run view reads. */
export interface WorkflowRunSource {
  taskId: string;
  description?: string;
  command?: string;
  status: TaskStatus;
  progressSummary?: string;
  startTime: number;
  endTime?: number;
  tokenCount?: number;
}

/** "Workflow: audit" or "[workflow] audit" down to "audit". */
export function workflowRunName(source: Pick<WorkflowRunSource, 'description' | 'command'>): string {
  const raw = source.description || source.command || '';
  return raw.replace(/^\[workflow\]\s*/i, '').replace(/^Workflow:\s*/i, '').trim() || 'workflow';
}

export function toWorkflowRunView(source: WorkflowRunSource): WorkflowRunView {
  const progress = parseWorkflowProgress(source.progressSummary);
  return {
    id: source.taskId,
    name: workflowRunName(source),
    status: source.status,
    ...(progress?.phase ? { phase: progress.phase } : {}),
    done: progress?.done ?? 0,
    total: progress?.total ?? 0,
    startTime: source.startTime,
    ...(source.endTime !== undefined ? { endTime: source.endTime } : {}),
    ...(source.tokenCount !== undefined ? { tokenCount: source.tokenCount } : {}),
  };
}
