/**
 * The one place the live progress of a background workflow run is written and read. The run records
 * "<phase> · <done>/<started> agents" on its process-manager entry; the Tab menu, the live line, the overlay and
 * `/agents workflows` all read it back through {@link parseWorkflowProgress}, so none of them re-derives the format.
 */

export interface WorkflowProgress {
  /** The phase the run is in, when it declared one. */
  phase?: string;
  /** Agents the run has finished. */
  done: number;
  /** Agents the run has started so far. */
  total: number;
}

/** Longest summary kept on the entry. */
const MAX_SUMMARY = 80;

/** "Analyze · 1/4 agents", or "1/4 agents" before the first phase. */
export function formatWorkflowProgress(progress: WorkflowProgress): string {
  const phase = progress.phase ? `${progress.phase} · ` : '';
  return `${phase}${progress.done}/${progress.total} agents`.slice(0, MAX_SUMMARY);
}

/** The counts and phase out of a summary written by {@link formatWorkflowProgress}; null for anything else. */
export function parseWorkflowProgress(summary: string | undefined): WorkflowProgress | null {
  if (!summary) return null;
  const counts = /(\d+)\s*\/\s*(\d+)\s+agents/.exec(summary);
  if (!counts) return null;
  let head = summary.slice(0, counts.index).trimEnd();
  if (head.endsWith('·')) head = head.slice(0, -1);
  const phase = head.trim();
  return { ...(phase ? { phase } : {}), done: Number(counts[1]), total: Number(counts[2]) };
}
