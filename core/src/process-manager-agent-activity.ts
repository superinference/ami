import type { AgentView } from './process-manager';
import type { WorkflowRunView } from './process-manager-workflow-runs';

/** What is going on across every agent and workflow run: the numbers behind the live line and `/agents`. */
export interface AgentActivity {
  /** Agents that are working, oldest first. */
  running: AgentView[];
  /** Agents that finished well, and agents that failed or were stopped. */
  completed: number;
  failed: number;
  /** Teams with a running agent, in the order they started. */
  teams: string[];
  /** Workflow runs that are going, oldest first: a run is a group of agents like a team. */
  workflows: WorkflowRunView[];
  /** Workflow runs that ended well, and ones that failed or were stopped. */
  workflowsDone: number;
  workflowsFailed: number;
}

const isFailure = (status: string): boolean => status === 'failed' || status === 'killed';

/** The activity of the given agents and workflow runs. */
export function summarizeAgentActivity(agents: readonly AgentView[], runs: readonly WorkflowRunView[]): AgentActivity {
  const running = agents.filter((a) => a.status === 'running');
  const teams: string[] = [];
  for (const a of running) if (a.team && !teams.includes(a.team)) teams.push(a.team);
  return {
    running,
    completed: agents.filter((a) => a.status === 'completed').length,
    failed: agents.filter((a) => isFailure(a.status)).length,
    teams,
    workflows: runs.filter((r) => r.status === 'running'),
    workflowsDone: runs.filter((r) => r.status === 'completed').length,
    workflowsFailed: runs.filter((r) => isFailure(r.status)).length,
  };
}
