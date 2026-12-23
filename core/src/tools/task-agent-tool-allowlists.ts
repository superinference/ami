// Extracted from task.ts
import { ToolDefinition } from '../types';
import { isBuiltInAgent, BUBBLE_PERMISSION_MODE } from '../skills';
import type { AgentModeSpec } from './task-link-child-abort-to-parent';

/**
 * Universal baseline denylist applied to EVERY sub-agent regardless of its mode
 * or explicit tool allowlist (mirrors the reference's ALL_AGENT_DISALLOWED_TOOLS /
 * CUSTOM_AGENT_DISALLOWED_TOOLS — the one source-of-truth set unioned into every
 * agent's denylist):
 *  - plan_mode is interactive-only — its "exit" awaits a user approval that never
 *    comes in a sub-agent, and its state is module-global (would corrupt the
 *    parent's plan state).
 *  - workflow would let a sub-agent launch another workflow run recursively.
 *  - AskUserQuestion is interactive-only: a sub-agent has no user to answer it, so
 *    it would hang forever waiting for input that never arrives.
 *  - task_output / task_kill are lead-only coordination tools that read/terminate
 *    background tasks tracked in the PARENT's process manager — a sub-agent calling
 *    them would collect or kill the lead's tasks, not its own.
 * An explicit agent-def `tools` list (even `['*']`) cannot reintroduce these.
 */
export const ALL_AGENT_DISALLOWED_TOOLS = new Set([
  'plan_mode', 'workflow', 'AskUserQuestion', 'task_output', 'task_kill',
]);

/**
 * Extra tools DENIED to any NON-built-in (user/project/plugin) agent definition, on
 * top of the universal {@link ALL_AGENT_DISALLOWED_TOOLS} floor. Mirrors the reference's
 * `CUSTOM_AGENT_DISALLOWED_TOOLS`, which `filterToolsForAgent` subtracts whenever an
 * agent's `source !== 'built-in'` (i.e. a definition loaded from a possibly untrusted
 * cloned repo's `.ami/agents/` or `.claude/agents/`). Such a definition must not be
 * able to grant ITSELF a stricter class of powerful tools regardless of what its own
 * `tools` whitelist (even `['*']`) requests — in particular the nested-spawn `task`
 * tool, so an untrusted agent cannot fan out an unsupervised recursion of further
 * agents (the reference denies AgentTool to non-ant agents the same way). Built-in agents
 * are trusted and keep the full set; this floor is additive and cannot be overridden
 * by an agent-def allowlist. Applied via {@link applyCustomAgentDenylist}.
 */
export const CUSTOM_AGENT_DISALLOWED_TOOLS = new Set([
  ...ALL_AGENT_DISALLOWED_TOOLS,
  'task',
]);

/**
 * Subtract {@link CUSTOM_AGENT_DISALLOWED_TOOLS} from a resolved tool set when the
 * agent definition is NOT built-in (parity: the reference's source-trust tool gate). A
 * built-in agent is trusted and keeps its tools unchanged; a user/project/plugin
 * definition — which may originate from an untrusted repo — is floored so its own
 * `tools` whitelist cannot grant it a denied powerful tool. Returns the (possibly
 * narrowed) tool list; MCP tools are never in the denylist so they always survive.
 */
export function applyCustomAgentDenylist(
  tools: ToolDefinition[],
  agent: Pick<import('../skills').AgentDefinition, 'source'>,
): ToolDefinition[] {
  if (isBuiltInAgent(agent)) return tools;
  return tools.filter(t => !CUSTOM_AGENT_DISALLOWED_TOOLS.has(t.name));
}

/**
 * The sentinel permission-mode value a FORK child inherits (parity: the reference's
 * `FORK_AGENT.permissionMode = 'bubble'`, forkSubagent.ts:L67). `'bubble'` is NOT a
 * real engine permission mode — it means "do not pin a mode of my own; bubble every
 * permission decision up to the parent's live stance". A fork is an in-context clone,
 * so it must behave with EXACTLY the parent's permissions, not a fixed snapshot.
 */
export const FORK_BUBBLE_PERMISSION_MODE = BUBBLE_PERMISSION_MODE;

/**
 * Resolve the `'bubble'` fork-child sentinel to the parent's live permission mode.
 * Any other value (including undefined) passes through unchanged, so this is purely
 * additive: only an explicit `'bubble'` is rewritten. When the parent mode is not
 * threaded (bare/test contexts) `'bubble'` falls back to the interactive `'ask'`
 * baseline rather than an invalid mode. Applied BEFORE {@link PERMISSION_MODES}
 * validation so a caller/agent-def may legitimately pass `permission_mode: 'bubble'`.
 */
export function resolveBubblePermissionMode(
  mode: string | undefined,
  parentMode: string | undefined,
): string | undefined {
  if (mode === FORK_BUBBLE_PERMISSION_MODE) return parentMode ?? 'ask';
  return mode;
}

/**
 * Explicit allowlist (SOURCE OF TRUTH) of the tools an ASYNC / background
 * sub-agent (`run_in_background: true`) may use — mirrors the reference's
 * ASYNC_AGENT_ALLOWED_TOOLS (`constants/tools.ts`). A detached background agent
 * runs with no live parent turn to supervise it, so it is restricted to
 * self-contained read / search / edit / planning tools and must NOT get:
 *  - `task` (AgentTool) — a detached agent spawning more detached agents is an
 *    unsupervised recursion fan-out.
 *  - lead-only coordination (`task_output` / `task_kill`) — already in the
 *    universal floor, but listed as blocked here for the same reason: they read /
 *    terminate the PARENT's process-manager entries.
 *  - interactive/stateful tools (`plan_mode`, `AskUserQuestion`, `send_message`,
 *    `workflow`, cron/team/config/memory) that assume a live session or would
 *    mutate shared state from a background context.
 * Unlike mode/agent-def filtering this is an INTERSECTION applied last on the
 * background path: whatever the mode or agent `tools` list resolved to is further
 * narrowed to this set, so no allowlist (even `['*']`) can widen a background
 * agent beyond it. `file_write`/`notebook_edit` map to AMI's `file_edit`/
 * `notebook_edit`; `structured_output` is AMI's synthetic-output tool; the
 * AMI-native read tools `list_dir`/`search_symbols` are the direct analogs of the
 * allowed `grep`/`glob`/`file_read` read class, so they are included too.
 */
export const ASYNC_AGENT_ALLOWED_TOOLS = new Set([
  'file_read', 'grep', 'glob', 'list_dir', 'search_symbols',
  'web_search', 'web_fetch',
  'bash',
  'file_edit', 'notebook_edit',
  'task_tracker',
  'skill', 'tool_search',
  'structured_output',
  'enter_worktree', 'exit_worktree',
]);

/**
 * Positive allowlist for a `coordinator`-mode sub-agent — an orchestration-only
 * lead that may delegate and report but may NOT touch the filesystem or shell.
 * Mirrors the reference's `COORDINATOR_MODE_ALLOWED_TOOLS`
 * (`constants/tools.ts`: {AgentTool, TaskStop, SendMessage, SyntheticOutput}),
 * mapped to AMI's tool names:
 *  - `task`              ← AGENT_TOOL_NAME        (spawn/delegate to workers)
 *  - `send_message`      ← SEND_MESSAGE_TOOL_NAME (coordinate with teammates)
 *  - `structured_output` ← SYNTHETIC_OUTPUT_TOOL_NAME (produce the final result)
 * the reference's TaskStop / TaskOutput are deliberately NOT included: AMI's universal
 * floor ({@link ALL_AGENT_DISALLOWED_TOOLS}) makes `task_kill` / `task_output`
 * lead-only (a sub-agent calling them would terminate/collect the PARENT's tasks,
 * not its own), so they are never grantable to a spawned coordinator. The result
 * is a pure-delegation agent: it can orchestrate and emit output, nothing else.
 */
export const COORDINATOR_MODE_ALLOWED_TOOLS = new Set([
  'task', 'send_message', 'structured_output',
]);

/**
 * The read-only tool class an `explore`-mode sub-agent is restricted to — search,
 * read, web lookup, AND read-only shell (`bash`), no edit/orchestration (mirrors
 * the reference's read-only Explore agent tool bucket). Extracted to a named const
 * so {@link AGENT_MODES} can describe the explore pool as data and
 * {@link filterToolsForAgent} resolves it from the single source rather than an
 * inline literal.
 *
 * `bash` is included so an explorer can run the read-only shell operations the reference's
 * Explore agent keeps — `git status`/`git log`/`git diff`, `ls`, `cat`, `head`,
 * `tail`, `find`, `grep` (exploreAgent.ts:L47-48) — which the explore system prompt
 * already instructs it to use ("fall back to read-only `find`/`grep` via bash").
 * Without it that instruction was a dead-letter: the tool it named was stripped.
 * MUTATIONS stay impossible: {@link filterToolsForAgent} swaps the raw bash tool for
 * a {@link wrapExploreReadOnlyBash} variant that structurally refuses any command
 * that is not provably read-only.
 */
export const EXPLORE_READ_ONLY_TOOLS = new Set([
  'file_read', 'grep', 'glob', 'list_dir', 'search_symbols',
  'web_search', 'web_fetch', 'bash',
]);

/**
 * Discoverable SOURCE OF TRUTH for per-mode agent tool availability — the data
 * behind {@link filterToolsForAgent} / {@link filterToolsForAsyncAgent}. Mirrors
 * the reference's named per-context tool sets (`constants/tools.ts`:
 * EXPLORE/COORDINATOR/ASYNC_AGENT_ALLOWED_TOOLS) collected into one introspectable
 * map so "what can a <mode> agent use" has exactly one answer.
 *
 * Two rules hold across EVERY mode and are therefore NOT encoded per-entry:
 *  - MCP tools (`mcp__*`) are unconditionally available in every mode (parity:
 *    the reference's `mcp__` bypass, agentToolUtils.ts:L82-85) — see {@link isMcpTool}.
 *  - the universal {@link ALL_AGENT_DISALLOWED_TOOLS} floor is subtracted last by
 *    the caller, so no allowlist here can reintroduce a baseline-denied tool.
 */
export const AGENT_MODES: Record<'explore' | 'general' | 'coordinator' | 'async', AgentModeSpec> = {
  explore: { allow: EXPLORE_READ_ONLY_TOOLS, depthGated: false, stripsPlanMode: false },
  general: { allow: undefined, depthGated: true, stripsPlanMode: true },
  coordinator: { allow: COORDINATOR_MODE_ALLOWED_TOOLS, depthGated: true, stripsPlanMode: false },
  async: { allow: ASYNC_AGENT_ALLOWED_TOOLS, depthGated: false, stripsPlanMode: false },
};

/**
 * Internal worker-coordination tools filtered OUT of the worker-capability
 * affordance shown to a coordinator (mirrors the reference's `INTERNAL_WORKER_TOOLS`
 * in `coordinator/coordinatorMode.ts`). These are plumbing the workers use to talk
 * to the team / emit their final result — not capabilities the coordinator should
 * reason about when deciding WHAT concrete work a worker can do. Removing them from
 * the advertised set keeps the affordance focused on actionable read/edit/shell/
 * search tools.
 */
export const INTERNAL_WORKER_TOOLS = new Set([
  'team_create', 'team_delete', 'send_message', 'structured_output',
]);

/**
 * Team-essential coordination tools that a named teammate must ALWAYS retain so it
 * stays reachable and can coordinate — even when its agent definition narrows the
 * toolset with an explicit `tools` allowlist (mirrors the reference's
 * inProcessRunner force-union of SEND_MESSAGE + TEAM_CREATE/DELETE +
 * TASK_CREATE/GET/LIST/UPDATE onto a restricted agent's declared allowlist,
 * inProcessRunner.ts:L979-995). Without this a lead could spawn a teammate scoped
 * to e.g. `['file_read']` that can never answer a shutdown request, send a result,
 * or update the shared task list — stranding it from the team. AMI's analogs:
 * `send_message` (talk to teammates), `task_list` + `task_tracker` (the shared
 * task system). The lead-only `task_output`/`task_kill` are deliberately NOT here
 * (they are in {@link ALL_AGENT_DISALLOWED_TOOLS} — a teammate calling them would
 * read/terminate the PARENT's tasks).
 */
export const TEAMMATE_ESSENTIAL_TOOLS = new Set([
  'send_message', 'task_list', 'task_tracker',
]);

/**
 * The shared team board: a team member is told it exists and how to load it, and its notes carry the member as author.
 * The tools are defined outside core, so a team member takes them from the calling engine's own tools.
 */
export const TEAM_BOARD_TOOL_NAMES = new Set([
  'team_board_write', 'team_board_read', 'team_board_grep', 'team_board_unfold', 'team_board_retire',
]);

/** Add the calling engine's board tools that a team member does not have yet (none when the caller has no board). */
export function ensureTeamBoardTools(
  tools: ToolDefinition[],
  callerTools: readonly ToolDefinition[],
): ToolDefinition[] {
  const present = new Set(tools.map(t => t.name));
  const additions = callerTools.filter(t => TEAM_BOARD_TOOL_NAMES.has(t.name) && !present.has(t.name));
  return additions.length > 0 ? [...tools, ...additions] : tools;
}

/**
 * Union the {@link TEAMMATE_ESSENTIAL_TOOLS} into an already-resolved tool set,
 * pulling the concrete tool definitions from `allTools`. Only tools that (a) exist
 * in the registry, (b) are not already present, and (c) are not baseline-denied
 * ({@link ALL_AGENT_DISALLOWED_TOOLS}) are added, so the floor can never
 * reintroduce a denied tool. Returns the original array unchanged when there is
 * nothing to add (stable identity for the common no-op case). Applied only to a
 * NAMED teammate spawned into an active team whose agent def declared an explicit
 * `tools` allowlist — an unrestricted teammate already has these.
 */
export function ensureTeammateCoordinationTools(
  tools: ToolDefinition[],
  allTools: ToolDefinition[],
): ToolDefinition[] {
  const present = new Set(tools.map(t => t.name));
  const additions = allTools.filter(
    t => TEAMMATE_ESSENTIAL_TOOLS.has(t.name)
      && !present.has(t.name)
      && !ALL_AGENT_DISALLOWED_TOOLS.has(t.name),
  );
  return additions.length > 0 ? [...tools, ...additions] : tools;
}

/**
 * Agent-coordination + scheduling tools RESERVED for an in-process teammate (a
 * NAMED sub-agent spawned into a team) — never granted to a plain general/agent-def
 * sub-agent, including an untrusted one. Mirrors the reference's
 * `IN_PROCESS_TEAMMATE_ALLOWED_TOOLS` (`constants/tools.ts`: TaskCreate/Get/List/
 * Update, SendMessage, and the AGENT_TRIGGERS-gated cron tools), which the reference
 * injects selectively via an `isInProcessTeammate()` check instead of handing them
 * to every async agent. AMI registers these in the one default registry, so without
 * this gate a solo `mode:"general"` delegation (or any custom agent def) silently
 * inherited the shared team task list ({@link TEAMMATE_ESSENTIAL_TOOLS}), teammate
 * messaging, team create/delete, and the whole scheduler — capabilities that only
 * make sense for a teammate coordinating inside a live team. The `coordinator` mode
 * keeps `send_message` through its own positive allowlist
 * ({@link COORDINATOR_MODE_ALLOWED_TOOLS}); a `fork` keeps the parent's exact
 * cache-identical pool — so {@link filterTeammateOnlyTools} is applied only to the
 * other spawn paths (see the task tool's execute).
 */
export const IN_PROCESS_TEAMMATE_ONLY_TOOLS = new Set([
  'send_message', 'task_list', 'task_tracker',
  'team_create', 'team_delete',
  'cron_create', 'cron_delete', 'cron_list', 'cron_get', 'cron_run',
  'schedule_wakeup',
]);

/**
 * Strip the {@link IN_PROCESS_TEAMMATE_ONLY_TOOLS} from a resolved sub-agent tool
 * set unless the spawn is an in-process teammate (named + joining a team). A no-op
 * — returning the original array identity — for a teammate so the common path keeps
 * its coordination tools untouched. Exported for testing.
 */
export function filterTeammateOnlyTools(
  tools: ToolDefinition[],
  isInProcessTeammate: boolean,
): ToolDefinition[] {
  if (isInProcessTeammate) return tools;
  return tools.filter(t => !IN_PROCESS_TEAMMATE_ONLY_TOOLS.has(t.name));
}

/**
 * Build the runtime worker-capability affordance injected into a `coordinator`-mode
 * sub-agent's context (mirrors the reference's `getCoordinatorUserContext`). A
 * coordinator cannot touch the filesystem/shell itself — it only delegates — so it
 * must know EXACTLY which tools its spawned workers have and which MCP servers they
 * can reach, or it will mis-delegate (e.g. ask a worker to do something no worker
 * tool supports). The worker tool list is the async-agent source-of-truth set
 * ({@link ASYNC_AGENT_ALLOWED_TOOLS}) minus the internal coordination plumbing
 * ({@link INTERNAL_WORKER_TOOLS}), sorted deterministically so the block is stable
 * across spawns (cache-friendly). Connected MCP servers are appended by name when
 * present. The NAMED agent types the coordinator may delegate to (via each worker's
 * `subagent_type`) are appended too when known — mirroring the reference's practice of
 * injecting the available config surface (MCP servers + plugin/agent catalog) into an
 * agent's runtime context so it can delegate to the specialist it actually has rather
 * than guessing. Without this a coordinator (whose own prompt is the lean subagent
 * prompt, which does NOT enumerate the agent catalog) cannot see which specialized
 * worker types exist and falls back to generic `mode:"general"` delegation.
 */
export function buildCoordinatorWorkerContext(
  mcpServerNames: string[] = [],
  agentTypeNames: string[] = [],
): string {
  const workerTools = [...ASYNC_AGENT_ALLOWED_TOOLS]
    .filter(name => !INTERNAL_WORKER_TOOLS.has(name))
    .sort()
    .join(', ');
  let content = `Workers you spawn with the task tool have access to these tools: ${workerTools}.`;
  if (mcpServerNames.length > 0) {
    content += `\n\nWorkers also have access to MCP tools from these connected MCP servers: ${mcpServerNames.join(', ')}.`;
  }
  if (agentTypeNames.length > 0) {
    content += `\n\nYou can delegate to these specialized named agent types by setting a worker's subagent_type: ${agentTypeNames.join(', ')}.`;
  }
  return content;
}
