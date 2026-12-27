// Extracted from task.ts
import * as child_process from 'child_process';
import { promisify } from 'util';
import { ToolDefinition, ToolContext } from '../types';
import { isMcpTool } from './tool-categories';
import { isReadOnlyBashCommand } from './bash-cache';
import { getCurrentTeam, setTeamMemberActive } from './team';
import {
  DEFAULT_MAX_AGENT_DEPTH,
  DEFAULT_MAX_AGENTS_PER_SESSION,
  DEFAULT_MAX_CONCURRENT_AGENTS,
  GIT_HARDENING_ARGS,
} from './task-link-child-abort-to-parent';
import { incrementSpawnCount, shouldAllowNestedTask, shouldRemoveWorktree } from './task-select-exact-fork-tool-pool';
import type { AgentCapContext } from './task-select-exact-fork-tool-pool';
import { AGENT_MODES } from './task-agent-tool-allowlists';

const execFileAsyncTask = promisify(child_process.execFile);

/**
 * Create an isolated git worktree for a sub-agent and prime it: a fresh worktree
 * session off `baseCwd`, large dirs (node_modules) symlinked in, and the
 * configured include-globs copied over. Returns the worktree path the child
 * should run in. Throws on failure (non-git cwd, worktree limit reached, …) so
 * the caller can convert it into its own clean error. Shared single-source setup
 * for both the task tool and the workflow tool's per-agent isolation knob — no
 * second parallel worktree-creation path.
 */
export function setupIsolatedWorktree(baseCwd: string, name: string): string {
  const { createWorktreeSession, symlinkLargeDirectories, copyWorktreeIncludes } = require('../worktree-manager');
  const session = createWorktreeSession(baseCwd, name);
  symlinkLargeDirectories(baseCwd, session.worktreePath);
  copyWorktreeIncludes(baseCwd, session.worktreePath);
  return session.worktreePath;
}

/**
 * Tear down an isolated worktree iff it is change-free (no dirty status, no
 * unpushed commits) and no other agent is still running in it
 * ({@link shouldRemoveWorktree}). Returns true when the worktree was removed.
 * Shell-free (argv-only) and hardened with {@link GIT_HARDENING_ARGS} — the
 * worktree's `.git/config` is untrusted. Best-effort: any git failure is
 * swallowed and reported as "not removed". Shared by the task tool and the
 * workflow tool so the cleanup policy lives in exactly one place.
 */
export async function removeWorktreeIfClean(baseCwd: string, worktreePath: string, runningAgentCount: number): Promise<boolean> {
  try {
    // `--no-optional-locks`: a read-only status/rev-list must not take git's
    // optional index lock, so this background cleanliness check can never contend
    // with a concurrent git operation the user is running in the worktree (parity:
    // the reference prefixes all read-only status reads with --no-optional-locks,
    // utils/git.ts getIsClean/getChangedFiles).
    const status = (await execFileAsyncTask('git', [...GIT_HARDENING_ARGS, '--no-optional-locks', 'status', '--porcelain'], { cwd: worktreePath, encoding: 'utf-8', timeout: 5000 })).stdout.trim();
    // Only commits the agent made count: exclude everything reachable from the
    // base checkout's HEAD as well as the remotes. Without the base exclusion a
    // repository with no remote (or a base branch with local-only commits) reads
    // every pre-existing commit as "unpushed" and a change-free worktree leaks.
    // An unreadable base HEAD throws, so the worktree is kept (fail closed).
    const baseHead = (await execFileAsyncTask('git', [...GIT_HARDENING_ARGS, '--no-optional-locks', 'rev-parse', '--verify', 'HEAD'], { cwd: baseCwd, encoding: 'utf-8', timeout: 5000 })).stdout.trim();
    const unpushed = (await execFileAsyncTask('git', [...GIT_HARDENING_ARGS, '--no-optional-locks', 'rev-list', 'HEAD', '--not', baseHead, '--remotes'], { cwd: worktreePath, encoding: 'utf-8', timeout: 5000 })).stdout.trim();
    if (shouldRemoveWorktree(status, unpushed, runningAgentCount)) {
      await execFileAsyncTask('git', [...GIT_HARDENING_ARGS, 'worktree', 'remove', '--force', worktreePath], { cwd: baseCwd, timeout: 10000 });
      return true;
    }
  } catch { /* best-effort cleanup */ }
  return false;
}

/**
 * Read the git branch currently checked out in an isolated subagent worktree.
 * Shell-free (argv-only) and hardened with {@link GIT_HARDENING_ARGS} — the
 * worktree's `.git/config` is untrusted. Returns the branch name, or `undefined`
 * on any failure OR a detached HEAD (`rev-parse --abbrev-ref` prints the literal
 * "HEAD" when detached, which is not a branch to report). Used to surface the
 * agent's worktree branch to the model on completion.
 */
export async function readWorktreeBranch(worktreePath: string): Promise<string | undefined> {
  try {
    const branch = (await execFileAsyncTask(
      'git', [...GIT_HARDENING_ARGS, 'rev-parse', '--abbrev-ref', 'HEAD'],
      { cwd: worktreePath, encoding: 'utf-8', timeout: 5000 },
    )).stdout.trim();
    return branch && branch !== 'HEAD' ? branch : undefined;
  } catch {
    return undefined;
  }
}

/**
 * Check whether spawning a new agent is allowed under session and concurrency caps.
 * Returns null if allowed, or an error string if blocked.
 */
export function checkAgentCaps(context: {
  _agentSpawnCount?: { value: number };
  _maxAgentsPerSession?: number;
  _maxConcurrentAgents?: number;
  processManager?: import('../process-manager').ProcessManager;
}): string | null {
  const sessionCap = context._maxAgentsPerSession ?? DEFAULT_MAX_AGENTS_PER_SESSION;
  const spawnCount = context._agentSpawnCount?.value ?? 0;
  if (spawnCount >= sessionCap) {
    return `Agent session cap reached (${sessionCap}). ${spawnCount} agents already spawned this session. Increase _maxAgentsPerSession to raise the limit.`;
  }

  const concurrentCap = context._maxConcurrentAgents ?? DEFAULT_MAX_CONCURRENT_AGENTS;
  if (context.processManager) {
    const running = context.processManager.runningAgentCount();
    if (running >= concurrentCap) {
      return `Concurrent agent cap reached (${concurrentCap}). ${running} agents currently running. Wait for agents to complete or increase _maxConcurrentAgents.`;
    }
  }

  return null;
}

/**
 * ATOMICALLY reserve one agent-spawn slot: re-check the session/concurrency caps
 * ({@link checkAgentCaps}) and, only if they pass, consume the slot by incrementing
 * the spawn counter ({@link incrementSpawnCount}) — in ONE synchronous step with no
 * `await` between the check and the increment.
 *
 * This closes a check-then-act (TOCTOU) race the bare `checkAgentCaps` at the top of
 * the task handler cannot: that early check runs BEFORE the handler's awaits (the
 * pre-tool-use hook and the required-MCP-server readiness gate), while the actual
 * `incrementSpawnCount` used to run much later at the spawn commit. Two `task` calls
 * issued in parallel (one turn's parallel tool_calls) therefore BOTH observed the cap
 * as not-yet-reached, both proceeded past the awaits, and both incremented — spawning
 * `cap + N` agents and overshooting the session limit. Performing the authoritative
 * check-and-reserve as one indivisible synchronous operation at the commit point makes
 * the shared spawn-bookkeeping mutation serialized: the first concurrent spawn to reach
 * it consumes the last slot, and the next sees the already-incremented count and is
 * rejected. This is AMI's in-process analog of the reference's serialized teammate-spawn
 * critical section (the pane-backend `acquirePaneCreationLock` / `TmuxBackend`
 * `paneCreationLock` try/finally mutex) — AMI spawns sub-engines in-process rather than
 * into terminal panes, so the shared state to protect is the spawn counter, not a pane
 * split target. Reuses {@link checkAgentCaps} + {@link incrementSpawnCount} (no second
 * cap implementation). Returns `null` on success (slot consumed), or the cap error
 * string (nothing consumed).
 */
export function reserveAgentSlot(context: AgentCapContext): string | null {
  const error = checkAgentCaps(context);
  if (error) return error;
  incrementSpawnCount(context);
  return null;
}

/**
 * Mark a finished teammate idle AND fire the TeammateIdle lifecycle hook so a
 * hook can react to an idle teammate (the reference's TeammateIdle event —
 * teammate_name / team_name). Only fires when the id resolves to a real team
 * member; best-effort/fire-and-forget so hook failures never break teardown.
 */
export function markTeammateIdle(
  context: ToolContext,
  taskId: string,
  terminalStatus?: 'completed' | 'failed' | 'killed',
): void {
  setTeamMemberActive(taskId, false);
  // Mark the teammate idle on the process manager (parity: the reference's
  // InProcessTeammateTask isIdle) so a leader awaiting its idle transition via
  // waitForIdle (e.g. a graceful task_kill) is woken event-driven. No-op when the
  // task is already terminal / not a running agent.
  context.processManager?.markIdle?.(taskId, true);
  const team = getCurrentTeam();
  if (!team) return;
  const member = team.members.find(m => m.name === taskId || m.agentId === taskId);
  if (!member) return;
  // Proactive push to the team lead (PARITY, additive): a teammate that finishes
  // its turn automatically tells the lead its status, so the lead never has to
  // poll. A CLEAN finish (completed / unspecified) pushes an idle/available notice
  // (the reference's Stop hook writing createIdleNotification(agentName,
  // { idleReason: 'available' })); an ABNORMAL exit (killed / failed) instead
  // pushes a teammate_terminated notice so the lead can release the dead agent's
  // orphaned work (the reference's killTeammate injecting teammate_terminated into the
  // lead's inbox) — reporting a crashed agent as "available" would be wrong.
  // Both notifiers only queue in memory (the durable file copy is guarded inside
  // enqueue), so they never throw. Lazy require avoids a static import cycle
  // (send-message lazy-requires task). A no-op when the finishing agent IS the lead.
  const sm = require('./send-message');
  if (terminalStatus === 'killed' || terminalStatus === 'failed') {
    sm.notifyLeadTeammateTerminated(member.name, `agent ${terminalStatus}`);
  } else {
    sm.notifyLeadTeammateIdle(member.name);
  }
  if (!context._hookManager) return;
  context._hookManager.executeTeammateIdle({ teammateName: member.name, teamName: team.name }).catch(() => {});
}

/**
 * Tear down a background sub-agent whose engine FAILED TO CONSTRUCT (a dead child),
 * reversing the roster/registry bookkeeping already recorded at spawn time so no
 * phantom `'running'` agent is left behind in the process-manager roster or the
 * resumable-agent registry. Parity: the reference's dead-target prune — a spawn whose
 * backend resource is dead is removed from the running-agent map rather than left
 * dangling. Steps: unlink the parent->child abort cascade, mark the process-manager
 * entry `failed`, fire the teammate-terminated notice + TeammateIdle hook, release
 * the agent's isolated file cache, drop its name->id / session / cwd / meta registry
 * entries (a never-started agent is not resumable), and re-persist the snapshot so
 * the on-disk store matches. Every step is best-effort — a cleanup failure must
 * never mask the original construction error.
 */
/**
 * Error returned when an `explore`-mode sub-agent attempts a bash command that is
 * not provably read-only. Exported so the test asserting the read-only refusal and
 * any renderer can share the exact text (single source).
 */
export const EXPLORE_BASH_WRITE_REFUSAL =
  'Error: explore mode is READ-ONLY — this bash command is not a provably read-only ' +
  'operation and was refused. Only read-only shell commands are permitted here ' +
  '(ls, cat, head, tail, find, grep, git status/log/diff); use file_read/grep/glob ' +
  'for reads and spawn a non-explore agent (mode:"general") for anything that writes.';

/**
 * Wrap the `bash` tool for a read-only `explore`-mode sub-agent so it RETAINS bash
 * for read-only operations (parity: the reference's Explore agent keeps Bash but
 * prohibits mutations — exploreAgent.ts:L47-48) while structurally REFUSING any
 * command that is not provably read-only. The verdict reuses the canonical
 * {@link isReadOnlyBashCommand} classifier (bash-cache.ts — fail-closed: anything it
 * cannot prove side-effect-free returns false) so there is ONE definition of
 * "read-only bash" shared with the result-cache/permission layers, not a second
 * parser. Returns a shallow clone (all schema/metadata preserved) with `isReadOnly`
 * pinned true and the guarded `execute`; the original tool is never mutated.
 */
export function wrapExploreReadOnlyBash(tool: ToolDefinition): ToolDefinition {
  return {
    ...tool,
    isReadOnly: true,
    // This variant is unconditionally read-only — drop any per-input override that
    // could otherwise re-classify a refused write as writable for the permission layer.
    isReadOnlyForInput: undefined,
    execute: async (input, context) => {
      const command = typeof input.command === 'string' ? input.command : '';
      // A blank/non-string command is not a real read-only operation (the canonical
      // classifier treats an empty string as vacuously safe) — refuse it so the guard
      // never forwards an empty call to the shell.
      if (!command.trim() || !isReadOnlyBashCommand(command)) {
        return { output: EXPLORE_BASH_WRITE_REFUSAL, isError: true };
      }
      return tool.execute(input, context);
    },
  };
}

/**
 * Filter the tool set for an agent based on mode and nesting depth.
 * Exported for testing; used internally by the task tool execute method.
 */
export function filterToolsForAgent(
  allTools: ToolDefinition[],
  mode: string,
  agentDepth?: number,
  maxAgentDepth?: number,
): ToolDefinition[] {
  const depth = agentDepth ?? 0;
  const maxDepth = maxAgentDepth ?? DEFAULT_MAX_AGENT_DEPTH;
  const allowNested = shouldAllowNestedTask(depth, maxDepth);

  // Resolve the mode's availability spec from the single source of truth
  // ({@link AGENT_MODES}); an unknown mode falls back to `general` (all tools).
  // `explore` and `coordinator` are positive allowlists; `general` is "all tools".
  const spec = AGENT_MODES[mode as keyof typeof AGENT_MODES] ?? AGENT_MODES.general;

  const filtered = allTools.filter(t => {
    // MCP tools (`mcp__*`) are unconditionally available in EVERY agent mode
    // (parity: the reference's mcp__ bypass) — a read-only explore or a pure-delegation
    // coordinator can still reach connected MCP servers. Checked first so the
    // per-mode allowlist below never has to enumerate dynamic MCP tool names.
    if (isMcpTool(t)) return true;
    // plan_mode is INTERACTIVE-session-only: "exit" awaits a user approval that
    // never comes in a subagent (it would hang), and its state is module-global
    // (would corrupt the parent's plan state). Stripped for the general tier.
    if (spec.stripsPlanMode && t.name === 'plan_mode') return false;
    // The nested-spawn `task` tool is gated by the nesting-depth cap.
    if (spec.depthGated && t.name === 'task' && !allowNested) return false;
    // A positive allowlist (explore/coordinator) keeps only its members; `general`
    // (allow === undefined) keeps everything that survived the rules above.
    return spec.allow ? spec.allow.has(t.name) : true;
  });

  // Explore is read-only: the `bash` it keeps (for git status/log/diff, ls, cat,
  // head, tail, find, grep) must refuse every mutating command. Swap the raw bash
  // tool for its read-only-guarded variant so the explorer can run read-only shell
  // ops without ever being able to write (parity: the reference's Explore keeps Bash but
  // prohibits mutations). Other modes keep the unguarded bash tool untouched.
  if (mode === 'explore') {
    return filtered.map(t => (t.name === 'bash' ? wrapExploreReadOnlyBash(t) : t));
  }
  return filtered;
}

/**
 * Narrow an already-resolved tool set to the async/background allowlist
 * (`ASYNC_AGENT_ALLOWED_TOOLS`). Applied as the LAST filter on the
 * `run_in_background: true` spawn path so a detached agent — which has no live
 * parent turn supervising it — cannot use recursion-prone (`task`) or
 * interactive/stateful tools even when its mode or agent-def `tools` list (incl.
 * `['*']`) resolved to a wider set. Exported for testing; used internally by the
 * task tool execute method.
 */
export function filterToolsForAsyncAgent(tools: ToolDefinition[]): ToolDefinition[] {
  // MCP tools (`mcp__*`) stay available on the background path too (parity: the reference's
  // mcp__ bypass is unconditional across modes) — a detached agent can still reach
  // connected MCP servers; only recursion-prone/interactive tools are stripped.
  return tools.filter(t => isMcpTool(t) || AGENT_MODES.async.allow!.has(t.name));
}

/**
 * Built-in agent types that run ONCE and return a report — the parent never
 * resumes/messages them to continue, so the per-result "to continue this agent"
 * trailer is dead weight on them (mirrors the reference's
 * ONE_SHOT_BUILTIN_AGENT_TYPES in `AgentTool/constants.ts`, which gates whether the
 * agentId/SendMessage continuation trailer is emitted). `explore` MODE is the third
 * one-shot form (a read-only report), handled by {@link isOneShotAgent}.
 */
export const ONE_SHOT_BUILTIN_AGENT_TYPES = new Set(['Explore', 'Plan']);

/**
 * Whether a spawned subagent is a ONE-SHOT agent that is never continued — a
 * read-only `explore`-mode run or a named one-shot built-in agent type
 * ({@link ONE_SHOT_BUILTIN_AGENT_TYPES}). The task tool omits the "to continue this
 * agent" affordance for these (parity with the reference's one-shot trailer gate).
 */
export function isOneShotAgent(subagentType: string | undefined, mode: string): boolean {
  return mode === 'explore' || (subagentType !== undefined && ONE_SHOT_BUILTIN_AGENT_TYPES.has(subagentType));
}

/**
 * STRUCTURAL read-only-bash boundary for a plan-required subagent (parity: the reference's
 * planAgent, which keeps bash for read-only investigation — ls, git
 * status/log/diff, find, grep, cat, head, tail — but prohibits mutating shell
 * commands, planAgent.ts:L47-48). A plan-required spawn already clamps its permission
 * mode to `plan` ({@link applyPlanRequirement}), so a mutating bash command is denied
 * at the permission layer; this adds DEFENSE IN DEPTH by swapping the raw `bash` tool
 * for the {@link wrapExploreReadOnlyBash} variant that structurally REFUSES any
 * command the canonical classifier cannot prove side-effect-free — so even in an
 * auto-approving/yolo parent context a plan agent can never mutate the tree. Reuses
 * the SAME read-only-bash wrapper as explore mode (no second guard). A no-op when
 * `planRequired` is false, so default behavior is unchanged. Other tools pass through.
 */
export function applyPlanReadOnlyBash(tools: ToolDefinition[], planRequired: boolean): ToolDefinition[] {
  if (!planRequired) return tools;
  return tools.map(t => (t.name === 'bash' ? wrapExploreReadOnlyBash(t) : t));
}
