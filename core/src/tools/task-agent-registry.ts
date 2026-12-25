// Split from task.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import { projectStateDir } from '../reference-journal';
import { releaseFileCache } from '../file-cache';
import { agentRegistryPath, type AgentMeta, type PersistedAgentRegistry, type ResumeResolution } from './task-link-child-abort-to-parent';
import type { PruneDeadAgentParams } from './task-select-exact-fork-tool-pool';
import { markTeammateIdle } from './task-agent-spawn-guards';

export const agentNameRegistry = new Map<string, string>();
// taskId -> the sub-engine sessionId it ran under. Lets `resume` recreate an
// agent on its PRIOR session (the Engine reloads saved messages when given a
// known sessionId), so a follow-up prompt continues the same context.
export const agentSessionRegistry = new Map<string, string>();
// taskId -> the isolated working directory the agent ran in (an isolated git
// WORKTREE created for an `isolation:"worktree"` spawn, or an explicit `cwd`
// override). Lets `resume` restore the agent to the SAME files it was editing
// instead of silently reverting to the parent cwd and stranding its in-progress
// work. Only populated when the agent ran outside the parent cwd. Mirrors the reference's
// per-agent worktree restoration on resume.
export const agentCwdRegistry = new Map<string, string>();
export const agentMetaRegistry = new Map<string, AgentMeta>();

/**
 * Record a spawned agent's identity/defaults so a later `resume` can restore them.
 * Only non-empty fields are stored (an undefined field means "the caller set none",
 * which should not shadow a real restore on resume).
 */
export function recordAgentMeta(taskId: string, meta: AgentMeta): void {
  const entry: AgentMeta = {};
  if (meta.agentType) entry.agentType = meta.agentType;
  if (meta.model) entry.model = meta.model;
  if (meta.permissionMode) entry.permissionMode = meta.permissionMode;
  if (meta.description) entry.description = meta.description;
  agentMetaRegistry.set(taskId, entry);
}

export function getAgentByName(name: string): string | undefined {
  return agentNameRegistry.get(name);
}

export function getAgentNameById(taskId: string): string | undefined {
  for (const [name, id] of agentNameRegistry) {
    if (id === taskId) return name;
  }
  return undefined;
}

/**
 * Resolve a human-readable DISPLAY LABEL for a (background) agent, mirroring the reference's
 * `useSwarmBanner` reverse-lookup precedence (useSwarmBanner.ts:L105-L122):
 * prefer the agent's registered addressable `@name` — reverse-looked-up from the
 * agent registry by its `taskId` ({@link getAgentNameById}) — then its task
 * `description`, then a trimmed `prompt` preview, then the raw `taskId`, and only a
 * literal `'agent'` when nothing is known. A leader viewing a background agent (or a
 * roster/task_list row) sees the SAME name it messages the agent by, not an opaque
 * id or a truncated prompt. Blank (whitespace-only) description/prompt values are
 * skipped so they never shadow a lower-rung fallback. The name lookup is the real
 * production path (a named spawn registers its name BEFORE this label is built), so
 * the banner stays consistent with the send_message / resume address.
 */
/**
 * What an agent's task entry says it is doing: the description it was started with, else its label. Its name is the
 * label (the agent list shows it), so the description never repeats it as "Agent: <name>".
 */
export function agentTaskDescription(taskDescription: string | undefined, label: string): string {
  return taskDescription?.trim() || label;
}

export function resolveAgentLabel(opts: {
  taskId?: string;
  description?: string;
  prompt?: string;
}): string {
  const byName = opts.taskId ? getAgentNameById(opts.taskId) : undefined;
  if (byName) return byName;
  const desc = opts.description?.trim();
  if (desc) return desc;
  if (opts.prompt && opts.prompt.trim()) return opts.prompt.slice(0, 80);
  return opts.taskId || 'agent';
}

export function resetAgentRegistry(): void {
  agentNameRegistry.clear();
  agentSessionRegistry.clear();
  agentCwdRegistry.clear();
  agentMetaRegistry.clear();
}

/**
 * Persist the current agent registries for `cwd` so a later process can `resume` an
 * agent spawned in a prior run (durable cross-process resume). Best-effort — a write
 * failure never breaks a spawn. Called after each spawn records its session/identity.
 */
export function persistAgentRegistry(cwd: string): void {
  try {
    const data: PersistedAgentRegistry = {
      names: Object.fromEntries(agentNameRegistry),
      sessions: Object.fromEntries(agentSessionRegistry),
      cwds: Object.fromEntries(agentCwdRegistry),
      meta: Object.fromEntries(agentMetaRegistry),
    };
    fs.mkdirSync(projectStateDir(cwd), { recursive: true });
    fs.writeFileSync(agentRegistryPath(cwd), JSON.stringify(data));
  } catch { /* best-effort persistence — never fail a spawn on a write error */ }
}

/**
 * Rehydrate the in-memory agent registries from `cwd`'s persisted snapshot so a
 * `resume` works after a process restart. LIVE in-memory entries win over the
 * snapshot (an agent spawned in THIS process is authoritative over a stale record).
 * Best-effort — a missing/corrupt snapshot leaves the in-memory maps untouched.
 */
export function rehydrateAgentRegistry(cwd: string): void {
  let data: PersistedAgentRegistry;
  try {
    data = JSON.parse(fs.readFileSync(agentRegistryPath(cwd), 'utf-8')) as PersistedAgentRegistry;
  } catch { return; }
  for (const [k, v] of Object.entries(data.names ?? {})) if (!agentNameRegistry.has(k)) agentNameRegistry.set(k, v);
  for (const [k, v] of Object.entries(data.sessions ?? {})) if (!agentSessionRegistry.has(k)) agentSessionRegistry.set(k, v);
  for (const [k, v] of Object.entries(data.cwds ?? {})) if (!agentCwdRegistry.has(k)) agentCwdRegistry.set(k, v);
  for (const [k, v] of Object.entries(data.meta ?? {})) if (!agentMetaRegistry.has(k)) agentMetaRegistry.set(k, v);
}

/**
 * Resolve a `resume` target — an agent NAME, a taskId, OR a raw sessionId — to the
 * sub-engine session to reload. Mirrors the reference's resume, which resolves a
 * resumable agent from the on-disk store and accepts the agent id directly. A raw
 * sessionId is accepted by reverse-scanning the taskId→sessionId index so a caller
 * holding only the persisted sessionId can still continue the run. Call
 * {@link rehydrateAgentRegistry} first so cross-process targets are visible. Returns
 * `undefined` when the target matches no known name / taskId / sessionId.
 */
export function resolveResumeTarget(target: string): ResumeResolution | undefined {
  const resolvedId = agentNameRegistry.get(target) ?? target;
  const sessionId = agentSessionRegistry.get(resolvedId);
  if (sessionId) return { sessionId, cwd: agentCwdRegistry.get(resolvedId), resolvedId };
  // Raw sessionId: the target IS a sessionId some agent ran under — resume on it
  // directly, restoring that agent's recorded worktree/cwd and identity.
  for (const [taskId, sid] of agentSessionRegistry) {
    if (sid === target) return { sessionId: sid, cwd: agentCwdRegistry.get(taskId), resolvedId: taskId };
  }
  return undefined;
}

/**
 * Resolve a caller-supplied agent `name` to a UNIQUE addressable name. The task
 * tool documents `name` as "must be unique" (it is the send_message / resume
 * key), but a model reusing a base name would silently overwrite the earlier
 * agent's registry entry, orphaning it. On collision we append an incrementing
 * numeric suffix (`name-2`, `name-3`, …) so every spawned agent keeps a distinct,
 * addressable identity (mirrors the reference's generateUniqueTeammateName).
 *
 * STATUS-AWARE RECLAMATION (parity: the reference's findTeammateTaskByAgentId prefers
 * the RUNNING task over a stale killed/completed one, InProcessTeammateTask.tsx:L92-108):
 * a name whose current holder has already TERMINATED (completed/failed/killed) is
 * reclaimed verbatim for the new live agent rather than being pushed to a suffixed
 * alias. Without this, killing `scout` then respawning `scout` produced `scout-2`
 * while the DEAD `scout` kept the canonical send_message/resume address — so a message
 * or resume aimed at `scout` routed to the dead instance. Reclaiming the lowest free
 * OR dead slot keeps the live agent addressable under the name the model expects. The
 * caller supplies an `isTerminal` status probe (the process manager); with no probe we
 * cannot prove a holder is dead, so the behavior degrades to pure suffixing.
 */
export function uniqueAgentName(
  name: string,
  isTerminal?: (taskId: string) => boolean,
): string {
  const existing = agentNameRegistry.get(name);
  if (existing === undefined) return name;              // free — take the base name
  if (isTerminal?.(existing)) return name;             // dead holder — reclaim the base name
  // A suffix is usable when free, or held by a dead agent (reclaim it).
  const usable = (candidate: string): boolean => {
    const holder = agentNameRegistry.get(candidate);
    return holder === undefined || !!isTerminal?.(holder);
  };
  let i = 2;
  while (!usable(`${name}-${i}`)) i++;
  return `${name}-${i}`;
}

export function pruneDeadBackgroundAgent(p: PruneDeadAgentParams): void {
  const { context, taskId, agentName, effectiveCwd, unlinkParentAbort } = p;
  try { unlinkParentAbort?.(); } catch { /* best-effort — never mask the spawn error */ }
  try { context.processManager?.updateEntry(taskId, { status: 'failed', exitCode: 1 }); } catch { /* best-effort */ }
  markTeammateIdle(context, taskId, 'failed');
  releaseFileCache(effectiveCwd, taskId); // a Map delete; cannot throw
  if (agentName) agentNameRegistry.delete(agentName);
  agentSessionRegistry.delete(taskId);
  agentCwdRegistry.delete(taskId);
  agentMetaRegistry.delete(taskId);
  persistAgentRegistry(context.cwd); // swallows its own write errors
}


