import type { EngineEvent, TaskUsageSnapshot } from '../types';
export { MAX_RELAY_PREVIEW_CHARS, clampRelayPreview, mapChildToSubagentEvent, summarizeErrorOutput, summarizeToolInput, toolActivitySummary, toolVerb } from './subagent-relay-map-child-to-subagent-event';

/**
 * Stamp a live cumulative usage snapshot (tokens / tool-uses / elapsed ms) onto a
 * relayed `subagent_progress` event so a roster/inspector can show a running
 * (sub)agent's spend AND wall-clock as it happens — not only in the final
 * `subagent_result`. Pure: a NEW event is returned (the input is never mutated);
 * non-progress events (and `null`) pass through untouched so the caller can pipe
 * `mapChildToSubagentEvent(...)` straight through this. Parity: the reference's
 * task_progress `usage { total_tokens, tool_uses, duration_ms }` carried live
 * (utils/task/sdkProgress.ts).
 */
export function attachSubagentUsage(
  event: EngineEvent | null,
  usage: TaskUsageSnapshot,
): EngineEvent | null {
  if (event && event.type === 'subagent_progress') {
    return { ...event, usage };
  }
  return event;
}

/* ------------------------------------------------------------------------- *
 * Sub-agent message relay (PARITY: the reference subagent messaging)
 *
 * the reference routes messages between a parent and its spawned sub-agents with an
 * addressed mailbox: messages are queued per recipient, delivered in order, and
 * a sub-agent that has finished (or was never spawned) can no longer receive mail
 * — such sends are rejected and parked as dead-letters rather than silently lost.
 * The relay below is a pure, allocation-light model of that contract so the
 * orchestration layer can wire parent<->subagent routing without re-deriving the
 * lifecycle/ordering/dead-letter rules (and so they are unit-testable in core).
 * ------------------------------------------------------------------------- */

/**
 * Lifecycle of a registered sub-agent from the relay's point of view.
 *
 * `'idle'` is a NON-terminal waiting state distinct from the terminal
 * `'completed'`/`'failed'` states: a sub-agent that finished its turn and is
 * awaiting more input is idle, NOT done and NOT errored. Parity: the reference's
 * TeamCreateTool guidance that a teammate going idle after a turn is a
 * first-class waiting state — idle teammates can still receive messages and must
 * never be treated as an error or as unavailable.
 */
export const SUBAGENT_STATES = ['pending', 'idle', 'completed', 'failed'] as const;
export type SubagentState = (typeof SUBAGENT_STATES)[number];

/** A routed message with a monotonic sequence number fixing delivery order. */
export interface RelayMessage {
  /** Recipient node id (the sub-agent, or 'parent'). */
  readonly to: string;
  /** Sender node id. Defaults to 'parent' when a sender is not supplied. */
  readonly from: string;
  /** Message payload. */
  readonly body: string;
  /** Monotonic, relay-global sequence number (ordering across all recipients). */
  readonly seq: number;
}

/** Why a `send` could not be accepted (only present when `accepted` is false). */
export const RELAY_REJECT_REASONS = ['unknown-recipient', 'recipient-finished'] as const;
export type RelayRejectReason = (typeof RELAY_REJECT_REASONS)[number];

/** Result of attempting to route a message to a recipient. */
export interface RelaySendResult {
  readonly accepted: boolean;
  /** Assigned sequence number when accepted, else null. */
  readonly seq: number | null;
  readonly reason?: RelayRejectReason;
}

/** Notification emitted when a sub-agent transitions to a terminal state. */
export interface RelayCompletion {
  readonly nodeId: string;
  readonly state: SubagentState;
  /** Queued-but-undelivered messages flushed to dead-letters on completion. */
  readonly dropped: readonly RelayMessage[];
  /** True only on the transition itself; re-completing a finished agent is a no-op. */
  readonly transitioned: boolean;
}

/** Notification emitted when a sub-agent enters the non-terminal `idle` state. */
export interface RelayIdle {
  readonly nodeId: string;
  /** Resulting state: `'idle'` on an accepted transition, else the unchanged state. */
  readonly state: SubagentState | 'unknown';
  /** True only on the alive→idle transition itself; re-marking idle is a no-op. */
  readonly transitioned: boolean;
}

/** Pure parent<->subagent message router. See module comment. */
export interface SubagentRelay {
  /** Register (or re-arm) a sub-agent as able to receive messages. */
  register(nodeId: string): void;
  /** True when the node is registered and has not finished (pending OR idle). */
  isAlive(nodeId: string): boolean;
  /** Current lifecycle state, or 'unknown' for an unregistered node. */
  state(nodeId: string): SubagentState | 'unknown';
  /**
   * Transition an alive (pending/idle) node into the non-terminal `idle` state.
   * Idempotent for an already-idle node; a no-op for unknown/finished nodes (idle
   * cannot resurrect a completed/failed agent). Parity: idle is a waiting state,
   * not an error — an idle teammate stays alive and can still receive messages.
   */
  markIdle(nodeId: string): RelayIdle;
  /** Route a message to `to`. Accepted for an alive (pending/idle) recipient; rejected (dead-lettered) if unknown or finished. */
  send(to: string, body: string, from?: string): RelaySendResult;
  /** FIFO-drain all pending messages for a node (empty for unknown/finished nodes). */
  deliver(nodeId: string): RelayMessage[];
  /** Count of queued-but-undelivered messages for a node. */
  pending(nodeId: string): number;
  /** Transition a node to a terminal state, flushing undelivered mail to dead-letters. */
  complete(nodeId: string, state?: 'completed' | 'failed'): RelayCompletion;
  /** All messages that could not be delivered (immutable snapshot, in arrival order). */
  deadLetters(): readonly RelayMessage[];
}

/* ------------------------------------------------------------------------- *
 * Spawn-vs-resume invocation accounting (PARITY: the reference agentContext)
 *
 * the reference's agent context carries `invokingRequestId` + `invocationKind`
 * ('spawn'|'resume') plus a mutable `invocationEmitted` flag, and
 * `consumeInvokingRequestId()` returns the id EXACTLY ONCE per spawn/resume
 * boundary (flipping `invocationEmitted`, returning undefined thereafter). That
 * yields a sparse edge marking each spawn/resume boundary exactly once, from
 * which a parent->child invocation graph (and a resume-vs-fresh-spawn
 * distinction) can be reconstructed downstream. This is a pure, deterministic
 * model of that contract so the attribution layer can wire it without
 * re-deriving the once-per-invocation semantics.
 * ------------------------------------------------------------------------- */

/** Whether an agent invocation is a fresh spawn or a resume of an existing node. */
export const INVOCATION_KINDS = ['spawn', 'resume'] as const;
export type InvocationKind = (typeof INVOCATION_KINDS)[number];

/** A sparse invocation edge marking one spawn/resume boundary exactly once. */
export interface InvocationEdge {
  readonly nodeId: string;
  /** Parent node id, when the invocation recorded a parent linkage. */
  readonly parentId?: string;
  readonly kind: InvocationKind;
  /** The request id that opened this boundary (only edges with one are sparse-emitted). */
  readonly invokingRequestId?: string;
}

/** Pure spawn-vs-resume invocation ledger. See module comment. */
export interface AgentInvocationLedger {
  /** Record a spawn/resume boundary for a node, (re-)arming its sparse edge. */
  record(nodeId: string, kind: InvocationKind, opts?: { parentId?: string; invokingRequestId?: string }): void;
  /** Most recent invocation kind for a node, or undefined if never recorded. */
  kind(nodeId: string): InvocationKind | undefined;
  /** Parent node id recorded for a node, or undefined. */
  parentOf(nodeId: string): string | undefined;
  /** The node's invoking request id EXACTLY ONCE per boundary (undefined thereafter). */
  consumeInvokingRequestId(nodeId: string): string | undefined;
  /** Sparse edges not yet consumed (one per unemitted spawn/resume boundary). */
  pendingEdges(): InvocationEdge[];
  /** Running tally of spawn vs resume invocations recorded. */
  counts(): { spawn: number; resume: number };
}

/* ------------------------------------------------------------------------- *
 * Progress-summary gating (PARITY: the reference AgentTool resumeAgent.ts)
 *
 * the reference gates progress-summary generation for background/resumed async agents
 * on `enableSummarization = isCoordinatorMode() || isForkSubagentEnabled() ||
 * getSdkAgentProgressSummariesEnabled()`. AMI keeps live progress summaries ON
 * by default (a superset perk — never regress) but exposes an explicit disable
 * knob; the three coordinator/fork/sdk mode flags force-enable regardless.
 * ------------------------------------------------------------------------- */

const SUMMARY_OFF = new Set(['0', 'off', 'false', 'no']);
const SUMMARY_ON = new Set(['1', 'on', 'true', 'yes']);

const isFlagSet = (v: string | undefined): boolean =>
  v !== undefined && v.trim() !== '' && !SUMMARY_OFF.has(v.trim().toLowerCase());

/**
 * Resolve whether a background/resumed sub-agent should emit live progress
 * summaries. Defaults to enabled (AMI superset). An explicit
 * `AMI_SUBAGENT_SUMMARIES=off|0|false|no` disables it; any of the coordinator /
 * fork-subagent / SDK-progress mode flags force-enable it even over an explicit
 * off (parity: the reference's three-flag `enableSummarization` gate).
 */
export function resolveEnableSummarization(env: NodeJS.ProcessEnv): boolean {
  // Coordinator / fork / SDK-progress modes always get summaries (the reference parity).
  if (
    isFlagSet(env.AMI_COORDINATOR_MODE) ||
    isFlagSet(env.AMI_FORK_SUBAGENT) ||
    isFlagSet(env.AMI_SDK_PROGRESS_SUMMARIES)
  ) {
    return true;
  }
  const explicit = env.AMI_SUBAGENT_SUMMARIES?.trim().toLowerCase();
  if (explicit && SUMMARY_OFF.has(explicit)) return false;
  if (explicit && SUMMARY_ON.has(explicit)) return true;
  // Default: ON (AMI keeps its live progress-summary perk).
  return true;
}
