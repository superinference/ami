/**
 * Authoritative external SESSION STATE surface (pure, platform-free).
 *
 * A tri-state session machine plus the queryable external metadata that lets an
 * out-of-process consumer (cross-agent dashboard, status line, push notification)
 * answer "what is this session doing and what, if anything, does it need?" without
 * scanning the event stream.
 *
 * Parity targets (the reference `utils/sessionState.ts`, `entrypoints/sdk/coreSchemas.ts`):
 *  - tri-state `SessionState` ('idle' | 'running' | 'requires_action')
 *  - `RequiresActionDetails` descriptor of what a blocked session is waiting on
 *  - `SessionExternalMetadata` queryable fields (pending_action, post_turn_summary, …)
 *  - pending-action clearing logic (RFC-7396 null on the next non-blocked transition)
 *  - `SDKPostTurnSummaryMessage` structured post-turn status summary
 */

// ---------------------------------------------------------------------------
// Tri-state session machine
// ---------------------------------------------------------------------------

export const SESSION_STATES = ['idle', 'running', 'requires_action'] as const;
export type SessionState = (typeof SESSION_STATES)[number];

/**
 * Context carried with a `requires_action` transition so downstream surfaces can
 * show WHAT the session is blocked on, not merely that it is blocked. Parity:
 * the reference's `RequiresActionDetails`.
 */
export interface RequiresActionDetails {
  /** The tool awaiting a decision, e.g. `bash`, `file_edit`. */
  toolName: string;
  /** Human-readable summary, e.g. "Editing src/foo.ts", "Running npm test". */
  actionDescription: string;
  /** Id of the tool_use block awaiting action. */
  toolUseId: string;
  /** Correlating permission/request id. */
  requestId: string;
  /** Raw tool input so a frontend can parse question options / plan content
   *  without scanning the event stream. */
  input?: Record<string, unknown>;
}

/**
 * Queryable external metadata mirrored onto the session for out-of-process
 * consumers. `null` on a field is a meaningful RFC-7396 "clear this" signal.
 * Parity: the reference's `SessionExternalMetadata`.
 */
export interface SessionExternalMetadata {
  permissionMode?: string | null;
  isUltraplanMode?: boolean | null;
  model?: string | null;
  /** What a `requires_action` session is waiting on; `null` once unblocked. */
  pendingAction?: RequiresActionDetails | null;
  /** Structured end-of-turn summary (see {@link PostTurnStatusSummary}). */
  postTurnSummary?: PostTurnStatusSummary | null;
  /** Mid-turn progress line surfaced before the post-turn summary arrives;
   *  `null` at idle so the next turn does not show stale progress. */
  taskSummary?: string | null;
}

// ---------------------------------------------------------------------------
// Structured post-turn status summary (parity: SDKPostTurnSummaryMessageSchema)
// ---------------------------------------------------------------------------

export const STATUS_CATEGORIES = ['blocked', 'waiting', 'completed', 'review_ready', 'failed'] as const;
export type StatusCategory = (typeof STATUS_CATEGORIES)[number];

/**
 * Structured "what just happened and what it needs" summary emitted after an
 * assistant turn, so a host/dashboard can show status without parsing the
 * transcript. Parity: the reference's `SDKPostTurnSummaryMessage`.
 */
export interface PostTurnStatusSummary {
  /** Uuid of the assistant message this summarizes. */
  summarizesUuid: string;
  statusCategory: StatusCategory;
  /** Short free-text qualifier for the category. */
  statusDetail: string;
  isNoteworthy: boolean;
  title: string;
  description: string;
  /** What the agent just did. */
  recentAction: string;
  /** What is needed next (empty when nothing is required). */
  needsAction: string;
  /** URLs of artifacts produced this turn (PRs, files, previews). */
  artifactUrls: string[];
}

