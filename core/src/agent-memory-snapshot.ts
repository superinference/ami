/**
 * Per-agent memory snapshot staleness detection (parity: the reference's
 * `tools/AgentTool/agentMemorySnapshot.ts`).
 *
 * A project can commit a SNAPSHOT of a subagent's persistent memory
 * (`.ami/agent-memory-snapshots/<agentType>/`). Each clone of the repo then
 * detects whether that snapshot is new (never initialized) or newer than what it
 * last synced, and can initialize / prompt-to-update its own local agent memory
 * accordingly. Two tiny metadata files drive the decision:
 *
 *   - `snapshot.json`          → `{ updatedAt }`   (in the committed snapshot dir)
 *   - `.snapshot-synced.json`  → `{ syncedFrom }`  (in the local agent-memory dir)
 *
 * All reads are corruption-tolerant: a missing, malformed, or schema-mismatched
 * file degrades cleanly to `null` (treated as "no snapshot" / "needs sync")
 * rather than throwing.
 *
 * This is the self-contained core building block; wiring that OFFERS the
 * initialize / update to the user is upper-layer orchestration that composes it.
 */

import type { AgentMemoryScope } from './skills';

/** Timestamp metadata committed alongside a project snapshot. */
export interface SnapshotMeta {
  updatedAt: string;
}

/** Marker recording which snapshot timestamp the local memory last synced from. */
export interface SyncedMeta {
  syncedFrom: string;
}

/** The three outcomes of a snapshot drift check. */
export const SNAPSHOT_ACTIONS = ['none', 'initialize', 'prompt-update'] as const;
export type SnapshotAction = (typeof SNAPSHOT_ACTIONS)[number];

/** Result of {@link checkAgentMemorySnapshot}. */
export interface SnapshotCheck {
  action: SnapshotAction;
  /** The snapshot's `updatedAt`, present for `initialize` / `prompt-update`. */
  snapshotTimestamp?: string;
}

/**
 * The three user-facing outcomes of an agent-memory snapshot-update prompt
 * (parity: the reference's `SnapshotUpdateDialog`, which resolves to
 * `'merge' | 'keep' | 'replace'`, `dialogLaunchers.tsx` L33):
 *
 *  - `keep`    → keep the clone's local memory; just record the sync so the
 *                prompt stops re-appearing (the safe no-op).
 *  - `replace` → discard local memory and take the committed snapshot wholesale.
 *  - `merge`   → keep local memory but ask the agent to reconcile it with the
 *                newer snapshot; a merge PROMPT is produced for the caller to
 *                inject into the agent's input.
 */
export type SnapshotUpdateResolution = (typeof SNAPSHOT_UPDATE_RESOLUTIONS)[number];

/** All valid {@link SnapshotUpdateResolution} values (for validation/iteration). */
export const SNAPSHOT_UPDATE_RESOLUTIONS = [
  'merge',
  'keep',
  'replace',
] as const;

/** Result of {@link applySnapshotUpdateResolution}. */
export interface SnapshotUpdateOutcome {
  /** The resolution that was actually applied (after normalization). */
  resolution: SnapshotUpdateResolution;
  /** The merge prompt to inject, present only for the `merge` resolution. */
  mergePrompt?: string;
}

