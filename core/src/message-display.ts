/**
 * Message / tool-call / tool-result DISPLAY DISCRIMINATORS (pure, platform-free).
 *
 * Building blocks that classify how a message, tool call, or tool result should be
 * rendered — the branching logic a frontend needs, kept out of any UI layer so both
 * the CLI and any other frontend derive identical states from the same source.
 *
 * Parity targets (the reference):
 *  - `UserToolResultMessage` 4-way result discrimination (canceled/rejected/interrupted/error/success)
 *  - `AssistantToolUseMessage` queued (requested-but-not-started) tool-call state
 *  - `SystemTextMessage` severity-level styling + verbose-gated info suppression
 *  - `AssistantRedactedThinkingMessage` redacted/encrypted reasoning placeholder
 */

import type { ToolResult, Message, UserMessage } from './types';
import { stripInjectedContextTags } from './utils/display-tags';
import { contentToText } from './session';

// ---------------------------------------------------------------------------
// Tool-result state (parity: UserToolResultMessage.tsx L40-L104)
// ---------------------------------------------------------------------------

export const TOOL_RESULT_STATES = ['canceled', 'rejected', 'interrupted', 'ask', 'error', 'success'] as const;
export type ToolResultState = (typeof TOOL_RESULT_STATES)[number];

// ---------------------------------------------------------------------------
// Tool-use field summary (parity: SyntheticOutputTool renderToolUseMessage
// — compact affordance of the structured fields a tool call is producing)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Tool-call display state (parity: AssistantToolUseMessage.tsx L110-L121,L186)
// ---------------------------------------------------------------------------

export const TOOL_CALL_DISPLAY_STATES = ['queued', 'running', 'resolved'] as const;
export type ToolCallDisplayState = (typeof TOOL_CALL_DISPLAY_STATES)[number];

// ---------------------------------------------------------------------------
// System-message severity display (parity: SystemTextMessage.tsx L200-L239)
// ---------------------------------------------------------------------------

export const SYSTEM_MESSAGE_LEVELS = ['info', 'warning', 'error'] as const;
export type SystemMessageLevel = (typeof SYSTEM_MESSAGE_LEVELS)[number];

export interface SystemMessageDisplay {
  /** When true the message must not be rendered at all (info-level, non-verbose). */
  suppressed: boolean;
  /** Show the leading severity dot (every level except info). */
  showDot: boolean;
  /** Text color token: `'warning'` for warning level, else undefined (default). */
  color: 'warning' | undefined;
  /** Dim the text (info-level only). */
  dimColor: boolean;
}

export interface SystemMessageDisplayOptions {
  /** Verbose mode renders info-level messages that would otherwise be suppressed. */
  verbose?: boolean;
  /** A stop-hook summary is always shown regardless of level/verbose. */
  isStopHookSummary?: boolean;
}

// ---------------------------------------------------------------------------
// Redacted/encrypted reasoning placeholder (parity: AssistantRedactedThinkingMessage.tsx)
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Human-turn classification (parity: messagePredicates.ts isHumanTurn, L6-8)
// ---------------------------------------------------------------------------

/**
 * Marker prefixing the engine-injected SuperInference retrieval context block when
 * it is surfaced as a user turn. SINGLE SOURCE OF TRUTH — `common/src/si-observe`
 * re-exports this so the string that is WRITTEN (the injector) and the string that
 * is DETECTED here (turn classification) can never drift.
 */
export const SI_RETRIEVAL_PREFIX = '[SI retrieval]';

/**
 * True when a user-role message is engine-injected rather than typed by the human:
 *   - a transcript-only or hook-additional-context attachment, or
 *   - content that begins with the {@link SI_RETRIEVAL_PREFIX} retrieval block, or
 *   - content consisting ENTIRELY of injected-context wrapper tags
 *     (`<system-reminder>` / IDE / local-command markers — detected via the canonical
 *     {@link stripInjectedContextTags}, so a turn that still carries human prose
 *     alongside an injected block is NOT treated as injected).
 * Non-user messages are never "injected user messages".
 */
export function isInjectedUserMessage(m: Message): boolean {
  if (m.role !== 'user') return false;
  const u = m as UserMessage;
  if (u.isVisibleInTranscriptOnly || u.hookAdditionalContext) return true;
  const text = contentToText(u.content).trimStart();
  if (!text) return false;
  if (text.startsWith(SI_RETRIEVAL_PREFIX)) return true;
  // All-injected turn: nothing survives stripping the injected-context wrappers.
  return stripInjectedContextTags(text) === '';
}

/**
 * The canonical human-turn discriminant: a user-role message that is neither an
 * ephemeral `isMeta` control message nor an {@link isInjectedUserMessage}. Used by
 * every human-turn count / lookup so engine-injected framing (system-reminder
 * blocks, the SI retrieval prefix, meta nudges) never inflates the tally.
 *
 * Parity: the reference's `isHumanTurn` discriminant
 * (references/claude/claude-code-main/src/utils/messagePredicates.ts:L6-8),
 * adapted to AMI's schema (tool results are `role:'tool'`, so the `toolUseResult`
 * half is structural; the `!isMeta` half plus injected-message exclusion is here).
 */
export function isHumanTurn(m: Message): m is UserMessage {
  return m.role === 'user' && !(m as UserMessage).isMeta && !isInjectedUserMessage(m);
}
