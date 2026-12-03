// Split from model-capabilities.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { lookupInstalledModelFact, modelFactCandidateKeys } from './model-facts';

export const THINKING_LEVELS = ['off', 'low', 'medium', 'high', 'max'] as const;

export type ThinkingLevel = (typeof THINKING_LEVELS)[number];

/**
 * Human-readable, per-level descriptions of what each reasoning/thinking tier
 * means, surfaced by `/thinking` (no-arg state, `help`/info args, and invalid
 * input) so a user can pick a level deliberately instead of guessing. Mirrors
 * the reference's `/effort help` per-level copy (commands/effort/effort.tsx:L173-L176)
 * and `getEffortValueDescription` (utils/effort.ts); AMI additionally documents
 * `off` since its scale includes a disabled tier that the reference's does not.
 */
export const THINKING_LEVEL_DESCRIPTIONS: Record<ThinkingLevel, string> = {
  off: 'Thinking disabled — fastest, no extended reasoning',
  low: 'Quick, straightforward reasoning',
  medium: 'Balanced reasoning for most tasks',
  high: 'Comprehensive reasoning for hard problems',
  max: 'Maximum capability with the deepest reasoning',
};

/**
 * The human-readable description for a thinking level, or undefined when the
 * level is not a recognized {@link ThinkingLevel}. Keeps callers (slash-command
 * handlers, help text) from re-deriving the copy and drifting out of sync.
 */
export function getThinkingLevelDescription(level: string): string | undefined {
  return (THINKING_LEVEL_DESCRIPTIONS as Record<string, string>)[level];
}

// The reasoning-EFFORT scale for code review / subagents (distinct from THINKING_LEVELS:
// no 'off', adds 'xhigh'). Canonical source for /review --effort, the band's effort chip,
// and the --introspect manifest, so a hardcoded subset can't drift (audit #14).
export const REVIEW_EFFORT_LEVELS = ['low', 'medium', 'high', 'xhigh', 'max'] as const;

export type ReviewEffortLevel = (typeof REVIEW_EFFORT_LEVELS)[number];

export interface ModelCapabilities {
  reasoning: boolean;
  defaultThinkingLevel: ThinkingLevel;
  supportsAdaptiveThinking: boolean;
  requiresTemperatureOne: boolean;
  temperatureMustBeUnset: boolean;
  maxThinkingBudget: number;
  maxContextTokens?: number;
  maxOutputTokens?: number;
  supportsVision?: boolean;
  /** Whether the model accepts native `document` (PDF) content blocks. Checked by
   *  {@link modelSupportsDocuments}; distinct from {@link supportsVision}. */
  supportsDocuments?: boolean;
  supportsToolUse?: boolean;
  /**
   * The model defaults to adaptive thinking and REJECTS a request to disable it
   * (`thinking: { type:'disabled' }`) — reasoning cannot be turned off. Mirrors
   * the reference's AntModel `alwaysOnThinking` knob (utils/model/antModels.ts:L14-15).
   * When true, callers that build the per-provider thinking request must still send
   * a thinking config even on the `off` level (the model reasons regardless), and
   * UIs should not advertise `off` as an effective choice for such a model.
   */
  alwaysOnThinking?: boolean;
  /** Catalog `supports_max_reasoning_effort`. Absent means the model does not advertise max effort. */
  supportsMaxReasoningEffort?: boolean;
  /** Catalog signal that this model can drive a secondary advisor. */
  supportsAdvisor?: boolean;
  /** Catalog `mode: "responses"`. */
  requiresResponsesApi?: boolean;
  /** Catalog `supports_native_structured_output` or `supports_response_schema`. */
  supportsStructuredOutput?: boolean;
  /** Catalog signal for interleaved thinking. Absent means not advertised. */
  supportsInterleavedThinking?: boolean;
}

/** Used when no catalog fact and no live `/models` record publishes a length. */
export const DEFAULT_CONTEXT_WINDOW = 128_000;

/**
 * Windows learned from a live `/models` payload. The published catalog is
 * installed separately and wins over this map. There is no built-in family table.
 */
export const CONTEXT_WINDOWS: Record<string, number> = {};

/**
 * Detect the Anthropic 1M-context beta marker on a model id: the bracketed
 * `[1m]` form or a trailing `-1m`/`_1m`. Such a variant has a 1M window even
 * when its base id is a 200k key (U4) — otherwise the substring match below
 * would under-report it as 200k and trip compaction far too early.
 */
export function hasOneMillionMarker(modelId: string): boolean {
  return /\[1m\]|[-_]1m\b/i.test(modelId);
}

/**
 * Resolve a skill's `model:` override against the session's current model,
 * carrying the `[1m]` 1M-context marker over when the target family supports it.
 *
 * A skill author writing `model: <id>` means "use that model class" — not
 * "downgrade the context window". If the user is on an explicit `<id>[1m]`
 * session and invokes a skill whose `model:` names the same (1M-capable) family
 * WITHOUT the marker, a raw overwrite silently drops the effective window from
 * 1M to the base (200k) key, which trips compaction/autocompact far too early.
 *
 * Rules (mirrors the reference's `resolveSkillModelOverride`):
 * - The skill model already carries a 1M marker → leave it untouched.
 * - The current session model has no 1M marker → nothing to carry, return as-is.
 * - Otherwise carry `[1m]` ONLY when the skill's target family actually supports
 *   the 1M beta (Sonnet 4+/Opus 5+); a `model: haiku` on a 1M session still
 *   downgrades, because haiku has no 1M variant and the smaller window is correct.
 */
export function resolveSkillModelOverride(skillModel: string, currentModel: string): string {
  // The published catalog window already belongs to the model id. A `[1m]`
  // marker is not copied from the session onto a skill model.
  void currentModel;
  return skillModel;
}

/**
 * Operator kill-switch to force-disable the Anthropic 1M-context window
 * (compliance / cost control), independent of model detection. When set, the
 * `context-1m-2025-08-07` beta is never requested AND the local context budget
 * falls back to the model's base (200k) window, so compaction timing matches
 * what the endpoint will actually serve. Read at call time so it can be toggled
 * per-process/test. Mirrors the reference's is1mContextDisabled env gate.
 */
export function is1mContextDisabled(): boolean {
  const v = process.env.SUPERINFERENCE_DISABLE_1M_CONTEXT;
  if (!v) return false;
  return /^(1|true|yes)$/i.test(v.trim());
}

export function supportsOneMillionContextBeta(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  if (is1mContextDisabled()) return false;
  const window = lookupInstalledModelFact(modelId)?.contextWindow;
  return window !== undefined && window >= 1_000_000;
}

/**
 * Strip the synthetic context-window marker from a model id before it is sent to
 * the provider API. The `[1m]`/`[2m]` bracket suffix (and AMI's trailing
 * `-1m`/`_1m` forms recognized by {@link hasOneMillionMarker}) is a LOCAL knob
 * that only sizes the context budget / selects the beta header — the endpoint's
 * model id has no such marker and rejects it (an unknown model) when it leaks
 * through. Callers resolve betas/window sizing from the marker-carrying id FIRST,
 * then normalize right before the request. Mirrors the reference's
 * `normalizeModelStringForAPI` (utils/model/model.ts:L616-L618), extended to the
 * `-1m`/`_1m` suffix forms AMI also treats as markers. A non-string id passes
 * through unchanged.
 */
export function normalizeModelStringForAPI(modelId: string): string {
  if (typeof modelId !== 'string') return modelId;
  // The [1m]/[2m]/_-1m suffix is AMI's LOCAL context-window marker, meaningful only
  // for first-party Claude models. A third-party id may legitimately contain "[1m]"
  // as part of its real name (e.g. DeepSeek's `deepseek-v4-pro[1m]`), so those pass
  // through verbatim instead of being mangled into a model the endpoint rejects.
  if (!/^claude[-_.]/i.test(modelId)) return modelId;
  return modelId.replace(/\[(?:1|2)m\]/gi, '').replace(/[-_]1m\b/gi, '');
}

/**
 * Operator env-var override that caps the EFFECTIVE context window used for local
 * decisions (compaction timing, output fitting, model-switch warnings), regardless
 * of the model's published window or any 1M-beta detection. Set
 * `SUPERINFERENCE_MAX_CONTEXT_TOKENS` to a positive integer to clamp the window —
 * useful when the endpoint serves a 1M window but a smaller budget is wanted for
 * cost/latency control. Returns `undefined` when unset, non-numeric, or <= 0 so the
 * normal resolution path runs. Read at call time so it can be toggled per
 * process/test. Mirrors the reference's `CLAUDE_CODE_MAX_CONTEXT_TOKENS` override.
 */
export function getContextWindowOverride(): number | undefined {
  const raw = process.env.SUPERINFERENCE_MAX_CONTEXT_TOKENS;
  if (!raw) return undefined;
  const parsed = parseInt(raw.trim(), 10);
  if (!Number.isFinite(parsed) || parsed <= 0) return undefined;
  return parsed;
}

/**
 * Env vars naming a dedicated small/fast model for cheap, throwaway auxiliary LLM
 * calls (prompt-hook verification verdicts, away/session recaps, title
 * generation) so they do not burn the main model's budget/latency. Checked in
 * order; the first non-empty value wins. Mirrors the reference's
 * `getSmallFastModel` (utils/model/model.ts:L36-L38), which keys off
 * `ANTHROPIC_SMALL_FAST_MODEL`; AMI also honors a provider-neutral `AMI_SMALL_FAST_MODEL`.
 */
export const SMALL_FAST_MODEL_ENV_VARS = ['ANTHROPIC_SMALL_FAST_MODEL', 'AMI_SMALL_FAST_MODEL'] as const;

/**
 * The configured small/fast model id for cheap auxiliary calls, or `fallback`
 * when none is set. Unlike the reference (which hardcodes a Haiku default), AMI is
 * multi-provider, so the knob only activates when an operator sets it — callers
 * pass the session model as `fallback` to preserve current behavior (aux calls
 * reuse the main model) when the env is unset. Read at call time so it can be
 * toggled per process/test.
 */
export function getSmallFastModel(
  fallback?: string,
  env: NodeJS.ProcessEnv = process.env,
): string | undefined {
  for (const key of SMALL_FAST_MODEL_ENV_VARS) {
    const value = env[key];
    if (typeof value === 'string' && value.trim() !== '') return value.trim();
  }
  return fallback;
}

function discoveredContextWindow(modelId: string): number | undefined {
  const entries = Object.entries(CONTEXT_WINDOWS);
  for (const key of modelFactCandidateKeys(modelId)) {
    for (const [name, tokens] of entries) {
      if (name.toLowerCase() === key && typeof tokens === 'number' && tokens > 0) return Math.floor(tokens);
    }
  }
  return undefined;
}

export function getContextWindow(modelId: string): number {
  // Operator override takes precedence over the catalog and any live discovery.
  const override = getContextWindowOverride();
  if (override !== undefined) return override;
  const id = typeof modelId === 'string' ? modelId : '';
  const installed = id ? lookupInstalledModelFact(id)?.contextWindow : undefined;
  if (installed !== undefined && installed > 0) return Math.floor(installed);
  if (id) {
    const discovered = discoveredContextWindow(id);
    if (discovered !== undefined) return discovered;
  }
  return DEFAULT_CONTEXT_WINDOW;
}

export const ADVERTISED_CONTEXT_KEYS = [
  'max_input_tokens',
  'max_model_len',
  'context_length',
  'context_window',
  'max_context_length',
  'input_token_limit',
  'inputTokenLimit',
  'max_position_embeddings',
] as const;

export function positiveTokenCount(value: unknown): number | undefined {
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) return undefined;
  return Math.floor(value);
}

/**
 * Read a context length from one `/models` record.
 * Anthropic uses `max_input_tokens`, vLLM uses `max_model_len`, OpenRouter
 * uses `context_length`, and Gemini uses `inputTokenLimit`. `max_tokens` is
 * the completion cap and is ignored. Zero means the field was withheld.
 */
export function readAdvertisedContextWindow(record: Record<string, unknown>): number | undefined {
  const nested = record.model_info;
  const sources = [record, ...(nested && typeof nested === 'object' && !Array.isArray(nested) ? [nested as Record<string, unknown>] : [])];
  for (const source of sources) {
    for (const key of ADVERTISED_CONTEXT_KEYS) {
      const found = positiveTokenCount(source[key]);
      if (found !== undefined) return found;
    }
  }
  return undefined;
}

/**
 * Field names a `/models` record may use for the completion (max-output) cap.
 * Deliberately disjoint from ADVERTISED_CONTEXT_KEYS: `max_tokens` is the output
 * ceiling (Anthropic/OpenAI), never the context window. OpenRouter/Gemini-style
 * payloads use `max_output_tokens` / `max_completion_tokens` / `output_token_limit`.
 */
export const ADVERTISED_OUTPUT_KEYS = [
  'max_tokens',
  'max_output_tokens',
  'max_completion_tokens',
  'output_token_limit',
  'outputTokenLimit',
  'maxOutputTokens',
] as const;

/**
 * Read a max-output-token cap from one `/models` record (top-level or nested
 * `model_info`). Returns undefined when no positive value is advertised.
 */
export function readAdvertisedMaxOutputTokens(record: Record<string, unknown>): number | undefined {
  const nested = record.model_info;
  const sources = [record, ...(nested && typeof nested === 'object' && !Array.isArray(nested) ? [nested as Record<string, unknown>] : [])];
  for (const source of sources) {
    for (const key of ADVERTISED_OUTPUT_KEYS) {
      const found = positiveTokenCount(source[key]);
      if (found !== undefined) return found;
    }
  }
  return undefined;
}

export function modelIdsMatch(requested: string, advertised: string): boolean {
  const normalize = (id: string) => id.toLowerCase().replace(/^models\//, '');
  const want = normalize(requested);
  const got = normalize(advertised);
  if (!want || !got) return false;
  if (want === got) return true;
  const tail = (id: string) => {
    const parts = id.split('/');
    return parts[parts.length - 1];
  };
  return tail(want) === tail(got);
}

/** Pull model records out of OpenAI, Anthropic, and Gemini list payloads. */
export function collectModelRecords(payload: unknown): Record<string, unknown>[] {
  if (!payload || typeof payload !== 'object') return [];
  const body = payload as Record<string, unknown>;
  for (const key of ['data', 'models'] as const) {
    const list = body[key];
    if (Array.isArray(list)) {
      return list.filter((item): item is Record<string, unknown> => !!item && typeof item === 'object' && !Array.isArray(item));
    }
  }
  if (typeof body.id === 'string' || typeof body.name === 'string') return [body];
  return [];
}
