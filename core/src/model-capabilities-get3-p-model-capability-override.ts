// Split from model-capabilities.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { THINKING_LEVELS, getContextWindow } from './model-capabilities-get-context-window';
import type { ModelCapabilities, ThinkingLevel } from './model-capabilities-get-context-window';
import { lookupInstalledModelFact } from './model-facts';
import { CAPABILITY_OVERRIDE_TIERS, isFirstPartyProvider } from './model-capabilities-parse-claude-version';
import type { ModelCapabilityOverride } from './model-capabilities-parse-claude-version';

/**
 * Whether a capability override is declared for `modelId` via the pinned-tier env
 * vars, as an explicit boolean, or `undefined` when no override applies (so the
 * caller falls through to auto-detection). This is the escape hatch for
 * gateway/proxy setups where a custom model id matches no built-in pattern table
 * and auto-detection guesses wrong: pin the id to a tier
 * (`ANTHROPIC_DEFAULT_{OPUS,SONNET,HAIKU}_MODEL`) and declare its capabilities in
 * the parallel `*_SUPPORTED_CAPABILITIES` list (comma-separated, case-insensitive).
 *
 * Precisely mirrors the reference's `get3PModelCapabilityOverride`
 * (utils/model/modelSupportOverrides.ts:L30-L50):
 *  - ignored entirely on a first-party endpoint ({@link isFirstPartyProvider});
 *  - a tier with no pin OR an unset capability list is skipped (→ `undefined`);
 *  - an EMPTY capability list (`''`) is "supports nothing" → `false` (distinct from unset);
 *  - tiers are tried opus→sonnet→haiku; the model id is matched case-insensitively.
 * Read at call time (no memoization) so tests/processes can toggle the env.
 */
export function get3PModelCapabilityOverride(
  modelId: string,
  capability: ModelCapabilityOverride,
  env: NodeJS.ProcessEnv = process.env,
): boolean | undefined {
  if (typeof modelId !== 'string' || !modelId) return undefined;
  if (isFirstPartyProvider(env)) return undefined;
  const lower = modelId.toLowerCase();
  for (const tier of CAPABILITY_OVERRIDE_TIERS) {
    const pinned = env[tier.modelEnvVar];
    const capabilities = env[tier.capabilitiesEnvVar];
    if (!pinned || capabilities === undefined) continue;
    if (lower !== pinned.toLowerCase()) continue;
    return capabilities
      .toLowerCase()
      .split(',')
      .map(s => s.trim())
      .includes(capability);
  }
  return undefined;
}

/**
 * Apply any user-declared capability override (see {@link get3PModelCapabilityOverride})
 * on top of auto-detected capabilities. When the active model is pinned to a tier,
 * the declared list is authoritative: `effort`/`thinking`/`adaptive_thinking` tokens
 * turn the matching capability on, their absence turns it off — correcting a
 * misdetected gateway model in either direction. Returns `base` unchanged when no
 * override applies to this model.
 */
export function applyCapabilityOverrides(
  modelId: string,
  base: ModelCapabilities | null,
): ModelCapabilities | null {
  const effort = get3PModelCapabilityOverride(modelId, 'effort');
  // No pinned-tier match for this model → fall through to auto-detection untouched.
  // (A matched tier always resolves every token to a concrete boolean, so an
  // `undefined` here means "no override applies", never "token absent from list".)
  if (effort === undefined) return base;
  const thinking = get3PModelCapabilityOverride(modelId, 'thinking') === true;
  const adaptive = get3PModelCapabilityOverride(modelId, 'adaptive_thinking') === true;
  if (!effort && !thinking && !adaptive) return null; // declared to support nothing
  const result: ModelCapabilities = base
    ? { ...base }
    : {
        reasoning: true,
        defaultThinkingLevel: 'medium',
        supportsAdaptiveThinking: false,
        requiresTemperatureOne: false,
        temperatureMustBeUnset: false,
        maxThinkingBudget: 128000,
      };
  result.reasoning = true;
  result.supportsAdaptiveThinking = adaptive;
  return result;
}

export const BUDGET_MAP: Record<ThinkingLevel, number> = {
  off: 0,
  low: 4096,
  medium: 10240,
  high: 32768,
  max: 0,
};

/** Completion budget used when the caller omits maxTokens. */
export const DEFAULT_MAX_OUTPUT_TOKENS = 32_768;

/**
 * Global fallback output-token ceiling for a recognized-but-untabled the reference
 * model (the reference's MAX_OUTPUT_TOKENS_UPPER_LIMIT, utils/context.ts). Used only as
 * the `upperLimit` fallback in {@link getModelMaxOutputTokens}; it is NOT a cap
 * for unknown/non-Claude models (those still return undefined from
 * {@link getMaxOutputTokens} so no clamp is applied).
 */
export const MAX_OUTPUT_TOKENS_UPPER_LIMIT = 64_000;

/** A model's output-token budget split: the conservative default sent by
 *  default, and the hard ceiling a caller may escalate to. Mirrors the reference's
 *  `getModelMaxOutputTokens(): { default, upperLimit }` (utils/context.ts) and
 *  the AntModel `defaultMaxTokens` / `upperMaxTokensLimit` knobs. */
export interface MaxOutputTokenRange {
  /** Completion budget sent when the caller omits an explicit maxTokens. */
  default: number;
  /** Hard ceiling the budget may be raised to (and the API-rejection cap). */
  upperLimit: number;
}

/**
 * Tokens held back so the prompt and the completion do not land on the
 * same last token of the window.
 */
export const OUTPUT_FIT_SAFETY_TOKENS = 1_024;

/** Smallest completion we will still request when the window is nearly full. */
export const MIN_FITTED_OUTPUT_TOKENS = 256;

/** Slack subtracted before a reduced thinking budget is accepted. */
export const THINKING_HEADROOM_MARGIN = 4_096;

/** Smallest thinking budget worth sending. Below this, thinking is turned off. */
export const MIN_THINKING_BUDGET = 1_024;

/**
 * Shrink a thinking budget so prompt + thinking + output stays under the window.
 * Returns the request unchanged when it already fits. Returns 0 when even
 * the 1024 floor would overflow — callers should disable thinking in that case.
 */
export function capThinkingBudget(
  requestedBudget: number,
  contextWindow: number,
  promptTokens: number,
  outputTokens: number,
): number {
  if (!Number.isFinite(requestedBudget) || requestedBudget <= 0) return 0;
  if (!Number.isFinite(contextWindow) || contextWindow <= 0) return Math.floor(requestedBudget);
  const prompt = Number.isFinite(promptTokens) ? Math.max(0, Math.floor(promptTokens)) : 0;
  const output = Number.isFinite(outputTokens) ? Math.max(0, Math.floor(outputTokens)) : 0;
  const headroom = contextWindow - prompt - output;
  // Keep the same safety margin fitOutputTokens reserved. Thinking must
  // not spend it, or prompt + output + thinking lands on the window edge.
  const usable = headroom - OUTPUT_FIT_SAFETY_TOKENS;
  if (usable >= requestedBudget) return Math.floor(requestedBudget);
  const withMargin = Math.floor(usable) - THINKING_HEADROOM_MARGIN;
  if (withMargin >= MIN_THINKING_BUDGET) return withMargin;
  if (usable >= MIN_THINKING_BUDGET) return MIN_THINKING_BUDGET;
  return 0;
}

/**
 * Character cap for one tool result.
 *
 * Message estimates use chars/4 and then a 4/3 pad, which is chars/3.
 * 85% of the token budget is the detached compact trigger, so a single
 * result that stays under this cap cannot fill the window by itself.
 */
export function maxToolOutputChars(tokenBudget: number): number {
  if (!Number.isFinite(tokenBudget) || tokenBudget <= 0) return 8_000;
  const tokenRoom = Math.floor(tokenBudget * 0.85);
  return Math.max(8_000, tokenRoom * 3);
}

export const EFFORT_RANK: Record<ThinkingLevel, number> = {
  off: 0, low: 1, medium: 2, high: 3, max: 4,
};

export function clampEffortLevel(requested: ThinkingLevel, maxLevel: ThinkingLevel | undefined): ThinkingLevel {
  if (!maxLevel || !(maxLevel in EFFORT_RANK)) return requested;
  if (EFFORT_RANK[requested] <= EFFORT_RANK[maxLevel]) return requested;
  return maxLevel;
}

/**
 * Step a thinking level one rung in `direction` (+1 up, -1 down) with wraparound,
 * so an interactive cycle (`/thinking up`/`down`, a keybinding) never lands
 * out of range. When `includeMax` is false the top `max` rung is skipped — used
 * where a model does not accept the `max` effort tier so cycling clamps to `high`
 * instead of offering an unusable level. Mirrors the reference's ModelPicker effort
 * cycling with wraparound + clamp-to-high (components/ModelPicker.tsx). An
 * unrecognized `current` is treated as the first rung (`off`).
 */
export function cycleThinkingLevel(
  current: ThinkingLevel,
  direction: 1 | -1,
  includeMax = true,
): ThinkingLevel {
  const scale = (includeMax ? THINKING_LEVELS : THINKING_LEVELS.filter(l => l !== 'max')) as readonly ThinkingLevel[];
  const idx = scale.indexOf(current);
  // An unknown current (or a 'max' excluded by includeMax=false) starts the walk
  // from the first rung so direction still produces a valid in-range level.
  const base = idx === -1 ? 0 : idx;
  const next = (base + direction + scale.length) % scale.length;
  return scale[next];
}

/**
 * Whether the model accepts the top `max` reasoning-effort tier.
 * A pinned-tier override wins. Otherwise the published catalog flag decides.
 * An empty id supports nothing.
 */
export function modelSupportsMaxEffort(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  const override = get3PModelCapabilityOverride(modelId, 'max_effort');
  if (override !== undefined) return override;
  return lookupInstalledModelFact(modelId)?.capabilities?.supportsMaxReasoningEffort === true;
}

/**
 * Whether the model can drive a secondary advisor. The published catalog sets
 * the flag. There is no family/version guess.
 */
export function modelSupportsAdvisor(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  return lookupInstalledModelFact(modelId)?.capabilities?.supportsAdvisor === true;
}

export function resolveMaxEffortLevel(level: ThinkingLevel, modelId: string): ThinkingLevel {
  if (level === 'max' && !modelSupportsMaxEffort(modelId)) return 'high';
  return level;
}

/** No prefix heuristics — sampling comes from the catalog row or explicit user config. */
export function getProviderSamplingDefaults(_modelId: string): { temperature?: number; topP?: number; topK?: number } {
  return {};
}

// ---------------------------------------------------------------------------
// Model switch safety
// ---------------------------------------------------------------------------

export function lookupPricing(modelId: string): { input: number; output: number } | null {
  if (typeof modelId !== 'string' || !modelId) return null;
  const fact = lookupInstalledModelFact(modelId);
  if (fact?.inputPerMillion === undefined || fact.outputPerMillion === undefined) return null;
  return { input: fact.inputPerMillion / 1_000_000, output: fact.outputPerMillion / 1_000_000 };
}

export function modelSwitchNeedsCompaction(
  currentModel: string,
  targetModel: string,
  currentTokens: number,
): boolean {
  const targetWindow = getContextWindow(targetModel);
  return currentTokens > targetWindow * 0.9;
}
