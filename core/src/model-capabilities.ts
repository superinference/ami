import * as fs from 'fs';
import 'path';
import './token-format';
import './utils/string';
import { instanceScopedTempName } from './utils/runtime-namespace';
import { CONTEXT_WINDOWS, readAdvertisedContextWindow, readAdvertisedMaxOutputTokens } from './model-capabilities-get-context-window';
import type { ModelCapabilities, ThinkingLevel } from './model-capabilities-get-context-window';
import { isFirstPartyProvider, modelCapabilitiesCachePath, parseCacheFile, sameCacheModels, sortCacheEntries } from './model-capabilities-parse-claude-version';
import type { ModelCapabilityCacheEntry, ModelCapabilityCacheFile } from './model-capabilities-parse-claude-version';
import { isCatalogListedModel, lookupInstalledModelFact } from './model-facts';
import { BUDGET_MAP, DEFAULT_MAX_OUTPUT_TOKENS, MAX_OUTPUT_TOKENS_UPPER_LIMIT, MIN_FITTED_OUTPUT_TOKENS, OUTPUT_FIT_SAFETY_TOKENS, applyCapabilityOverrides, getProviderSamplingDefaults, lookupPricing } from './model-capabilities-get3-p-model-capability-override';
import type { MaxOutputTokenRange } from './model-capabilities-get3-p-model-capability-override';
export { DEFAULT_CONTEXT_WINDOW, REVIEW_EFFORT_LEVELS, SMALL_FAST_MODEL_ENV_VARS, THINKING_LEVELS, THINKING_LEVEL_DESCRIPTIONS, collectModelRecords, getContextWindow, getContextWindowOverride, getSmallFastModel, getThinkingLevelDescription, is1mContextDisabled, normalizeModelStringForAPI, readAdvertisedContextWindow, readAdvertisedMaxOutputTokens, resolveSkillModelOverride, supportsOneMillionContextBeta } from './model-capabilities-get-context-window';
export type { ModelCapabilities, ReviewEffortLevel, ThinkingLevel } from './model-capabilities-get-context-window';
export { MODEL_CAPABILITIES_CACHE_FILE, MODEL_CAPABILITY_OVERRIDES, discoveryToCacheEntries, huggingfaceRepoCandidates, huggingfaceRepoId, isFirstPartyProvider, modelCapabilitiesCacheDir, modelCapabilitiesCachePath, pickAdvertisedContextWindow, readHuggingFaceContextWindow } from './model-capabilities-parse-claude-version';
export type { ModelCapabilityCacheEntry, ModelCapabilityCacheFile, ModelCapabilityOverride } from './model-capabilities-parse-claude-version';
export { DEFAULT_MAX_OUTPUT_TOKENS, MAX_OUTPUT_TOKENS_UPPER_LIMIT, MIN_FITTED_OUTPUT_TOKENS, MIN_THINKING_BUDGET, OUTPUT_FIT_SAFETY_TOKENS, THINKING_HEADROOM_MARGIN, capThinkingBudget, clampEffortLevel, cycleThinkingLevel, get3PModelCapabilityOverride, getProviderSamplingDefaults, maxToolOutputChars, modelSupportsAdvisor, modelSupportsMaxEffort, modelSwitchNeedsCompaction, resolveMaxEffortLevel } from './model-capabilities-get3-p-model-capability-override';
export type { MaxOutputTokenRange } from './model-capabilities-get3-p-model-capability-override';
export { API_PROVIDER_CLASS, findThinkingTriggerPositions, getAvailableContextUpgrade, getModelDeprecationWarning, getModelSwitchWarning, hasUltrathinkKeyword, toApiProviderClass } from './model-capabilities-get-available-context-upgrade';
export type { ApiProviderClass, ContextUpgrade } from './model-capabilities-get-available-context-upgrade';

// ---------------------------------------------------------------------------
// Dynamic model capability registry — populated at runtime from /v1/models
// ---------------------------------------------------------------------------

const dynamicCapabilities = new Map<string, ModelCapabilities | null>();

/**
 * Max-output-token caps learned from a live `/models` payload, keyed by the
 * lowercased catalog model id. Populated by discoverFromModelList for listed
 * models only; cleared alongside
 * the dynamic capability registry.
 */
const dynamicOutputCaps = new Map<string, number>();

export function registerModelCapabilities(modelId: string, caps: ModelCapabilities | null): void {
  dynamicCapabilities.set(modelId.toLowerCase(), caps);
}

export function clearDynamicCapabilities(): void {
  dynamicCapabilities.clear();
  dynamicOutputCaps.clear();
  cacheReadMemo.clear();
  for (const key of Object.keys(CONTEXT_WINDOWS)) delete CONTEXT_WINDOWS[key];
}

export function discoverFromModelList(records: Record<string, unknown>[]): {
  registered: string[];
  contextWindows: Record<string, number>;
  outputCaps: Record<string, number>;
} {
  const registered: string[] = [];
  const contextWindows: Record<string, number> = {};
  const outputCaps: Record<string, number> = {};
  for (const record of records) {
    const id = String(record.id ?? record.name ?? '');
    if (!id) continue;
    if (!isCatalogListedModel(id)) continue;
    const window = readAdvertisedContextWindow(record);
    if (window !== undefined && lookupInstalledModelFact(id)?.contextWindow === undefined) {
      CONTEXT_WINDOWS[id] = window;
      contextWindows[id] = window;
    } else if (window !== undefined) {
      contextWindows[id] = lookupInstalledModelFact(id)?.contextWindow ?? window;
    }
    const outputCap = readAdvertisedMaxOutputTokens(record);
    if (outputCap !== undefined) {
      dynamicOutputCaps.set(id.toLowerCase(), outputCap);
      outputCaps[id] = outputCap;
    }
    if (!dynamicCapabilities.has(id.toLowerCase())) {
      // A live listing does not invent reasoning, vision, or effort. Those come
      // from the published catalog. Record the id so the caller knows it was seen.
      dynamicCapabilities.set(id.toLowerCase(), null);
      registered.push(id);
    }
  }
  return { registered, contextWindows, outputCaps };
}

/** Memoized reads, keyed by absolute cache-file path, so repeated warm calls in
 *  one process touch the disk once. Cleared by {@link clearDynamicCapabilities}. */
const cacheReadMemo = new Map<string, ModelCapabilityCacheFile | null>();

/**
 * Read the persisted capability cache from `dir`, or null when caching is off,
 * the file is absent, or its contents are unreadable/malformed. Memoized per
 * path for the process lifetime (a fresh read happens after a write or a
 * {@link clearDynamicCapabilities}).
 */
export function readModelCapabilitiesCache(dir: string | undefined): ModelCapabilityCacheFile | null {
  if (!dir) return null;
  const file = modelCapabilitiesCachePath(dir);
  if (cacheReadMemo.has(file)) return cacheReadMemo.get(file) ?? null;
  let parsed: ModelCapabilityCacheFile | null = null;
  try {
    parsed = parseCacheFile(JSON.parse(fs.readFileSync(file, 'utf8')));
  } catch {
    parsed = null;
  }
  cacheReadMemo.set(file, parsed);
  return parsed;
}

/**
 * Persist the given model windows/caps to the cache file in `dir`. No-op (returns
 * false) when caching is off. The list is sorted by id and the write is SKIPPED
 * when the model set is byte-identical to what is already on disk (only the
 * timestamp would change) — so an unchanged model list never churns the mtime.
 * Otherwise it is written atomically (temp file + rename) with owner-only perms
 * (dir 0700, file 0600). Returns true when a new file was written, false when the
 * write was skipped or failed. Invalidates the read memo on a successful write.
 */
export function writeModelCapabilitiesCache(
  dir: string | undefined,
  models: ModelCapabilityCacheEntry[],
  now: number = Date.now(),
): boolean {
  if (!dir) return false;
  const sorted = sortCacheEntries(models);
  const existing = readModelCapabilitiesCache(dir);
  if (existing && sameCacheModels(existing.models, sorted)) return false;
  const file = modelCapabilitiesCachePath(dir);
  const tmp = instanceScopedTempName(file);
  const payload: ModelCapabilityCacheFile = { models: sorted, timestamp: now };
  try {
    fs.mkdirSync(dir, { recursive: true, mode: 0o700 });
    fs.writeFileSync(tmp, JSON.stringify(payload), { mode: 0o600 });
    fs.renameSync(tmp, file);
    cacheReadMemo.set(file, payload);
    return true;
  } catch {
    try { fs.rmSync(tmp, { force: true }); } catch { /* best-effort cleanup */ }
    return false;
  }
}

/**
 * Seed the in-memory context-window / output-cap tables from the persisted cache
 * so a cold start (or an offline run whose /models fetch fails) is sized from the
 * last-known advertised windows instead of the 128k default. Returns the number
 * of models whose windows were warmed; 0 when caching is off or the cache is empty.
 */
export function warmModelCapabilitiesFromCache(dir: string | undefined): number {
  const cache = readModelCapabilitiesCache(dir);
  if (!cache) return 0;
  let warmed = 0;
  for (const entry of cache.models) {
    let touched = false;
    if (entry.contextWindow !== undefined) {
      CONTEXT_WINDOWS[entry.id] = entry.contextWindow;
      touched = true;
    }
    if (entry.maxOutputTokens !== undefined) {
      dynamicOutputCaps.set(entry.id.toLowerCase(), entry.maxOutputTokens);
      touched = true;
    }
    if (touched) warmed++;
  }
  return warmed;
}

/** Installed catalog fact, then a capability registered from a live listing. */
function detectModelCapabilities(modelId: string): ModelCapabilities | null {
  const installed = lookupInstalledModelFact(modelId)?.capabilities;
  if (installed) return installed;
  const dynamic = dynamicCapabilities.get(modelId.toLowerCase());
  if (dynamic !== undefined) return dynamic;
  return null;
}

export function getModelCapabilities(modelId: string): ModelCapabilities | null {
  if (typeof modelId !== 'string') return null;
  // The user env-var escape hatch (pinned 3rd-party/gateway models) takes
  // precedence over auto-detection so a misdetected custom id can be corrected.
  return applyCapabilityOverrides(modelId, detectModelCapabilities(modelId));
}

export function isReasoningModel(modelId: string): boolean {
  return getModelCapabilities(modelId)?.reasoning === true;
}

/**
 * Whether the given model can accept image input (published catalog flag only).
 */
export function modelSupportsVision(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  return getModelCapabilities(modelId)?.supportsVision === true;
}

/**
 * Whether the given model can accept native `document` (e.g. PDF) input (catalog only). */
export function modelSupportsDocuments(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  return getModelCapabilities(modelId)?.supportsDocuments === true;
}

/** A catalog or live `/models` completion cap, or undefined when none is known. */
function capabilityOutputCap(lowerId: string, modelId: string): number | undefined {
  const installed = lookupInstalledModelFact(modelId)?.maxOutputTokens;
  if (installed !== undefined && installed > 0) return Math.floor(installed);
  const registered = getModelCapabilities(modelId)?.maxOutputTokens;
  if (registered !== undefined && registered > 0) return registered;
  return dynamicOutputCaps.get(lowerId);
}

/**
 * The model's output-token budget as a {@link MaxOutputTokenRange} — the
 * conservative `default` sent by default and the hard `upperLimit` a caller may
 * escalate to. Uses catalog/discovery caps when present, else global defaults.
 */
export function getModelMaxOutputTokens(modelId: string): MaxOutputTokenRange {
  const lower = typeof modelId === 'string' ? modelId.toLowerCase() : '';
  const cap = capabilityOutputCap(lower, modelId);
  if (cap !== undefined && cap > 0) {
    return { default: Math.min(DEFAULT_MAX_OUTPUT_TOKENS, cap), upperLimit: cap };
  }
  return { default: DEFAULT_MAX_OUTPUT_TOKENS, upperLimit: MAX_OUTPUT_TOKENS_UPPER_LIMIT };
}

/**
 * The model's own max-output-token ceiling, or undefined when unknown (callers
 * then clamp only against the context window). Honors a dynamically-registered
 * catalog-installed cap first, then a cap learned from a live `/models` payload.
 */
export function getMaxOutputTokens(modelId: string): number | undefined {
  if (typeof modelId !== 'string' || !modelId) return undefined;
  return capabilityOutputCap(modelId.toLowerCase(), modelId);
}

/** True when the catalog row says this model is served by the responses endpoint. */
export function requiresResponsesAPI(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  return lookupInstalledModelFact(modelId)?.capabilities?.requiresResponsesApi === true
    || lookupInstalledModelFact(modelId)?.mode === 'responses';
}

/**
 * Largest completion budget that still fits beside the prompt.
 *
 * `requested` is the configured budget or an escalation step (64k / 128k /
 * 256k). Those steps are not clamped to the model, so a 32k window would
 * otherwise be asked for 256k output tokens.
 */
export function fitOutputTokens(
  requested: number,
  contextWindow: number,
  promptTokens: number,
  modelId?: string,
): number {
  let ask = Number.isFinite(requested) && requested > 0
    ? Math.floor(requested)
    : DEFAULT_MAX_OUTPUT_TOKENS;
  // Clamp against the model's own output ceiling first: a request that fits the
  // context window can still exceed the model's max-output cap (e.g. 8,192 for
  // claude-3-5-sonnet) and be rejected by the API.
  const outputCap = modelId ? getMaxOutputTokens(modelId) : undefined;
  if (outputCap !== undefined) ask = Math.min(ask, outputCap);
  if (!Number.isFinite(contextWindow) || contextWindow <= 0) return ask;
  const prompt = Number.isFinite(promptTokens) && promptTokens > 0 ? Math.floor(promptTokens) : 0;
  const cap = contextWindow - prompt - OUTPUT_FIT_SAFETY_TOKENS;
  if (cap < MIN_FITTED_OUTPUT_TOKENS) return MIN_FITTED_OUTPUT_TOKENS;
  return Math.min(ask, cap);
}

export function resolveThinkingBudget(level: ThinkingLevel, modelId?: string): number {
  const budget = BUDGET_MAP[level];
  if (budget > 0) return budget;
  if (level === 'max') {
    const caps = getModelCapabilities(modelId ?? '');
    const maxBudget = caps?.maxThinkingBudget ?? 128000;
    return Math.max(1024, maxBudget - 8192);
  }
  return 0;
}

/**
 * The thinking level a model runs at when the user asks for "auto" / the default
 * (no explicit level). Resolved PER MODEL from its detected
 * {@link ModelCapabilities} — a reasoning model yields its
 * `defaultThinkingLevel` (e.g. Gemini-flash defaults to `low`, the reference to
 * `medium`), while a non-reasoning model yields `off` because it cannot think.
 * This is the resolver behind the `/thinking auto` sentinel: it lets the UI show
 * "auto (currently <level>)" with the level that will actually be applied on the
 * active model. Mirrors the reference's per-model default-effort resolution
 * (commands/effort/effort.tsx `auto` state). An empty / unknown id → `off`.
 */
export function getDefaultThinkingLevel(modelId: string): ThinkingLevel {
  return getModelCapabilities(modelId)?.defaultThinkingLevel ?? 'off';
}

/**
 * Whether the model defaults to adaptive thinking and REJECTS a request to turn
 * reasoning off (`thinking: { type:'disabled' }`). Resolves from the model's
 * detected {@link ModelCapabilities} `alwaysOnThinking` flag (the 5.x the reference line);
 * an honored `thinking`/`effort` 3rd-party override that enables reasoning on a
 * pinned gateway model does NOT by itself make it always-on. Used by the provider
 * request builder to still send a thinking config on the `off` level for such a
 * model, and by UIs to avoid offering an `off` choice that the endpoint ignores.
 * An empty/unknown id is not always-on.
 */
export function modelAlwaysOnThinking(modelId: string): boolean {
  if (typeof modelId !== 'string' || !modelId) return false;
  return getModelCapabilities(modelId)?.alwaysOnThinking === true;
}

export function resolveTemperature(
  modelId: string,
  configTemperature: number | undefined,
  thinking: { enabled: boolean } | undefined,
): number | undefined {
  const caps = getModelCapabilities(modelId);
  // A catalog row that rejects sampling omits temperature even when thinking is off.
  if (caps?.temperatureMustBeUnset) return undefined;
  if (!thinking?.enabled) {
    if (configTemperature === undefined) {
      const defaults = getProviderSamplingDefaults(modelId);
      return defaults.temperature;
    }
    return configTemperature;
  }

  if (!caps) {
    if (configTemperature === undefined) {
      const defaults = getProviderSamplingDefaults(modelId);
      return defaults.temperature;
    }
    return configTemperature;
  }

  if (caps.requiresTemperatureOne) return undefined;
  return configTemperature;
}

/**
 * Per-model-family fallback suggestion when a selected model is unavailable on a
 * THIRD-PARTY (non-first-party) endpoint — e.g. a brand-new version a gateway has
 * not provisioned yet. Walks a version-downgrade chain to the previous shipped
 * version of the same family so the user gets a concrete "try this instead"
 * target. Returns `undefined` on a first-party endpoint (where the canonical API
 * always serves the current model, so no downgrade is warranted — see
 * {@link isFirstPartyProvider}) and for any id outside the known chain.
 *
 * Mirrors the reference's `get3PModelFallbackSuggestion` (services/api/errors.ts:
 * L936-L959): Opus 4.6→4.1, Sonnet 4.6→4.5, Sonnet 4.5→4. This is DISTINCT from
 * {@link getModelDeprecationWarning} / `suggestDeprecatedReplacement` (which map a
 * removed/old id UP to a newer successor); this maps a too-new id DOWN to the
 * last version a 3P host is likely to have. Read at call time so env toggles
 * take effect. Accepts `-`/`_` version separators.
 */
export function get3PModelFallbackSuggestion(
  modelId: string | null | undefined,
  env: NodeJS.ProcessEnv = process.env,
): string | undefined {
  if (typeof modelId !== 'string' || !modelId) return undefined;
  if (isFirstPartyProvider(env)) return undefined;
  // There is no static downgrade chain. A published successor, when one exists,
  // is a newer model and is reported by the deprecation warning instead.
  return undefined;
}

/**
 * Rough cost estimate for running a compaction summary on a model.
 *
 * Assumes compaction reads all `tokens` as input and produces ~10% as output
 * (the summary). Returns `{ inputCost: 0, outputCost: 0 }` for unknown models.
 */
export function estimateCompactionCost(
  modelId: string,
  tokens: number,
): { inputCost: number; outputCost: number } {
  const pricing = lookupPricing(modelId);
  if (!pricing) return { inputCost: 0, outputCost: 0 };
  const outputTokens = Math.ceil(tokens * 0.1);
  return {
    inputCost: tokens * pricing.input,
    outputCost: outputTokens * pricing.output,
  };
}
