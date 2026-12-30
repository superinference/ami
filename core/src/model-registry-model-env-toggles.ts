// Split from model-registry.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { startingModel } from './model-facts';
import type { ProviderConfig } from './types';
import { toApiProviderClass } from './model-capabilities';
import { resolveBedrockModelId, getBedrockInferenceProfiles, getBedrockRegionPrefix } from './bedrock';
import { LEGACY_MODEL_REMAP_OPT_OUT_ENV, detectProvider } from './model-registry-detect-provider';

export { replaceModelAliases, modelFamilyAliases, modelAliases, modelAliasFamily, cheapestAliasTarget, aliasTarget, modelShortKeys, normalizeAlias, isModelAlias, isModelShortKey, isModelFamilyAlias, resolveModelAlias } from './model-aliases';
export type { AliasExtra, ModelAlias } from './model-aliases';
import { aliasExtra, aliasTarget, modelShortKeys } from './model-aliases';

/**
 * Env-var knobs that steer model routing / legacy-id remap, surfaced in
 * `ami --introspect` (modelEnvToggles) so the feature manifest documents them —
 * the repo invariant that every new env-controlled capability is discoverable.
 * The SINGLE declaration of these toggles; the behavior lives in
 * {@link detectProvider} (routing) and {@link isLegacyModelRemapDisabled} /
 * {@link suggestDeprecatedReplacement} (remap opt-out).
 */
export const MODEL_ENV_TOGGLES = [
  {
    env: 'CLAUDE_CODE_USE_BEDROCK',
    affects: 'provider-routing',
    description: 'Use the amazon-bedrock provider because this variable says so, whatever credentials are found in the environment.',
  },
  {
    env: 'SUPERINFERENCE_USE_BEDROCK',
    affects: 'provider-routing',
    description: "AMI-convention alias of CLAUDE_CODE_USE_BEDROCK; either selects the amazon-bedrock provider.",
  },
  {
    env: 'CLAUDE_CODE_USE_FOUNDRY',
    affects: 'provider-routing',
    description: 'Use the Azure / Microsoft Foundry endpoint (the azure-openai provider) because this variable says so, whatever credentials are found in the environment.',
  },
  {
    env: 'SUPERINFERENCE_USE_FOUNDRY',
    affects: 'provider-routing',
    description: 'AMI-convention alias of CLAUDE_CODE_USE_FOUNDRY; either selects the azure-openai (Foundry) provider.',
  },
  {
    env: LEGACY_MODEL_REMAP_OPT_OUT_ENV,
    affects: 'model-remap',
    description: 'Keep a retired model as configured instead of replacing it with its successor: no settings change at startup and no "did you mean" suggestion from /model.',
  },
] as const;

/**
 * Request shape for {@link getRuntimeMainLoopModel} (parity: the reference's
 * `getRuntimeMainLoopModel({ permissionMode, mainLoopModel, exceeds200kTokens })`,
 * utils/model/agent.ts:L80-88).
 */
export interface RuntimeMainLoopModelRequest {
  /** The active permission mode (`plan` runs a deferred alias on its own family). */
  permissionMode?: string;
  /** The configured main-loop model id/alias to re-resolve at runtime. */
  mainLoopModel: string | undefined;
}

/**
 * Re-resolve a main-loop / inherited model the same way the running main loop would
 * at spawn time, instead of copying the configured string verbatim. An alias the
 * catalog marks as deferred (an `_alias_extras` entry with `outside_plan`) runs on its
 * own family while the agent plans and on the `outside_plan` family while it executes.
 * Every concrete model id, and every other alias, passes through unchanged, so a
 * subagent that INHERITS the parent model gets mode-conditional switching at spawn
 * without ever downgrading an explicitly-pinned model.
 */
export function getRuntimeMainLoopModel(req: RuntimeMainLoopModelRequest): string | undefined {
  const { permissionMode, mainLoopModel } = req;
  if (!mainLoopModel) return mainLoopModel;
  const extra = aliasExtra(mainLoopModel);
  // An alias with an outside-plan family (catalog data) is deferred: its own family
  // while planning, the other one while executing.
  if (extra?.outsidePlan) return aliasTarget(permissionMode === 'plan' ? extra.family : extra.outsidePlan);
  return mainLoopModel;
}

// ---------------------------------------------------------------------------
// Provider-aware default subagent model — the fast family default a brand-new
// subagent/teammate runs on when NO model is resolvable from any higher-priority
// source. Mirrors the reference's provider-aware getHardcodedTeammateModelFallback
// (utils/swarm/teammateModel.ts): a teammate the user never configured still gets
// a concrete, PROVIDER-CORRECT model id (Bedrock/Vertex/Foundry), never an empty
// string. AMI keeps ONE central send-path remap (provider.ts → resolveBedrockModelId)
// instead of the reference's N hardcoded per-provider config tables, so the per-provider
// mapping here REUSES that same canonical Bedrock resolver — no parallel id table.
// ---------------------------------------------------------------------------

/**
 * Map a canonical first-party model id to the concrete id to INVOKE for the
 * provider that `config` detects. For Amazon Bedrock the id is resolved against
 * the account's declared inference profiles / cross-region prefix via the SINGLE
 * canonical {@link resolveBedrockModelId} — the exact resolver the provider
 * send-path (provider.ts) already uses, so a selected id lands on a provisioned
 * region-scoped profile with no parallel per-provider id table. Vertex / Foundry /
 * first-party send the canonical id unchanged (AMI's one-central-remap design).
 */
export function toProviderModelId(
  canonicalId: string,
  config: ProviderConfig,
  bedrockProfiles?: string[],
): string {
  if (toApiProviderClass(detectProvider(config)) === 'bedrock') {
    return resolveBedrockModelId(canonicalId, bedrockProfiles ?? getBedrockInferenceProfiles());
  }
  return canonicalId;
}

/**
 * Provider-aware default subagent model: the model the catalog starts the detected
 * provider on (its cheapest current tier), resolved to the concrete id to invoke there.
 * The final fallback when a subagent has no model configured anywhere (no per-call
 * `model`, no agent-definition model, no SUPERINFERENCE_SUBAGENT_MODEL override, and
 * no inheritable parent model), so a run always gets a model its provider serves.
 */
export function getDefaultSubagentModel(config: ProviderConfig): string {
  return toProviderModelId(startingModel(detectProvider(config)), config);
}

/**
 * One row of the per-provider model-string table: a logical short key, its
 * canonical first-party model id, and the concrete wire id to SEND on the active
 * provider.
 */
export interface ProviderModelString {
  /** Logical, typeable short key (e.g. `opus46`) — stable across providers. */
  key: string;
  /** The canonical first-party model id the key resolves to (`claude-opus-4-6`). */
  firstParty: string;
  /** The provider-specific wire id to invoke on the detected provider (e.g. a
   *  Bedrock region-scoped inference profile), or the canonical id unchanged for a
   *  first-party / Vertex / Foundry endpoint. */
  wireId: string;
}

/**
 * Per-provider canonical model-id table: for every logical short key in
 * {@link modelShortKeys}, the canonical first-party id AND the concrete wire id
 * to invoke on the provider `config` detects. Mirrors the reference's
 * ALL_MODEL_CONFIGS / getBuiltinModelStrings(provider) — one logical ModelKey
 * mapped to a provider-specific id string — so the same logical model (`opus46`)
 * resolves to the right per-provider id without the user retyping it when they
 * switch providers.
 *
 * AMI realizes this through its SINGLE central send-path remap rather than N
 * hardcoded per-provider id tables: `wireId` is produced by the one canonical
 * {@link toProviderModelId} (which routes Bedrock ids through
 * {@link resolveBedrockModelId} against the account's inference profiles / region
 * prefix, and passes first-party / Vertex / Foundry ids through unchanged). No
 * parallel per-provider id table is introduced — this is the aggregated VIEW of the
 * existing resolution across every logical key, surfaced for selection UIs and
 * `ami --introspect`.
 */
/**
 * Build the per-provider model-string rows for `config` from the supplied Bedrock
 * inference-profile list (used verbatim when the detected provider is Bedrock; the
 * canonical first-party id passes through unchanged otherwise, via the single
 * {@link toProviderModelId} remap — no parallel per-provider id table). Factored so
 * the synchronous {@link getBuiltinModelStrings} view and the async
 * {@link ensureModelStringsInitialized} barrier produce byte-identical rows from the
 * SAME mapping — the barrier simply sources the profile list from an awaited (and
 * cacheable) resolver instead of a point-in-time env read.
 */
export function buildModelStrings(config: ProviderConfig, bedrockProfiles: string[]): ProviderModelString[] {
  return Object.entries(modelShortKeys()).map(([key, firstParty]) => ({
    key,
    firstParty,
    wireId: toProviderModelId(firstParty, config, bedrockProfiles),
  }));
}

// ---------------------------------------------------------------------------
// Model-string initialization barrier — parity with the reference's
// ensureModelStringsInitialized / getModelStrings pair (utils/model/modelStrings.ts
// L136-L166). Building a model-option list for a Bedrock account should reflect the
// region-scoped inference-profile strings rather than interim defaults; the reference awaits
// its profile fetch before generating options. AMI sources Bedrock profiles through
// the single canonical resolver (bedrock.ts getBedrockInferenceProfiles) behind an
// injectable async seam, caches the resolved snapshot ONCE per provider+region+
// profile signature (sequential-guarded so a concurrent burst shares one resolution),
// and serves subsequent builds from that snapshot. getBuiltinModelStrings returns the
// cached snapshot when initialized and otherwise computes the interim default inline
// (mirrors the reference's getModelStrings falling through to built-in strings while the
// fetch is pending). The SINGLE model-string init path — no parallel state module.
// ---------------------------------------------------------------------------

/**
 * Injectable async source of the account's Bedrock inference-profile ids, awaited by
 * {@link ensureModelStringsInitialized} before building the Bedrock model-string
 * snapshot. Defaults to the synchronous env-backed {@link getBedrockInferenceProfiles}
 * (AMI's one-central-remap design keeps profiles in the environment), wrapped in a
 * resolved promise so the barrier's await is uniform. A test — or a future live
 * profile fetch — can replace it to make the Bedrock readiness await observable.
 */
export const modelStringsInitHooks: { resolveBedrockProfiles: () => Promise<string[]> } = {
  resolveBedrockProfiles: async () => getBedrockInferenceProfiles(),
};

/** Signature keying a cached model-string snapshot: provider + region + profiles. */
export function modelStringsSignature(config: ProviderConfig): string {
  return [
    detectProvider(config),
    getBedrockRegionPrefix() ?? '',
    getBedrockInferenceProfiles().join(','),
  ].join(':::');
}

// ---------------------------------------------------------------------------
// Human-readable model metadata — friendly display names + one-line
// descriptions for the /model picker and status line. Mirrors the reference's
// getPublicModelDisplayName (utils/model/model.ts:L344-L415) + the per-option
// label/description copy in utils/model/modelOptions.ts (L96-L209, L431-L459).
// AMI resolves these from the RAW provider model id with pattern matching (no
// provider-specific model-string table) so a dated snapshot
// ("claude-sonnet-4-5-20251022"), a gateway-prefixed id
// ("openrouter/anthropic/claude-sonnet-4.6"), the `[1m]` long-context suffix, or
// a bare family id all resolve to the SAME friendly label. Unknown ids fall back
// to the raw id itself — the reference's renderModelName default branch (a marketing
// label for a raw model id that is always a usable string).
// ---------------------------------------------------------------------------


