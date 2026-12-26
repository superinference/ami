// Split from model-registry.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { lookupInstalledModelFact } from './model-facts';
import {
  formatModelFacts,
  formatPrice,
  getModelDisplayName,
  getModelFacts,
  resolveOverriddenModel,
  splitOneMillionSuffix,
} from './model-display-patterns';
import { MODEL_ALIASES, resolveModelAlias } from './model-registry-model-env-toggles';

export {
  formatModelFacts,
  getModelDisplayName,
  getModelFacts,
  resolveOverriddenModel,
  splitOneMillionSuffix,
} from './model-display-patterns';

/**
 * One-line, human-readable description for the /model picker: the model's catalog facts
 * (price, context window, reasoning). Undefined when the catalog does not list it.
 */
export function getModelDescription(modelId: string): string | undefined {
  return formatModelFacts(modelId);
}

/**
 * The MODEL-FACING description an agent reads when it picks a model for a sub-task: the
 * same catalog facts, spelled out so cost and capacity can be compared. Undefined when
 * the catalog does not list the model.
 */
export function getModelDescriptionForModel(modelId: string): string | undefined {
  const f = getModelFacts(modelId);
  if (!f) return undefined;
  const parts: string[] = [];
  if (f.input !== undefined && f.output !== undefined) parts.push(`Costs ${formatPrice(f.input)} input / ${formatPrice(f.output)} output per million tokens.`);
  if (f.context) parts.push(`Context window ${f.context.toLocaleString('en-US')} tokens.`);
  parts.push(f.reasoning ? 'Supports extended reasoning.' : 'No extended reasoning.');
  return parts.join(' ');
}

/**
 * Upgrade affordance when the catalog publishes a {@link ModelFact.successor} for
 * the pinned model.
 */
export function getNewerVersionHint(modelId: string): string | undefined {
  const resolved = (modelId ?? '').trim();
  const fact = lookupInstalledModelFact(resolved);
  const successor = fact?.successor?.trim();
  if (!successor || !lookupInstalledModelFact(successor)) return undefined;
  const name = getModelDisplayName(successor);
  return `Newer version available · switch to ${name} (${successor})`;
}

/**
 * Combined picker annotation for a model id: a friendly `displayName` (always a
 * usable string), an optional `description`, and an optional `upgrade` hint when a
 * newer version of the pinned model's family is available. Mirrors the reference's
 * ModelOption `{ label, description }` so a picker row can show a human label + a
 * sub-line (and an upgrade nudge) instead of a bare id.
 */
export function getModelMetadata(
  modelId: string,
  overrides?: Record<string, string>,
): { displayName: string; description?: string; upgrade?: string } {
  // Resolve a settings-override string (e.g. a Bedrock ARN) back to its canonical
  // id ONCE, so the description + upgrade hint also key off the clean id rather
  // than the opaque override the engine sends to the provider.
  const resolved = resolveOverriddenModel((modelId ?? '').trim(), overrides);
  return {
    displayName: getModelDisplayName(resolved),
    description: getModelDescription(resolved),
    upgrade: getNewerVersionHint(resolved),
  };
}

/** One selectable row in the agent/model-choice catalog. */
export interface AgentModelOption {
  /** The value a selection persists — a short family alias, or a custom full id. */
  value: string;
  /** Friendly display label ("Opus 4.6") for the row. */
  label: string;
  /** Optional one-line description shown under the label (human-facing). */
  description?: string;
  /** Optional longer, MODEL-FACING description (capability/cost guidance) an agent
   *  reads when it programmatically picks a model for a sub-task. Distinct from the
   *  human `description`. Mirrors the reference's ModelOption.descriptionForModel. */
  descriptionForModel?: string;
}

/**
 * Curated agent-model option catalog: one {value,label,description} row per
 * accepted family alias (the single {@link MODEL_ALIASES} set), with the human
 * copy resolved through {@link getModelDisplayName} / {@link getModelDescription}
 * (no parallel label table). When `currentModel` is a concrete id that is NOT one
 * of the alias values — a custom or pinned full model id — it is injected at the
 * HEAD of the list labeled "Current model (custom ID)", so an edit flow round-trips
 * that custom id instead of silently overwriting it with an alias. Mirrors the reference's
 * getAgentModelOptions + ModelSelector custom-id injection
 * (components/agents/ModelSelector.tsx:L21-L38). The SINGLE source of the agent
 * model-choice catalog — consumed by the config tool's model section so the model
 * sees the same alias set the picker offers (consolidation: replaces the inline
 * MODEL_ALIASES listing the config tool built by hand).
 */
export function getAgentModelOptions(currentModel?: string): AgentModelOption[] {
  const base: AgentModelOption[] = MODEL_ALIASES.map((alias) => {
    const canonical = resolveModelAlias(alias) ?? alias;
    const description = getModelDescription(canonical);
    const descriptionForModel = getModelDescriptionForModel(canonical);
    const row: AgentModelOption = { value: alias, label: getModelDisplayName(canonical) };
    if (description) row.description = description;
    // Attach the model-facing capability/cost blurb so a programmatic model choice
    // (the config tool's model section, which the agent reads) has guidance beyond
    // the raw id + human label.
    if (descriptionForModel) row.descriptionForModel = descriptionForModel;
    return row;
  });
  const current = (currentModel ?? '').trim();
  // A custom/pinned full id (not one of the alias values) rounds-trips as its own
  // head-of-list option so selecting it again preserves the exact id.
  if (current !== '' && !base.some(o => o.value === current)) {
    return [
      { value: current, label: getModelDisplayName(current), description: 'Current model (custom ID)' },
      ...base,
    ];
  }
  return base;
}

/**
 * Canonical display string for an agent / subagent model CHOICE, so every agent
 * surface (the `/agents` list + detail renderers, any model picker) formats a
 * stored `model` value the SAME way instead of printing the raw token. Mirrors
 * the reference's `getAgentModelDisplay` (utils/model/agent.ts:L124-L131): an absent
 * value is the inherit-by-default case ("Inherit from parent (default)"), the
 * explicit "inherit" sentinel is "Inherit from parent", and a concrete alias / id
 * is resolved through {@link resolveModelAlias} + {@link getModelDisplayName} to its
 * friendly name (falling back to the raw id when unrecognized). The SINGLE source
 * for rendering an agent's model choice — pairs with {@link getAgentModelOptions}
 * (the selectable catalog) so the picker and the display agree on wording.
 */
export function getAgentModelDisplay(model?: string | null): string {
  const raw = (model ?? '').trim();
  if (raw === '') return 'Inherit from parent (default)';
  if (raw.toLowerCase() === 'inherit') return 'Inherit from parent';
  const canonical = resolveModelAlias(raw) ?? raw;
  const display = getModelDisplayName(canonical);
  return display === '' ? raw : display;
}

/**
 * One row of the canonical {@link MODEL_OVERRIDES_AFFORDANCE} descriptor: the
 * settings key, the map shape, the config scopes that may declare it, whether the
 * override preserves capability resolution, and a human-readable description.
 */
export interface ModelOverridesAffordance {
  /** The settings.json key users set to declare overrides. */
  settingsKey: string;
  /** The value shape the key accepts (canonical model id → provider string). */
  valueShape: string;
  /** Config waterfall scopes that may declare the map (last-writer wins). */
  scopes: readonly string[];
  /** True: the CANONICAL id still drives every context-window / output-ceiling
   *  lookup — only the string SENT to the provider is overridden. */
  capabilityPreserving: boolean;
  /** One-paragraph human description of the affordance for the manifest. */
  description: string;
}

