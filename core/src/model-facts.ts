// Runtime model facts. The numbers and flags are installed by the orchestration
// layer from the published catalog. This module holds no model table of its own.
export {
  catalogFactFromRow,
  capabilitiesFromCatalogRow,
  mapCatalogReasoningEffort,
} from './catalog-fact-from-row';
export type { CatalogRow } from './catalog-fact-from-row';
import type { ModelCapabilities } from './model-capabilities-get-context-window';

export interface ModelFact {
  contextWindow?: number;
  maxOutputTokens?: number;
  capabilities?: ModelCapabilities;
  inputPerMillion?: number;
  outputPerMillion?: number;
  deprecationDate?: string;
  successor?: string;
  aliasOf?: string;
  mode?: string;
  /** LiteLLM `supported_endpoints` paths for this model (e.g. `/v1/chat/completions`). */
  supportedEndpoints?: string[];
  /** Catalog provider name. Selects the request shape, not a capability guess. */
  provider?: string;
}

const installed = new Map<string, ModelFact>();

function addKey(out: string[], key: string): void {
  const normalized = key.trim().toLowerCase();
  if (normalized && !out.includes(normalized)) out.push(normalized);
}

/** Ids to try, most specific first. No substring scan of the whole catalog. */
export function modelFactCandidateKeys(modelId: string): string[] {
  const out: string[] = [];
  const stripped = modelId.trim()
    .replace(/\[(?:1|2)m\]$/i, '')
    .replace(/[-_](?:1|2)m$/i, '');
  addKey(out, stripped);
  const parts = stripped.split('/').filter(Boolean);
  for (let i = 1; i < parts.length; i++) addKey(out, parts.slice(i).join('/'));
  const last = parts[parts.length - 1] ?? stripped;
  addKey(out, last);
  const deprefixed = /^[a-z]{2}\.anthropic\./i.test(last)
    ? last.replace(/^[a-z]{2}\.anthropic\./i, '')
    : last.replace(/^anthropic\./i, '');
  addKey(out, deprefixed);
  const noVersion = deprefixed.replace(/-v\d+:\d+$/i, '');
  addKey(out, noVersion);
  addKey(out, noVersion.replace(/-\d{8}$/, ''));
  return out;
}

function followAlias(key: string, fact: ModelFact, seen: Set<string>): ModelFact {
  if (seen.has(key)) return fact;
  seen.add(key);
  const alias = fact.aliasOf?.trim().toLowerCase() ?? '';
  if (!alias || alias === key) return fact;
  const target = installed.get(alias);
  if (!target) return fact;
  return followAlias(alias, target, seen);
}

/** Replace the installed catalog. Pass an empty object to clear it. */
export function replaceInstalledModelFacts(facts: Record<string, ModelFact>): void {
  installed.clear();
  for (const [key, fact] of Object.entries(facts)) {
    if (!fact || typeof fact !== 'object') continue;
    installed.set(key.trim().toLowerCase(), fact);
  }
}

/** Test seam — add or overwrite facts without clearing the installed catalog. */
export function mergeInstalledModelFacts(facts: Record<string, ModelFact>): void {
  for (const [key, fact] of Object.entries(facts)) {
    if (!fact || typeof fact !== 'object') continue;
    installed.set(key.trim().toLowerCase(), fact);
  }
}

export function lookupInstalledModelFact(modelId: string): ModelFact | undefined {
  if (typeof modelId !== 'string' || !modelId.trim()) return undefined;
  for (const key of modelFactCandidateKeys(modelId)) {
    const fact = installed.get(key);
    if (fact) return followAlias(key, fact, new Set());
  }
  return undefined;
}

/** True when the id resolves to a row in the published catalog (including alias targets). */
export function isCatalogListedModel(modelId: string): boolean {
  return lookupInstalledModelFact(modelId) !== undefined;
}

/** Every catalog model id currently installed (sorted). */
export function installedCatalogModelIds(): string[] {
  return [...installed.keys()].sort();
}

/** Catalog rows grouped by `litellm_provider`. */
export function catalogProvidersGrouped(): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const [id, fact] of installed) {
    const provider = fact.provider ?? 'unknown';
    (out[provider] ??= []).push(id);
  }
  for (const key of Object.keys(out)) out[key].sort();
  return out;
}

/** Installed by common/ from common/data/ami-litellm-provider-bridge.json. */
let catalogProviderBridge: Record<string, readonly string[]> = {};

/** Replace AMI detectProvider slug → LiteLLM `litellm_provider` filter list. */
export function replaceCatalogProviderBridge(map: Record<string, readonly string[]>): void {
  catalogProviderBridge = { ...map };
}

export function catalogLitellmProvidersForDetected(slug: string): readonly string[] {
  return catalogProviderBridge[slug] ?? [];
}

export interface LitellmProviderMeta {
  displayName?: string;
  docsUrl?: string;
  chatCompletions?: boolean;
  responses?: boolean;
}

let litellmProviderMeta: Record<string, LitellmProviderMeta> = {};

export function replaceLitellmProviderMeta(map: Record<string, LitellmProviderMeta>): void {
  litellmProviderMeta = { ...map };
}

export function lookupLitellmProviderMeta(slug: string): LitellmProviderMeta | undefined {
  if (!slug) return undefined;
  return litellmProviderMeta[slug];
}

/**
 * Catalog model ids offered for a {@link detectProvider} slug. Custom/unknown
 * providers return the full catalog so a 3P gateway can still pick any listed model.
 */
export function catalogModelsForDetectedProvider(detectedProvider: string): string[] {
  const allowed = catalogProviderBridge[detectedProvider];
  if (!allowed || allowed.length === 0) return installedCatalogModelIds();
  const out: string[] = [];
  for (const [id, fact] of installed) {
    const p = fact.provider ?? '';
    if (allowed.includes(p)) out.push(id);
  }
  return out.sort();
}
