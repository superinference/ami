// Runtime model facts. The numbers and flags are installed by the orchestration
// layer from the published catalog. This module holds no model table of its own.
export {
  catalogFactFromRow,
  capabilitiesFromCatalogRow,
  mapCatalogReasoningEffort,
} from './catalog-fact-from-row';
export type { CatalogRow } from './catalog-fact-from-row';
import type { ModelCapabilities } from './model-capabilities-get-context-window';

export interface ModelPriceTier {
  /** The step applies to a request whose prompt is larger than this. */
  aboveTokens: number;
  inputPerMillion?: number;
  outputPerMillion?: number;
  cacheReadPerMillion?: number;
  cacheWritePerMillion?: number;
}

export interface ModelFact {
  contextWindow?: number;
  maxOutputTokens?: number;
  capabilities?: ModelCapabilities;
  inputPerMillion?: number;
  outputPerMillion?: number;
  /** Published prompt-cache prices; absent when the catalog has none. */
  cacheReadPerMillion?: number;
  cacheWritePerMillion?: number;
  cacheWrite1hPerMillion?: number;
  /** Premium (priority) tier. */
  priorityInputPerMillion?: number;
  priorityOutputPerMillion?: number;
  /** Long-context price steps, ascending by `aboveTokens`. */
  priceTiers?: ModelPriceTier[];
  outputModalities?: string[];
  /** False for a row that resolves but is never offered (test and placeholder rows). */
  listed?: boolean;
  /** The `reasoning_effort` values the model accepts, lowest first, when published. */
  reasoningEffortLevels?: string[];
  /** The id as published, kept when it differs from the lower-cased lookup key. */
  publishedId?: string;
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
let knownModelMakers = new Set<string>();

/** The makers the catalog data names (catalog-model-maker installs them); see modelFactCandidateKeys. */
export function setKnownModelMakers(makers: Iterable<string>): void {
  knownModelMakers = new Set([...makers].map((m) => m.toLowerCase()));
  revision++;
}
let sessionProvider = '';

/** The {@link detectProvider} slug of the live session; scopes id lookups to that host. */
export function setCatalogSessionProvider(slug: string): void {
  sessionProvider = slug;
}

function addKey(out: string[], key: string): void {
  const normalized = key.trim().toLowerCase();
  if (normalized && !out.includes(normalized)) out.push(normalized);
}

/** How a host that publishes its own rows spells their keys. */
export interface CatalogHost {
  /** Key prefix of the host's rows; empty when only `litellm_provider` marks them. */
  prefix: string;
  /** Regex the id after the prefix must match to be offered. */
  match: string;
  /** `litellm_provider` values the rows must carry, when the prefix cannot say. */
  providers?: string[];
  /** Spelling of a maker's bare id on this host (`anthropic.<id>`). */
  aliasPrefix?: string;
}

/** The provider rules published next to the catalog rows. */
export interface CatalogRules {
  hosts: Record<string, CatalogHost>;
  open: readonly string[];
}

/** Which model to prefer is the host application's policy; it plugs in here. */
export interface ModelSelector {
  defaultModel(provider: string): string | undefined;
  aliasTarget(family: string): string | undefined;
}

let selector: ModelSelector | null = null;

/** Bumps whenever anything a lookup depends on is replaced, so a derived view can tell it is stale. */
let revision = 0;
export function catalogRevision(): number {
  return revision;
}

export function replaceModelSelector(next: ModelSelector | null): void {
  selector = next;
  revision++;
}

let rules: CatalogRules = { hosts: {}, open: [] };

export function replaceCatalogRules(next: Partial<CatalogRules>): void {
  rules = { hosts: next.hosts ?? {}, open: next.open ?? [] };
  revision++;
}

/** Keys the session's host publishes for `id`, before any other spelling. */
function hostKeys(id: string): string[] {
  const host = rules.hosts[sessionProvider];
  if (!host) return [];
  const out = host.prefix ? [`${host.prefix}${id}`] : [];
  if (host.aliasPrefix) out.push(`${host.aliasPrefix}${id}`);
  return out;
}

/** Ids to try, most specific first. No substring scan of the whole catalog. */
export function modelFactCandidateKeys(modelId: string): string[] {
  const out: string[] = [];
  const stripped = modelId.trim()
    .replace(/\[(?:1|2)m\]$/i, '')
    .replace(/[-_](?:1|2)m$/i, '');
  // Hosted providers publish their own rows: the session's host wins over a
  // same-named model published by someone else.
  for (const key of hostKeys(stripped)) addKey(out, key);
  for (const host of catalogLitellmProvidersForDetected(sessionProvider)) addKey(out, `${host}/${stripped}`);
  addKey(out, stripped);
  const parts = stripped.split('/').filter(Boolean);
  for (let i = 1; i < parts.length; i++) addKey(out, parts.slice(i).join('/'));
  const last = parts[parts.length - 1] ?? stripped;
  addKey(out, last);
  // Hosts that name models `[region.]<maker>.<model>` (Bedrock): also try the id after
  // each leading word segment. Later candidates only matter when earlier ones miss.
  // Only a maker the catalog data names (knownModelMakers) is stripped, with an optional
  // region before it: an arbitrary `word.` prefix never reaches another model's row.
  const forms = [last];
  const segs = last.split('.');
  const at = knownModelMakers.has(segs[0]!.toLowerCase()) ? 0 : segs.length > 2 && knownModelMakers.has(segs[1]!.toLowerCase()) ? 1 : -1;
  if (at >= 0 && segs.length > at + 1) forms.push(segs.slice(at + 1).join('.'));
  for (const form of forms) {
    addKey(out, form);
    const noVersion = form.replace(/-v\d+:\d+$/i, '');
    addKey(out, noVersion);
    addKey(out, noVersion.replace(/-\d{8}$/, ''));
    // Vertex pins a release as `<id>@<date>`.
    const [unpinned, pin] = noVersion.split('@');
    if (pin !== undefined) {
      addKey(out, `${unpinned}-${pin}`);
      addKey(out, unpinned!);
    }
    // Some hosts spell a version with a dot where the catalog uses a dash (`x-4.6` / `x-4-6`).
    addKey(out, noVersion.replace(/(\d)\.(\d)/g, '$1-$2'));
  }
  // A fine-tune (`ft:<base>:<org>:…`) takes its base model's facts.
  const tuned = /^ft:([^:]+):/i.exec(stripped);
  if (tuned) for (const key of modelFactCandidateKeys(tuned[1]!)) addKey(out, key);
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
  mergeInstalledModelFacts(facts);
}

/** Test seam — add or overwrite facts without clearing the installed catalog. */
export function mergeInstalledModelFacts(facts: Record<string, ModelFact>): void {
  revision++;
  for (const [key, fact] of Object.entries(facts)) {
    if (!fact || typeof fact !== 'object') continue;
    const published = key.trim();
    const lookup = published.toLowerCase();
    installed.set(lookup, lookup === published ? fact : { ...fact, publishedId: published });
  }
}

/** The published id of the catalog row `modelId` resolves to (as {@link lookupInstalledModelFact} finds it). */
export function resolveCatalogModelId(modelId: string): string | undefined {
  if (typeof modelId !== 'string' || !modelId.trim()) return undefined;
  const own = new Set(catalogLitellmProvidersForDetected(sessionProvider));
  const plain = modelId.trim().toLowerCase();
  for (const key of modelFactCandidateKeys(modelId)) {
    const fact = installed.get(key);
    if (!fact) continue;
    if (key !== plain && fact.provider && !own.has(fact.provider) && gatewayProviders().has(fact.provider)) continue;
    return fact.publishedId ?? key;
  }
  return undefined;
}

export function lookupInstalledModelFact(modelId: string): ModelFact | undefined {
  if (typeof modelId !== 'string' || !modelId.trim()) return undefined;
  const own = new Set(catalogLitellmProvidersForDetected(sessionProvider));
  const plain = modelId.trim().toLowerCase();
  for (const key of modelFactCandidateKeys(modelId)) {
    const fact = installed.get(key);
    if (!fact) continue;
    // A gateway's row for another maker's model (`openai/gpt-4o-mini` on OpenRouter) is not
    // that maker's own, unless the session is on that gateway or asked for it by name.
    if (key !== plain && fact.provider && !own.has(fact.provider) && gatewayProviders().has(fact.provider)) continue;
    return followAlias(key, fact, new Set());
  }
  return undefined;
}

function gatewayProviders(): Set<string> {
  return new Set(rules.open.flatMap((slug) => [...catalogLitellmProvidersForDetected(slug)]));
}

/** True when the id resolves to a row in the published catalog (including alias targets). */
export function isCatalogListedModel(modelId: string): boolean {
  return lookupInstalledModelFact(modelId) !== undefined;
}

/** The installed rows by lookup key, as installed (no alias following). Read-only. */
export function installedModelFactRows(): ReadonlyMap<string, ModelFact> {
  return installed;
}

/** Every catalog model id currently installed (sorted). */
export function installedCatalogModelIds(): string[] {
  return [...installed.keys()].sort();
}

/** Installed by common/ from the provider_bridge section of common's static sync config. */
let catalogProviderBridge: Record<string, readonly string[]> = {};

/** Replace AMI detectProvider slug → LiteLLM `litellm_provider` filter list. */
export function replaceCatalogProviderBridge(map: Record<string, readonly string[]>): void {
  catalogProviderBridge = { ...map };
  revision++;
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

const NON_CHAT_NAME = /(^|[-_/])audio([-_]|$)|(prompt|llama)-guard|content-safety/i;

/**
 * True when the model can drive a text turn. Image, speech, transcription,
 * realtime, embedding and video models cannot. A row without a mode is an alias.
 */
export function isChatModelFact(id: string, fact: ModelFact): boolean {
  if (fact.mode && fact.mode !== 'chat' && fact.mode !== 'responses') return false;
  const out = fact.outputModalities;
  if (out && (!out.includes('text') || out.includes('audio') || out.includes('video'))) return false;
  return !NON_CHAT_NAME.test(id);
}

/** A local server, or a provider with no published rows, serves ids nothing could list. */
export function acceptsUnlistedModels(provider: string): boolean {
  return rules.open.includes(provider) || catalogModelsForDetectedProvider(provider).length === 0;
}

/** Why a listed model cannot be selected for a session, or `null` when it can. */
export function nonChatModelReason(modelId: string): string | null {
  const fact = lookupInstalledModelFact(modelId);
  if (!fact || isChatModelFact(modelId, fact)) return null;
  const mode = fact.mode && fact.mode !== 'chat' ? fact.mode.replace(/_/g, ' ') : 'audio or video';
  return `Model "${modelId}" is a ${mode} model and cannot run a chat session.`;
}

/** The id the provider's API expects: a hosted row drops its `<provider>/` prefix. */
function wireId(key: string, fact: ModelFact): string {
  const prefix = `${fact.provider ?? ''}/`;
  return key.startsWith(prefix) ? (fact.publishedId ?? key).slice(prefix.length) : key;
}

/** Replaceable clock, so retirement filtering is testable. */
export const catalogClock = { today: (): string => new Date().toISOString().slice(0, 10) };

function retired(fact: ModelFact, today: string): boolean {
  return !!fact.deprecationDate && fact.deprecationDate < today;
}

/**
 * Chat model ids offered for a {@link detectProvider} slug. Custom/unknown
 * providers return the full catalog so a 3P gateway can still pick any listed model.
 */
export function catalogModelsForDetectedProvider(detectedProvider: string): string[] {
  const allowed = catalogProviderBridge[detectedProvider];
  const host = rules.hosts[detectedProvider];
  const match = host ? new RegExp(host.match, 'i') : undefined;
  const out = new Set<string>();
  const today = catalogClock.today();
  for (const [id, fact] of installed) {
    // Hidden and retired rows still resolve; they are just not offered.
    if (fact.listed === false || retired(fact, today) || !isChatModelFact(id, fact)) continue;
    if (host) {
      if (!id.startsWith(host.prefix) || (host.providers && !host.providers.includes(fact.provider ?? ''))) continue;
      const wire = (fact.publishedId ?? id).slice(host.prefix.length);
      if (match!.test(wire)) out.add(wire);
    } else if (!allowed) out.add(id);
    else if (allowed.includes(fact.provider ?? '')) out.add(wireId(id, fact));
  }
  return [...out].sort();
}

/** The id a host publishes for a maker's bare id (`anthropic.<id>`), if it does. */
export function hostSpelling(provider: string, id: string): string | undefined {
  const prefix = rules.hosts[provider]?.aliasPrefix;
  if (!prefix) return undefined;
  const key = `${prefix}${id}`.toLowerCase();
  const fact = installed.get(key);
  return fact ? fact.publishedId ?? key : undefined;
}

/** The fact a given provider's session would use for `id`, whatever is live now. */
export function lookupModelFactForProvider(provider: string, id: string): ModelFact | undefined {
  const previous = sessionProvider;
  sessionProvider = provider;
  try {
    return lookupInstalledModelFact(id);
  } finally {
    sessionProvider = previous;
  }
}

/** Installed by common/ from the bridge file's `_default_models`. */
let defaultModels: Record<string, readonly string[]> = {};

export function replaceCatalogDefaultModels(map: Record<string, readonly string[]>): void {
  defaultModels = { ...map };
  revision++;
}

export function catalogDefaultModelPreferences(provider: string): readonly string[] {
  return defaultModels[provider] ?? [];
}

/**
 * The model a session starts on when none was asked for. Without a plugged-in
 * policy: the first published preference the provider offers.
 */
export function defaultCatalogModel(provider: string): string | undefined {
  const chosen = selector?.defaultModel(provider);
  if (chosen) return chosen;
  const offered = catalogModelsForDetectedProvider(provider);
  const preferred = catalogDefaultModelPreferences(provider);
  // A provider with an open catalog takes ids that resolve but are not listed.
  const open = acceptsUnlistedModels(provider);
  const hit = preferred.find((id) => offered.includes(id) || (open && isCatalogListedModel(id)));
  // Never start on a model the provider does not offer while it offers others.
  return hit ?? offered[0] ?? preferred[0];
}

/** The model a family alias (`sonnet`, `opus`, `haiku`) names, per the policy. */
export function catalogAliasTarget(family: string): string | undefined {
  return selector?.aliasTarget(family);
}

/** Only reached when no catalog is installed at all. */
const BUILTIN_FALLBACK_MODEL = 'gpt-5.6-luna';

/** The model to start on for `provider`; for one that publishes none, OpenAI's default. */
export function startingModel(provider: string): string {
  return defaultCatalogModel(provider) ?? defaultCatalogModel('openai') ?? BUILTIN_FALLBACK_MODEL;
}
