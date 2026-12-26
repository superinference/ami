// One way to install a published catalog snapshot, shared by every loader.
import { replaceCacheBreakExcludedFamilies } from './cost-tracker-cache-diag-request';
import { replaceModelAliases, type AliasExtra } from './model-registry-model-env-toggles';
import { replaceCompactDropWords, replaceModelDisplayWords } from './model-display-patterns';
import { catalogFactFromRow } from './catalog-fact-from-row';
import type { CatalogRow } from './catalog-fact-from-row';
import {
  replaceCatalogDefaultModels,
  replaceCatalogProviderBridge,
  replaceCatalogRules,
  replaceInstalledModelFacts,
  replaceLitellmProviderMeta,
} from './model-facts';
import type { LitellmProviderMeta, ModelFact } from './model-facts';
import { replaceCatalogModelMakers } from './catalog-model-maker';

/** Install the model rows. */
export function installCatalogRows(rows: Record<string, unknown>): void {
  const facts: Record<string, ModelFact> = {};
  for (const [key, value] of Object.entries(rows)) {
    if (!value || typeof value !== 'object' || Array.isArray(value)) continue;
    facts[key] = catalogFactFromRow(value as CatalogRow);
  }
  replaceInstalledModelFacts(facts);
}

/** A `{ key: string }` rule section, without its `_`-prefixed notes; `{}` when malformed. */
function stringMap(section: unknown): Record<string, string> {
  if (!section || typeof section !== 'object' || Array.isArray(section)) return {};
  return Object.fromEntries(Object.entries(section).filter(([k, v]) => !k.startsWith('_') && typeof v === 'string')) as Record<string, string>;
}

/** A list section's string entries; anything else is dropped. */
function stringList(section: unknown): string[] {
  return Array.isArray(section) ? section.filter((v): v is string => typeof v === 'string') : [];
}

/** Install the provider bridge file: family lists plus its `_` rule sections. */
export function installProviderBridge(bridge: Record<string, unknown>): void {
  const families: Record<string, string[]> = {};
  for (const [key, value] of Object.entries(bridge)) {
    if (!key.startsWith('_') && Array.isArray(value)) families[key] = value as string[];
  }
  replaceCatalogProviderBridge(families);
  replaceCatalogDefaultModels((bridge._default_models ?? {}) as Record<string, string[]>);
  replaceCatalogRules({
    hosts: bridge._hosts as never,
    open: bridge._open as never,
  });
  replaceCatalogModelMakers(
    stringMap(bridge._model_makers),
    Array.isArray(bridge._maker_in_id) ? (bridge._maker_in_id as unknown[]).filter((v): v is string => typeof v === 'string') : [],
    stringMap(bridge._maker_orgs),
  );
  replaceModelDisplayWords(stringMap(bridge._display_words));
  replaceCompactDropWords(stringList(bridge._compact_drop_words));
  replaceModelAliases(stringMap(bridge._alias_families), aliasExtras(bridge._alias_extras));
  replaceCacheBreakExcludedFamilies(stringList(bridge._cache_break_exclude_families));
}

/** `_alias_extras` rows ({ family, outside_plan? }) with string fields; anything else is dropped. */
function aliasExtras(value: unknown): Record<string, AliasExtra> {
  const out: Record<string, AliasExtra> = {};
  if (!value || typeof value !== 'object') return out;
  for (const [alias, row] of Object.entries(value as Record<string, unknown>)) {
    const { family, outside_plan: outsidePlan } = (row ?? {}) as { family?: unknown; outside_plan?: unknown };
    if (typeof family !== 'string') continue;
    out[alias] = typeof outsidePlan === 'string' ? { family, outsidePlan } : { family };
  }
  return out;
}

interface EndpointsFile {
  providers?: Record<string, { display_name?: string; url?: string; endpoints?: Record<string, boolean> }>;
}

/** Install the per-provider endpoint snapshot. */
export function installProviderEndpoints(file: unknown): void {
  const out: Record<string, LitellmProviderMeta> = {};
  for (const [slug, row] of Object.entries((file as EndpointsFile).providers ?? {})) {
    out[slug] = {
      displayName: row.display_name,
      docsUrl: row.url,
      chatCompletions: row.endpoints?.chat_completions === true,
      responses: row.endpoints?.responses === true,
    };
  }
  replaceLitellmProviderMeta(out);
}
