// One way to install a published catalog snapshot, shared by every loader.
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
  const makers = bridge._model_makers;
  replaceCatalogModelMakers(
    makers && typeof makers === 'object' && !Array.isArray(makers) ? Object.fromEntries(Object.entries(makers).filter(([k, v]) => !k.startsWith('_') && typeof v === 'string')) as Record<string, string> : {},
    Array.isArray(bridge._maker_in_id) ? (bridge._maker_in_id as unknown[]).filter((v): v is string => typeof v === 'string') : [],
  );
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
