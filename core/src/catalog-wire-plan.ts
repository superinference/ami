// Session + SDK routing on top of {@link catalog-api-surface}.
import {
  catalogLitellmProvidersForDetected,
  lookupInstalledModelFact,
} from './model-facts';
import {
  formatCatalogApiSurface,
  resolveCatalogApiSurface,
  type CatalogApiSurface,
} from './catalog-api-surface';
export {
  CATALOG_API_SURFACES,
  formatCatalogApiSurface,
  openAiCompatUsesResponses,
  resolveCatalogApiSurface,
  type CatalogApiSurface,
} from './catalog-api-surface';
import {
  inferProviderFromBaseUrl,
  type ProviderName,
} from './provider-interactive-auth-status';

export const CATALOG_SDK_KINDS = ['native', 'openai_compatible', 'gateway', 'custom'] as const;
export type CatalogSdkKind = (typeof CATALOG_SDK_KINDS)[number];

/** AMI slugs that use a first-party @ai-sdk/* adapter (not createOpenAI). */
export const NATIVE_SDK_AMI_SLUGS = new Set<ProviderName>([
  'anthropic', 'anthropic-vertex', 'google', 'google-vertex',
  'xai', 'mistral', 'cohere', 'deepseek', 'groq',
  'togetherai', 'fireworks', 'alibaba', 'deepinfra', 'cerebras',
  'huggingface',
]);

/** AMI slugs routed through createOpenAI (OpenAI-compatible wire). */
export const OPENAI_COMPAT_AMI_SLUGS = new Set<ProviderName>([
  'openai', 'perplexity', 'openrouter', 'ollama', 'luma', 'nvidia', 'ai-gateway',
  'azure-openai', 'azure-foundry', 'amazon-bedrock',
]);

/** Hosted vendors whose keys and endpoints are OpenAI-shaped, so a model they alone publish can name the session's provider. */
const CATALOG_VENDOR_SLUGS: readonly ProviderName[] = [
  'deepseek', 'xai', 'mistral', 'groq', 'togetherai', 'fireworks', 'alibaba', 'deepinfra', 'cerebras', 'perplexity', 'nvidia',
];

/**
 * The hosted vendor that publishes `modelId` and OpenAI does not, from the catalog. It names the
 * session's provider when nothing else (endpoint, key prefix, explicit setting) does: sent to
 * OpenAI, that model could not be served.
 */
export function catalogVendorForModel(modelId: string): ProviderName | undefined {
  const maker = modelId ? lookupInstalledModelFact(modelId)?.provider : undefined;
  if (!maker || maker === 'openai' || catalogLitellmProvidersForDetected('openai').includes(maker)) return undefined;
  const hits = CATALOG_VENDOR_SLUGS.filter((slug) => slug === maker || catalogLitellmProvidersForDetected(slug).includes(maker));
  return hits.length === 1 ? hits[0] : hits.find((slug) => slug === maker);
}

/** The wire API a native adapter speaks, where it is not chat completions. */
const NATIVE_SURFACES: Partial<Record<ProviderName, CatalogApiSurface>> = {
  anthropic: 'messages',
  'anthropic-vertex': 'messages',
  google: 'generate_content',
  'google-vertex': 'generate_content',
};

const GATEWAY_AMI_SLUGS = new Set(['openrouter', 'ollama', 'ai-gateway']);

/** LiteLLM families a session may reach (configured slug + optional base URL). */
export function litellmFamiliesForSession(
  configuredProvider: string,
  baseUrl?: string,
): ReadonlySet<string> {
  const out = new Set<string>();
  const cfg = configuredProvider.trim().toLowerCase();
  if (cfg) {
    for (const p of catalogLitellmProvidersForDetected(cfg)) out.add(p);
    out.add(cfg);
  }
  const url = baseUrl?.trim();
  if (url) {
    const inferred = inferProviderFromBaseUrl(url);
    if (inferred?.provider) {
      out.add(inferred.provider);
      for (const p of catalogLitellmProvidersForDetected(inferred.provider)) out.add(p);
    }
  }
  return out;
}

export interface CatalogWireSession {
  configuredProvider?: string;
  baseUrl?: string;
}

export interface CatalogWirePlan {
  catalogProvider: string;
  apiSurface: CatalogApiSurface;
  apiSurfaceLabel: string;
  sdkKind: CatalogSdkKind;
  sdkRoute: string;
  upstreamProvider?: string;
  supportedEndpoints?: readonly string[];
  sessionCompatible: boolean;
}

function resolveCatalogSdkKind(
  configuredProvider: string,
  catalogProvider: string,
  baseUrl: string,
): CatalogSdkKind {
  const cfg = configuredProvider.trim().toLowerCase();
  if (GATEWAY_AMI_SLUGS.has(cfg)) return 'gateway';
  const fromUrl = baseUrl.trim() ? inferProviderFromBaseUrl(baseUrl.trim()) : null;
  // A row's maker name can differ from the session slug (`vertex_ai` on `google`).
  const nativeMatch = NATIVE_SDK_AMI_SLUGS.has(cfg as ProviderName)
    && (cfg === catalogProvider || catalogLitellmProvidersForDetected(cfg).includes(catalogProvider));
  const urlOk = !baseUrl.trim() || fromUrl?.provider === catalogProvider || fromUrl?.provider === cfg;
  if (nativeMatch && urlOk) return 'native';
  if (OPENAI_COMPAT_AMI_SLUGS.has(cfg as ProviderName)) return 'openai_compatible';
  return 'custom';
}

function formatSdkRoute(kind: CatalogSdkKind, catalogProvider: string, surface: CatalogApiSurface, session: string): string {
  const path = formatCatalogApiSurface(surface);
  switch (kind) {
    case 'native':
      return `native @ai-sdk/${session} → ${path}`;
    case 'openai_compatible':
      return `OpenAI-compatible SDK → ${path}`;
    case 'gateway':
      return `gateway (${catalogProvider}) → ${path}`;
    default:
      return `custom session → ${path}`;
  }
}

export function resolveCatalogWirePlan(
  modelId: string,
  session: CatalogWireSession = {},
): CatalogWirePlan | null {
  const fact = lookupInstalledModelFact(modelId);
  if (!fact) return null;
  const catalogProvider = fact.provider ?? 'unknown';
  const configuredProvider = (session.configuredProvider ?? '').trim().toLowerCase();
  const baseUrl = (session.baseUrl ?? '').trim();
  const sdkKind = resolveCatalogSdkKind(configuredProvider, catalogProvider, baseUrl);
  const apiSurface = (sdkKind === 'native' ? NATIVE_SURFACES[configuredProvider as ProviderName] : undefined)
    ?? resolveCatalogApiSurface(modelId);
  const fromUrl = baseUrl ? inferProviderFromBaseUrl(baseUrl) : null;
  return {
    catalogProvider,
    apiSurface,
    apiSurfaceLabel: formatCatalogApiSurface(apiSurface),
    sdkKind,
    sdkRoute: formatSdkRoute(sdkKind, catalogProvider, apiSurface, configuredProvider),
    upstreamProvider: fromUrl?.provider,
    supportedEndpoints: fact.supportedEndpoints,
    sessionCompatible: catalogSessionMatchesApiFamily(catalogProvider, configuredProvider, baseUrl),
  };
}

export function catalogSessionMatchesApiFamily(
  catalogProvider: string,
  configuredProvider: string,
  baseUrl?: string,
): boolean {
  const cat = catalogProvider.trim().toLowerCase();
  const cfg = configuredProvider.trim().toLowerCase();
  if (!cat || !cfg) return true;
  if (cat === cfg) return true;
  if (GATEWAY_AMI_SLUGS.has(cfg)) return true;
  if (litellmFamiliesForSession(cfg, baseUrl).has(cat)) return true;
  const fromUrl = baseUrl?.trim() ? inferProviderFromBaseUrl(baseUrl.trim()) : null;
  return fromUrl?.provider === cat;
}

/** @deprecated Use {@link OPENAI_COMPAT_AMI_SLUGS}. */
export const OPENAI_COMPAT_DETECTED_PROVIDERS = OPENAI_COMPAT_AMI_SLUGS;