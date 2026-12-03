// Catalog-driven wire plan: model row + provider metadata + session → API surface & SDK.
import {
  catalogLitellmProvidersForDetected,
  lookupInstalledModelFact,
  lookupLitellmProviderMeta,
} from './model-facts';
import {
  inferProviderFromBaseUrl,
  type ProviderName,
} from './provider-interactive-auth-status';

export type CatalogApiSurface = 'chat_completions' | 'responses' | 'messages' | 'unknown';

export type CatalogSdkKind = 'native' | 'openai_compatible' | 'gateway' | 'custom';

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
]);

const GATEWAY_AMI_SLUGS = new Set(['openrouter', 'ollama', 'ai-gateway']);

export function formatCatalogApiSurface(surface: CatalogApiSurface): string {
  switch (surface) {
    case 'chat_completions': return '/v1/chat/completions';
    case 'responses': return '/v1/responses';
    case 'messages': return '/v1/messages';
    default: return '(unknown)';
  }
}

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

/**
 * Best HTTP API surface for `modelId` — model row first, then provider endpoint snapshot.
 * Priority: explicit `mode: responses` → `mode: chat` → `supported_endpoints` → provider meta.
 */
export function resolveCatalogApiSurface(modelId: string): CatalogApiSurface {
  const fact = lookupInstalledModelFact(modelId);
  if (!fact) return 'chat_completions';
  if (fact.mode === 'responses' || fact.capabilities?.requiresResponsesApi === true) {
    return 'responses';
  }
  if (fact.mode === 'chat') return 'chat_completions';
  const eps = fact.supportedEndpoints;
  if (eps?.length) {
    if (eps.some((e) => /chat\/completions/i.test(e))) return 'chat_completions';
    if (eps.some((e) => /\/responses\b/i.test(e))) return 'responses';
    if (eps.some((e) => /\/messages\b/i.test(e))) return 'messages';
  }
  const litellm = fact.provider;
  if (litellm) {
    const meta = lookupLitellmProviderMeta(litellm);
    if (meta?.chatCompletions === true) return 'chat_completions';
    if (meta?.responses === true) return 'responses';
  }
  return 'chat_completions';
}

/** OpenAI-compatible SDK: `.responses()` vs `.chat()` from catalog surface + host safety. */
export function openAiCompatUsesResponses(
  modelId: string,
  baseUrl: string,
  effectiveBaseUrl: string,
): boolean {
  if (resolveCatalogApiSurface(modelId) !== 'responses') return false;
  const isOpenAI = !baseUrl || effectiveBaseUrl.includes('api.openai.com');
  return isOpenAI;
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
  /** Host family inferred from base URL when set. */
  upstreamProvider?: string;
  /** Model row `supported_endpoints` when present. */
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
  const nativeMatch = cfg === catalogProvider
    && NATIVE_SDK_AMI_SLUGS.has(cfg as ProviderName);
  const urlOk = !baseUrl.trim() || fromUrl?.provider === catalogProvider || fromUrl?.provider === cfg;
  if (nativeMatch && urlOk) return 'native';
  if (OPENAI_COMPAT_AMI_SLUGS.has(cfg as ProviderName)) return 'openai_compatible';
  return 'custom';
}

function formatSdkRoute(kind: CatalogSdkKind, catalogProvider: string, surface: CatalogApiSurface): string {
  const path = formatCatalogApiSurface(surface);
  switch (kind) {
    case 'native':
      return `native @ai-sdk/${catalogProvider} → ${path}`;
    case 'openai_compatible':
      return `OpenAI-compatible SDK → ${path}`;
    case 'gateway':
      return `gateway (${catalogProvider}) → ${path}`;
    default:
      return `custom session → ${path}`;
  }
}

/**
 * Full wire plan for a catalog-listed model and live session knobs.
 * Agnostic over provider: all inputs come from installed catalog + bridge + URL inference.
 */
export function resolveCatalogWirePlan(
  modelId: string,
  session: CatalogWireSession = {},
): CatalogWirePlan | null {
  const fact = lookupInstalledModelFact(modelId);
  if (!fact) return null;
  const catalogProvider = fact.provider ?? 'unknown';
  const configuredProvider = (session.configuredProvider ?? '').trim().toLowerCase();
  const baseUrl = (session.baseUrl ?? '').trim();
  const apiSurface = resolveCatalogApiSurface(modelId);
  const sdkKind = resolveCatalogSdkKind(configuredProvider, catalogProvider, baseUrl);
  const fromUrl = baseUrl ? inferProviderFromBaseUrl(baseUrl) : null;
  return {
    catalogProvider,
    apiSurface,
    apiSurfaceLabel: formatCatalogApiSurface(apiSurface),
    sdkKind,
    sdkRoute: formatSdkRoute(sdkKind, catalogProvider, apiSurface),
    upstreamProvider: fromUrl?.provider,
    supportedEndpoints: fact.supportedEndpoints,
    sessionCompatible: catalogSessionMatchesApiFamily(catalogProvider, configuredProvider, baseUrl),
  };
}

/** Whether configured provider + base URL can serve this catalog API family. */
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