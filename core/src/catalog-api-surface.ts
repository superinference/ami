// Per-model HTTP API surface from installed catalog facts (no provider imports).
import { lookupInstalledModelFact, lookupLitellmProviderMeta } from './model-facts';

export const CATALOG_API_SURFACES = ['chat_completions', 'responses', 'messages', 'generate_content', 'unknown'] as const;
export type CatalogApiSurface = (typeof CATALOG_API_SURFACES)[number];

export function formatCatalogApiSurface(surface: CatalogApiSurface): string {
  switch (surface) {
    case 'chat_completions': return '/v1/chat/completions';
    case 'responses': return '/v1/responses';
    case 'messages': return '/v1/messages';
    case 'generate_content': return ':generateContent';
    default: return '(unknown)';
  }
}

/**
 * Best HTTP API surface for `modelId` — model row first, then provider endpoint snapshot.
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
  hasTools = false,
): boolean {
  const isOpenAI = !baseUrl || effectiveBaseUrl.includes('api.openai.com');
  if (!isOpenAI) return false;
  // On OpenAI's own host the Responses API is the default for every model that
  // supports it. The catalog marks most such models `mode: chat` while listing both
  // endpoints, and chat completions rejects function tools while reasoning is on
  // (HTTP 400), so following `mode` broke tool turns on reasoning models.
  if (lookupInstalledModelFact(modelId)?.supportedEndpoints?.some((e) => /\/responses\b/i.test(e))) return true;
  return resolveCatalogApiSurface(modelId) === 'responses';
}