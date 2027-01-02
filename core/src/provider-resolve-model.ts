// Split from provider.ts (hand extraction — move-only resolveModel + proxy transport).
import { isAnthropicMakerModel, isGoogleMakerModel } from './catalog-model-maker';
import { ignoreBlankBaseUrlEnv } from './sdk-env-hygiene'; // first: drops blank base-URL variables before the SDKs load
import { startingModel } from './model-facts';
import { createOpenAI } from '@ai-sdk/openai';
import { createAnthropic } from '@ai-sdk/anthropic';
import { createGoogleGenerativeAI } from '@ai-sdk/google';
import { createVertexAnthropic } from '@ai-sdk/google-vertex/anthropic';
import { createXai } from '@ai-sdk/xai';
import { createMistral } from '@ai-sdk/mistral';
import { createCohere } from '@ai-sdk/cohere';
import { createDeepSeek } from '@ai-sdk/deepseek';
import { createGroq } from '@ai-sdk/groq';
import { createTogetherAI } from '@ai-sdk/togetherai';
import { createFireworks } from '@ai-sdk/fireworks';
import { createAlibaba } from '@ai-sdk/alibaba';
import { createDeepInfra } from '@ai-sdk/deepinfra';
import { createCerebras } from '@ai-sdk/cerebras';
import { isEnvTruthy } from './analytics';
import { log } from './logger';
import { getMTLSConfig, getTLSConnectOptions, describeCATrustStore } from './utils/mtls';
import { resolveBedrockModelId, getBedrockInferenceProfiles, AWS_BEARER_TOKEN_BEDROCK_ENV } from './bedrock';
import { assertValidStsEnvCredentials } from './utils/aws';
import { normalizeModelStringForAPI } from './model-capabilities';
import { openAiCompatUsesResponses, resolveCatalogApiSurface } from './catalog-api-surface';
import type { ProviderConfig, ToolDefinition } from './types';
import {
  inferProviderFromEnv, inferProviderFromKeyAndUrl,
  isVertexAIConfigured, PROVIDER_BASE_URLS,
} from './provider-interactive-auth-status';
import type { ProviderName } from './provider-interactive-auth-status';
import {
  deepMergeRecords, dumpPromptsEnabled, openAIPromptCacheBody, resolveBedrockGateway, resolveExtraBodyFromEnv,
  withEagerToolStreaming, withExtraBody, withExtraHeaders, withGzipCompression,
} from './provider-with-eager-tool-streaming';
import {
  CONTEXT_MANAGEMENT_BETA, fineGrainedToolStreamingEnabled,
} from './provider-inject-anthropic-cache-control';
import { computeAnthropicBetas, computeBedrockBetaExtraBody } from './provider-compute-anthropic-betas';
import {
  buildAnthropicContextManagement,
  buildProxyConnectOptions, connectOptionsCacheTag, hostMatchesNoProxy, proxyTransportHooks,
  recordNetworkTrustDiagnostics, requestUrl, withAnthropicBetaHeader,
} from './provider-record-network-trust-diagnostics';
import { getVertexRegionForModel, withDynamicBoundaryStrip } from './provider-convert-messages';
import { buildAnthropicCacheControl, resolvePromptCacheStrategy, withVertexAnthropicCache } from './provider-build-thinking-options';
import { bedrockMessagesRoute } from './bedrock-messages';
import { getPromptCachingEnabled } from './provider-transform-strip-excess-media-items';
import { stripOpenRouterPrefix } from './openrouter-prefix';
import {
  endpointAcceptsClientRequestId, buildRequestIdHeader, withRequestIdDebugTrace,
  withPromptDump, isFirstPartyBaseUrl, withStreamEndWitness } from './provider-fetch-instrumentation';
import { resolveModelForProvider } from './provider';


// The Bedrock bearer-token env-var name is declared canonically in `./bedrock`
// (alongside the other Bedrock env knobs) and re-exported here so this module's
// existing importers keep resolving it from `provider`.
export { AWS_BEARER_TOKEN_BEDROCK_ENV };

export function resolveProxyForUrl(env: NodeJS.ProcessEnv, url: string): string | undefined {
  let parsed: URL;
  try { parsed = new URL(url); } catch { return undefined; }
  if (parsed.protocol !== 'https:' && parsed.protocol !== 'http:') return undefined;
  const proxy = parsed.protocol === 'https:'
    ? (env.https_proxy ?? env.HTTPS_PROXY ?? env.http_proxy ?? env.HTTP_PROXY)
    : (env.http_proxy ?? env.HTTP_PROXY);
  if (!proxy) return undefined;
  const port = parsed.port || (parsed.protocol === 'https:' ? '443' : '80');
  if (hostMatchesNoProxy(env.no_proxy ?? env.NO_PROXY, parsed.hostname, port)) return undefined;
  return proxy;
}

/** undici through the test seam when one is set. */
function importUndici(): Promise<{ ProxyAgent?: unknown; Agent?: unknown }> {
  return proxyTransportHooks.importUndici ? proxyTransportHooks.importUndici() : import('undici');
}

const proxyAgentCache = new Map<string, unknown>();
// eslint-disable-next-line @typescript-eslint/no-explicit-any
let proxyAgentCtorPromise: Promise<(new (opts: any) => unknown) | null> | undefined;

/** Load undici's ProxyAgent lazily; resolves to null when undici is absent. */
// eslint-disable-next-line @typescript-eslint/no-explicit-any
function loadProxyAgentCtor(): Promise<(new (opts: any) => unknown) | null> {
  if (proxyAgentCtorPromise === undefined) {
    proxyAgentCtorPromise = importUndici()
      // eslint-disable-next-line @typescript-eslint/no-explicit-any
      .then(m => (typeof m.ProxyAgent === 'function' ? (m.ProxyAgent as unknown as new (opts: any) => unknown) : null))
      .catch(() => null);
  }
  return proxyAgentCtorPromise;
}

let undiciAgentCtorPromise: Promise<(new (opts: unknown) => unknown) | null> | undefined;

/** Load undici's base Agent lazily (for direct mTLS connections); null when absent. */
function loadUndiciAgentCtor(): Promise<(new (opts: unknown) => unknown) | null> {
  if (undiciAgentCtorPromise === undefined) {
    undiciAgentCtorPromise = importUndici()
      .then(m => (typeof m.Agent === 'function' ? (m.Agent as unknown as new (opts: unknown) => unknown) : null))
      .catch(() => null);
  }
  return undiciAgentCtorPromise;
}

async function getProxyAgent(
  proxyUrl: string,
  tls?: { cert?: string; key?: string; passphrase?: string; ca?: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<unknown | undefined> {
  const connect = buildProxyConnectOptions(env, tls);
  // Cache key folds in the connect material (client cert, CA bundle size,
  // proxy-side DNS) so an agent built under one trust/DNS config is never reused
  // after a reconfiguration changes it.
  const cacheKey = connect ? `${proxyUrl}\u0000${connectOptionsCacheTag(connect)}` : proxyUrl;
  if (proxyAgentCache.has(cacheKey)) return proxyAgentCache.get(cacheKey) ?? undefined;
  const Ctor = proxyTransportHooks.ProxyAgent ?? await loadProxyAgentCtor();
  // Present the client certificate to the upstream (requestTls) and, for HTTPS
  // proxies, to the proxy itself (connect).
  const agent = Ctor
    // Tunnel plain-http requests through CONNECT too: undici 8 would otherwise
    // forward them to the proxy, which reads and may rewrite them.
    ? new Ctor({ uri: proxyUrl, proxyTunnel: true, ...(connect ? { requestTls: connect, connect } : {}) })
    : null;
  proxyAgentCache.set(cacheKey, agent);
  if (agent) {
    const caDesc = describeCATrustStore(env, tls?.ca);
    log('provider', `proxy dispatcher created${caDesc ? ` with custom trust store (${caDesc})` : ''}${connect?.lookup ? ', proxy-side DNS resolution ON' : ''}`);
    recordNetworkTrustDiagnostics('proxy', caDesc, { proxySideDns: !!connect?.lookup, clientCert: !!tls?.cert });
  }
  return agent ?? undefined;
}

const mtlsAgentCache = new Map<string, unknown>();

/** An undici Agent that presents the client certificate on direct TLS connections. */
async function getMTLSAgent(
  tls: { cert?: string; key?: string; passphrase?: string; ca?: string },
  env: NodeJS.ProcessEnv = process.env,
): Promise<unknown | undefined> {
  // `tls` always carries a cert, key or CA (getTLSConnectOptions returns undefined
  // otherwise), so the connect options built from it are never empty.
  const connect = buildProxyConnectOptions(env, tls)!;
  const cacheKey = `${tls.cert ?? ''}\u0000${tls.key ?? ''}\u0000${tls.passphrase ?? ''}\u0000${connectOptionsCacheTag(connect)}`;
  if (mtlsAgentCache.has(cacheKey)) return mtlsAgentCache.get(cacheKey) ?? undefined;
  const Ctor = proxyTransportHooks.Agent ?? await loadUndiciAgentCtor();
  const agent = Ctor ? new Ctor({ connect }) : null;
  mtlsAgentCache.set(cacheKey, agent);
  if (agent) {
    const caDesc = describeCATrustStore(env, tls.ca);
    log('provider', `mTLS dispatcher created${tls.cert ? ' with client certificate' : ''}${caDesc ? ` and custom trust store (${caDesc})` : ''}`);
    recordNetworkTrustDiagnostics('mtls', caDesc, { clientCert: !!tls.cert });
  }
  return agent ?? undefined;
}

/**
 * Invalidate every cached HTTP dispatcher (proxy + mTLS agents). The agents embed
 * proxy routing, client-cert, and CA-trust material captured at construction, so
 * after a mid-session env mutation (rotated proxy, re-pointed CA, flipped
 * proxy-side-DNS) the stale agents must be dropped and rebuilt against the new
 * env — mirroring the reference's configureGlobalAgents() + cache clears on
 * managed-env reconfiguration. Invoked from the settings-env re-apply path.
 */
export function clearProxyAgentCache(): void {
  const cleared = proxyAgentCache.size + mtlsAgentCache.size;
  proxyAgentCache.clear();
  mtlsAgentCache.clear();
  if (cleared > 0) log('provider', `cleared ${cleared} cached HTTP dispatcher(s) after env reconfiguration`);
}

/**
 * Wrap a fetch so requests are routed through an undici dispatcher when either a
 * proxy env var is set (ProxyAgent) or a client certificate is configured
 * (mutual TLS). Returns `baseFetch` UNCHANGED (same reference, which may be
 * `undefined`) when NEITHER applies — so default behavior is byte-for-byte
 * identical. When undici is unavailable the wrapper is a no-op. A proxied request
 * carries the client cert to the upstream via the ProxyAgent's requestTls; a
 * direct request uses an Agent configured with the client-cert connect options.
 */
export function withProxyDispatcher(
  baseFetch: typeof globalThis.fetch | undefined,
  env: NodeJS.ProcessEnv = process.env,
): typeof globalThis.fetch | undefined {
  const hasProxyEnv = !!(env.HTTPS_PROXY ?? env.https_proxy ?? env.HTTP_PROXY ?? env.http_proxy);
  const mtls = getTLSConnectOptions(getMTLSConfig(env));
  if (!hasProxyEnv && !mtls) return baseFetch;
  const base = baseFetch ?? globalThis.fetch;
  return (async (input: any, init?: any) => { // eslint-disable-line @typescript-eslint/no-explicit-any
    const callerDispatcher = init && typeof init === 'object' ? (init as { dispatcher?: unknown }).dispatcher : undefined;
    if (!callerDispatcher) {
      const url = requestUrl(input as string | URL | { url?: unknown });
      const proxyUrl = url ? resolveProxyForUrl(env, url) : undefined;
      if (proxyUrl) {
        const agent = await getProxyAgent(proxyUrl, mtls, env);
        if (agent) return base(input, { ...init, dispatcher: agent } as RequestInit);
      } else if (mtls) {
        const agent = await getMTLSAgent(mtls, env);
        if (agent) return base(input, { ...init, dispatcher: agent } as RequestInit);
      }
    }
    return base(input, init);
  }) as typeof globalThis.fetch;
}

/**
 * Wrap a fetch so requests open a FRESH undici connection with HTTP keep-alive
 * effectively disabled (`pipelining:0`, minimal keep-alive timeouts) via a new
 * Agent dispatcher. Used by the stale-socket recovery path: after an
 * ECONNRESET/EPIPE the pooled socket is poisoned, so the next attempt must not
 * reuse it. A fresh Agent is created once per wrapper (i.e. once per retry's
 * resolveModel call), abandoning the old pool. No-op passthrough (never sets a
 * dispatcher) when undici is unavailable or the caller already set one.
 */
export function withFreshConnection(
  baseFetch: typeof globalThis.fetch | undefined,
): typeof globalThis.fetch {
  const base = baseFetch ?? globalThis.fetch;
  let agentPromise: Promise<unknown> | undefined;
  return (async (input: any, init?: any) => { // eslint-disable-line @typescript-eslint/no-explicit-any
    const callerDispatcher = init && typeof init === 'object' ? (init as { dispatcher?: unknown }).dispatcher : undefined;
    if (!callerDispatcher) {
      if (!agentPromise) {
        agentPromise = loadUndiciAgentCtor().then(Ctor =>
          Ctor ? new Ctor({ pipelining: 0, keepAliveTimeout: 1, keepAliveMaxTimeout: 1 }) : null,
        );
      }
      const agent = await agentPromise;
      if (agent) return base(input, { ...init, dispatcher: agent } as RequestInit);
    }
    return base(input, init);
  }) as typeof globalThis.fetch;
}

let http1AgentPromise: Promise<unknown> | undefined;

/**
 * Wrap a fetch so direct model requests use HTTP/1.1, one connection per request in flight. Node's
 * own fetch prefers HTTP/2, and there several large requests (a turn and its side requests, each
 * carrying pictures) share one session whose memory they fill: Node then fails some of them with
 * NGHTTP2_ENHANCE_YOUR_CALM. No-op passthrough when undici is unavailable or the caller set a dispatcher.
 */
export function withHttp1(
  baseFetch: typeof globalThis.fetch,
): typeof globalThis.fetch {
  return (async (input: any, init?: any) => { // eslint-disable-line @typescript-eslint/no-explicit-any
    const callerDispatcher = init && typeof init === 'object' ? (init as { dispatcher?: unknown }).dispatcher : undefined;
    if (!callerDispatcher) {
      http1AgentPromise ??= loadUndiciAgentCtor().then(Ctor => (Ctor ? new Ctor({ allowH2: false }) : null));
      const agent = await http1AgentPromise;
      if (agent) return baseFetch(input, { ...init, dispatcher: agent } as RequestInit);
    }
    return baseFetch(input, init);
  }) as typeof globalThis.fetch;
}

export { ignoreBlankBaseUrlEnv };

/** The base URL only when the user chose one: undefined for none, or the provider's own. */
function userBaseUrlFor(provider: string, baseUrl: string | undefined): string | undefined {
  return baseUrl && baseUrl !== PROVIDER_BASE_URLS[provider as ProviderName] ? baseUrl : undefined;
}

export function resolveModel(config: ProviderConfig, tools?: ToolDefinition[], onStreamEnd?: () => void) {
  // Env-var extra-body override (AMI_EXTRA_BODY / CLAUDE_CODE_EXTRA_BODY): deep-merge
  // the deploy-time JSON into config.extraBody BEFORE withExtraBody is composed, so it
  // rides every OpenAI-compatible request. Explicit config.extraBody (CLI flag / config
  // file) wins over the env default. No-op when the env is unset.
  const envExtraBody = resolveExtraBodyFromEnv();
  if (envExtraBody) {
    config = { ...config, extraBody: deepMergeRecords(envExtraBody, config.extraBody ?? {}) };
  }
  const { apiKey } = config;
  // An explicit endpoint is the request. Ambient credentials (Vertex project,
  // Groq key, …) must not replace it, or a gemini / OpenAI-compatible model
  // is sent to the wrong SDK. A generic `sk-` key only guesses OpenAI: the endpoint outranks it.
  const inferred = inferProviderFromKeyAndUrl(apiKey, config.baseUrl) || (config.baseUrl ? null : inferProviderFromEnv());

  const rawModel = config.model || inferred?.defaultModel || startingModel('openai');
  // An `openrouter/...` model id self-selects the OpenRouter provider and base
  // URL (even with no sk-or- key or openrouter.ai URL present), then the prefix
  // is stripped so the bare slug is what reaches OpenRouter's API.
  // An `openrouter/...` id is an explicit request, so it outranks ambient
  // inference (env keys, stray URLs) — but not an explicit config.provider /
  // config.baseUrl, which the caller set on purpose. Precedence:
  // explicit config > openrouter/ model prefix > inferred.
  const isOpenRouterModel = rawModel.startsWith('openrouter/');
  const provider = (config.provider as ProviderName) || (isOpenRouterModel ? 'openrouter' : inferred?.provider);
  // Strip the synthetic [1m]/[2m] context marker before the id reaches any SDK:
  // the marker is a LOCAL knob (context sizing via getContextWindow(config.model),
  // beta selection via supportsOneMillionContextBeta which is family-based, not
  // marker-based) and the endpoint rejects a model id carrying it. Mirrors the reference's
  // normalizeModelStringForAPI applied right before the request.
  // Cross-provider model-ID translation: a model selected/overridden under one
  // provider (e.g. the native `claude-opus-4-6`) is translated to the ACTIVE
  // provider's required wire string (e.g. bedrock `anthropic.claude-opus-4-6-…`)
  // via the canonical equivalence table, instead of being sent verbatim and
  // 400'ing as an invalid model. A model that is not a known canonical id, or a
  // provider the model has no mapping for, passes through unchanged.
  const translatedModel = resolveModelForProvider(rawModel, provider);
  const model = normalizeModelStringForAPI(stripOpenRouterPrefix(translatedModel));
  const baseUrl = config.baseUrl || (isOpenRouterModel ? PROVIDER_BASE_URLS.openrouter! : inferred?.defaultBaseUrl || '');
  // Proxy routing (HTTPS_PROXY/HTTP_PROXY/NO_PROXY). A no-op when no proxy env
  // is set, so proxyFetch === globalThis.fetch and behavior is unchanged.
  let proxyFetch = withProxyDispatcher(globalThis.fetch)!;
  let proxyActive = proxyFetch !== globalThis.fetch;
  // Stale keep-alive socket recovery: when a prior attempt failed with
  // ECONNRESET/EPIPE, open a FRESH connection with keep-alive disabled so the
  // retry does not reuse the poisoned pooled socket (mirrors the reference's
  // disableKeepAlive()). Only when no proxy/mTLS agent is already managing the
  // dispatcher; `proxyActive` then marks the fresh transport as a custom base so
  // the composedFetch fallback preserves it.
  if (config.forceFreshConnection && !proxyActive) {
    proxyFetch = withFreshConnection(globalThis.fetch);
    proxyActive = true;
  }
  if (!proxyActive) {
    proxyFetch = withHttp1((input, init) => globalThis.fetch(input, init));
    proxyActive = true;
  }
  // Transport-boundary prompt/response capture (AMI_DUMP_PROMPTS). Composed over
  // the innermost transport so EVERY provider branch (which all derive their fetch
  // from proxyFetch/headerFetch) captures the fully-assembled request + raw
  // response. Identity passthrough when disabled, so proxyActive and the composed
  // fallback below stay unaffected in the common case.
  const dumpActive = dumpPromptsEnabled();
  proxyFetch = withPromptDump(proxyFetch, { sessionId: config.promptCacheKey });
  if (onStreamEnd) proxyFetch = withStreamEndWitness(proxyFetch, onStreamEnd);
  // L6: attach a client-generated request-id header for log correlation /
  // traceability, unless the caller already set one. Additive — merged into the
  // same extra-header fetch wrapper so it rides every outgoing API request. Gated
  // to direct first-party-style endpoints: managed cloud gateways (Bedrock/Vertex/
  // Foundry) drop it and their strict proxies may reject unknown headers, so the
  // header is omitted there (mirrors the reference's firstParty-only injection).
  const injectRequestId = endpointAcceptsClientRequestId(provider);
  const headersWithRequestId = { ...(config.extraHeaders ?? {}), ...buildRequestIdHeader(config.extraHeaders, injectRequestId) };
  const headerFetch = withExtraHeaders(headersWithRequestId, proxyFetch);
  // OpenRouter caches a Claude conversation only when asked (other makers' models
  // cache by themselves): one top-level marker, which it moves forward each turn.
  const askOpenRouterToCache = (provider === 'openrouter' || baseUrl.includes('openrouter.ai'))
    && isAnthropicMakerModel(model) && getPromptCachingEnabled(model)
    && !config.skipCacheWrite && resolvePromptCacheStrategy() !== 'none';
  const { type, ttl } = buildAnthropicCacheControl(config.cacheTtl);
  const cachingBody = askOpenRouterToCache
    ? { cache_control: { type, ...(ttl ? { ttl } : {}) }, ...config.extraBody }
    : config.extraBody;
  const bodyFetch = withExtraBody(openAIPromptCacheBody(cachingBody, config.promptCacheKey, provider, baseUrl), headerFetch ?? proxyFetch);
  const composedFetch = bodyFetch ?? headerFetch ?? ((proxyActive || dumpActive) ? proxyFetch : undefined);
  // L22: on the anthropic-vertex path the boundary is consumed by the cache
  // splitter; everywhere else strip it so the model never sees the sentinel.
  // A model's catalog maker picks the wire only when the session has not chosen a
  // provider (or chose one of `hosts`): an explicit Bedrock, OpenRouter or other
  // gateway session keeps its own path even for another maker's model.
  const byMaker = (maker: 'anthropic' | 'google', hosts: readonly string[]): boolean =>
    (!provider || hosts.includes(provider)) && (maker === 'anthropic' ? isAnthropicMakerModel(model) : isGoogleMakerModel(model));
  const isVertexPath = provider === 'anthropic-vertex' || (byMaker('anthropic', ['anthropic-vertex', 'google-vertex']) && isVertexAIConfigured());
  const strippedFetch = isVertexPath ? composedFetch : withDynamicBoundaryStrip(composedFetch);
  // Per-request debug trace of pathname + request-id so a timeout (no server
  // request-id) can still be correlated with server logs. Gated by the shared
  // logger's level/component filter — a no-op on disk when debug logging is off.
  const fetch = withRequestIdDebugTrace(strippedFetch, provider ?? 'inferred');

  // Azure AI Foundry — the reference (and other) models over Azure's OpenAI-compatible
  // Foundry endpoint. The explicit provider check is placed BEFORE the
  // claude/anthropic auto-route so a Foundry-hosted `claude-*` model is routed to
  // the Foundry resource rather than api.anthropic.com. The Foundry base URL is
  // per-resource, so it must come from config.baseUrl (or AZURE_AI_FOUNDRY_BASE_URL).
  // Only the caller's own base URL outranks the Foundry env: an inferred default
  // belongs to whichever provider's key was found first (e.g. OpenAI's).
  if (provider === 'azure-foundry') {
    const foundryBase = config.baseUrl || process.env.AZURE_AI_FOUNDRY_BASE_URL || '';
    return createOpenAI({ apiKey, baseURL: foundryBase || undefined, fetch })(model);
  }

  // Anthropic via Google Vertex AI
  if (provider === 'anthropic-vertex' || (byMaker('anthropic', ['anthropic-vertex', 'google-vertex']) && isVertexAIConfigured())) {
    const project = process.env.ANTHROPIC_VERTEX_PROJECT_ID || process.env.GOOGLE_VERTEX_PROJECT || '';
    const location = getVertexRegionForModel(model);
    // Prompt caching on anthropic-vertex is OFF by default. withVertexAnthropicCache
    // injects cache_control into the raw body and vertex DOES write caches
    // (cache_creation_input_tokens > 0), but it NEVER reads them back
    // (cache_read_input_tokens stayed 0 across every approach: SDK providerOptions,
    // whole-system injection, and static-prefix injection). A write-without-read is
    // cost-NEGATIVE (1.25x write premium, no read discount), so it is gated behind
    // AMI_VERTEX_PROMPT_CACHE=1 for re-testing when the vertex/SDK read path works.
    // See UI issue #10. Native Anthropic (below) caches normally.
    // Beta headers must also ride on the vertex path, where they cannot be passed to
    // the SDK constructor — inject them at the fetch layer. Same canonical source as the
    // native path, minus extended-cache (withVertexAnthropicCache injects that separately).
    const vertexBetas = computeAnthropicBetas(model, { includeCacheTtlBeta: false, disableBetas: config.disableBetas });
    const hasVertexBetas = vertexBetas.length > 0;
    const vertexBase = hasVertexBetas
      ? withAnthropicBetaHeader(headerFetch ?? proxyFetch, vertexBetas)
      : (headerFetch ?? proxyFetch);
    const vertexCacheFetch = isEnvTruthy(process.env.AMI_VERTEX_PROMPT_CACHE)
      ? withVertexAnthropicCache(vertexBase, config.cacheTtl)
      : (hasVertexBetas ? vertexBase : (headerFetch ?? (proxyActive ? proxyFetch : undefined)));
    // A base URL the user set (a gateway) is the API root; the resource path goes under it.
    // A Claude model reached through another provider keeps that provider's URL out of this.
    const vertexRoot = provider === 'anthropic-vertex' ? userBaseUrlFor(provider, baseUrl) : undefined;
    return createVertexAnthropic({
      project,
      location,
      ...(vertexRoot
        ? { baseURL: `${vertexRoot.replace(/\/+$/, '')}/projects/${project}/locations/${location}/publishers/anthropic/models` }
        : {}),
      // The cache splitter consumes the system prompt's separator; without it, strip it.
      ...(isEnvTruthy(process.env.AMI_VERTEX_PROMPT_CACHE)
        ? { fetch: vertexCacheFetch }
        : { fetch: withDynamicBoundaryStrip(vertexCacheFetch) }),
    } as Parameters<typeof createVertexAnthropic>[0])(model);
  }

  // Native Anthropic SDK
  if (provider === 'anthropic' || byMaker('anthropic', []) || isFirstPartyBaseUrl(baseUrl, ['anthropic.com'])) {
    // Beta tokens for the native path, from the single canonical source: extended-cache
    // (1h TTL) + 1M-context + interleaved-thinking / token-efficient-tools (experimental,
    // kill-switchable) + any ANTHROPIC_BETAS. All ride one comma-separated header; deduped.
    const uniqueBetas = computeAnthropicBetas(model, { cacheTtl: config.cacheTtl, includeCacheTtlBeta: true, disableBetas: config.disableBetas });
    // Fine-grained tool streaming is a first-party-only wire field: apply it ONLY on
    // the direct api.anthropic.com path (no custom gateway), since proxies reject it
    // with a 400. A custom baseUrl means a gateway, so the opt-in is skipped there.
    const firstPartyAnthropic = !baseUrl || isFirstPartyBaseUrl(baseUrl, ['anthropic.com']);
    const nativeBase = withGzipCompression(headerFetch ?? proxyFetch);
    // Fine-grained tool streaming: the GLOBAL env knob opts in every tool, while a
    // per-tool `eagerInputStreaming` flag opts in just those tools even when the
    // global knob is off. First-party path only (proxies/Bedrock/Vertex 400 on it).
    const globalEager = fineGrainedToolStreamingEnabled();
    const perToolEager = tools?.filter((t) => t.eagerInputStreaming).map((t) => t.name) ?? [];
    const eagerFetch = (firstPartyAnthropic && (globalEager || perToolEager.length > 0))
      ? withEagerToolStreaming(nativeBase, globalEager ? undefined : new Set(perToolEager))
      : nativeBase;
    // Provider-native (server-side) context editing: when opted in, inject the
    // `context_management` edit into every request body (cache-preserving) and add
    // the accompanying beta header. No-op when the knob is off.
    const contextManagement = buildAnthropicContextManagement();
    const nativeFetch = contextManagement
      ? withExtraBody({ context_management: contextManagement }, eagerFetch)! // a non-empty body always wraps
      : eagerFetch;
    const nativeBetas = contextManagement
      ? [...new Set([...uniqueBetas, CONTEXT_MANAGEMENT_BETA])]
      : uniqueBetas;
    return createAnthropic({
      apiKey,
      baseURL: baseUrl || undefined,
      fetch: withDynamicBoundaryStrip(nativeFetch),
      ...(nativeBetas.length > 0 ? { headers: { 'anthropic-beta': nativeBetas.join(',') } } : {}),
    })(model);
  }

  // Native Google Generative AI SDK
  if (provider === 'google' || provider === 'google-vertex' || byMaker('google', []) ||
      isFirstPartyBaseUrl(baseUrl, ['generativelanguage.googleapis.com']) ||
      baseUrl.includes('aiplatform.googleapis.com')) {
    return createGoogleGenerativeAI({ apiKey, baseURL: baseUrl || undefined, fetch: withDynamicBoundaryStrip(headerFetch ?? proxyFetch) })(model);
  }

  // Azure OpenAI uses the OpenAI SDK with azure-specific baseURL
  if (provider === 'azure-openai' || baseUrl.includes('openai.azure.com')) {
    return createOpenAI({ apiKey, baseURL: baseUrl, fetch })(model);
  }

  // Amazon Bedrock — route through OpenAI-compatible if user provides a gateway URL.
  // Resolve the invoked id against the account's inference profiles so a
  // region-scoped profile (e.g. eu.anthropic.<model>-v1:0) is used when provisioned.
  if (provider === 'amazon-bedrock') {
    // Boundary guard: when the setup uses short-term STS credentials
    // (AWS_SESSION_TOKEN exported) but the credential triple is malformed/empty,
    // fail fast here with an actionable message rather than letting a broken
    // credential blob surface as an opaque 403 deep in the request. Skipped for
    // bearer-token auth (AWS_BEARER_TOKEN_BEDROCK), which does not consume the
    // STS env triple. Mirrors the reference's isValidAwsStsOutput boundary check.
    if (!(process.env[AWS_BEARER_TOKEN_BEDROCK_ENV] ?? '').trim()) {
      assertValidStsEnvCredentials(process.env);
    }
    const messages = bedrockMessagesRoute(config, model);
    if (messages) {
      return createAnthropic({ apiKey: resolveBedrockGateway(config).apiKey, baseURL: messages.baseURL, fetch })(messages.modelId);
    }
    const bedrockModel = resolveBedrockModelId(model, getBedrockInferenceProfiles());
    // Bedrock rejects `anthropic-beta` HEADERS, so route the model's allowed betas
    // (interleaved-thinking / 1M-context) through the request BODY instead, mirroring
    // the reference's BEDROCK_EXTRA_PARAMS_HEADERS set. No-op for non-Claude models.
    const bedrockBetaBody = computeBedrockBetaExtraBody(bedrockModel);
    const bedrockFetch = withExtraBody(bedrockBetaBody, fetch) ?? fetch;
    // Prefer an AWS_BEARER_TOKEN_BEDROCK API key when present and derive the
    // region-scoped OpenAI-compatible endpoint when no explicit gateway is set.
    const gateway = resolveBedrockGateway(config);
    const bedrock = createOpenAI({ apiKey: gateway.apiKey, baseURL: gateway.baseURL, fetch: bedrockFetch });
    // The model's published API surface decides the endpoint, as it does for every other gateway.
    return resolveCatalogApiSurface(bedrockModel) === 'responses' ? bedrock.responses(bedrockModel) : bedrock.chat(bedrockModel);
  }

  // Native Vercel AI SDK providers — each has its own adapter with correct
  // API format, avoiding OpenAI-specific fields like parallel_tool_calls.
  // Only pass baseURL when the user explicitly provided a custom one;
  // skip the default from PROVIDER_BASE_URLS (the native SDK knows its own URL).
  const defaultUrl = PROVIDER_BASE_URLS[provider as ProviderName];
  const userBaseUrl = userBaseUrlFor(provider, baseUrl);
  if (provider === 'xai') {
    return createXai({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'mistral') {
    return createMistral({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'cohere') {
    return createCohere({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'deepseek') {
    return createDeepSeek({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'groq') {
    return createGroq({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'togetherai') {
    return createTogetherAI({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'fireworks') {
    return createFireworks({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'alibaba') {
    return createAlibaba({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'deepinfra') {
    return createDeepInfra({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'cerebras') {
    return createCerebras({ apiKey, baseURL: userBaseUrl, fetch })(model);
  }
  if (provider === 'huggingface') {
    // Chat completions: the dedicated client drops tool calls and their results from
    // the history, so a model would never learn what its tools returned.
    return createOpenAI({ name: 'huggingface', apiKey, baseURL: userBaseUrl ?? defaultUrl, fetch }).chat(model);
  }

  // Remaining OpenAI-compatible providers (openai, openrouter, nvidia, perplexity, ollama, luma, ai-gateway)
  const effectiveBaseUrl = baseUrl || PROVIDER_BASE_URLS[provider as ProviderName] || 'https://api.openai.com/v1';
  const openai = createOpenAI({ baseURL: effectiveBaseUrl, apiKey, fetch });
  if (openAiCompatUsesResponses(model, baseUrl, effectiveBaseUrl, !!tools?.length)) {
    return openai.responses(model);
  }
  return openai.chat(model);
}
