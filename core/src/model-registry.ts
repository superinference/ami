import * as https from 'https';
import * as http from 'http';
import { URL } from 'url';
import type { ProviderConfig } from './types';
import { catalogModelsForDetectedProvider } from './model-facts';
import {
  discoverFromModelList,
  modelCapabilitiesCacheDir,
  writeModelCapabilitiesCache,
  discoveryToCacheEntries,
  toApiProviderClass,
} from './model-capabilities';
import { getBedrockInferenceProfiles } from './bedrock';
import './tools/tool-utils';
import { isEssentialTrafficOnly } from './analytics';
import { log } from './logger';
import './config';
import { parseRetryAfterHeader } from './rate-limit-parser';
import { MODEL_LIST_BASE_DELAY_MS, MODEL_LIST_MAX_ATTEMPTS, classifyDiscoveryDiagnostic, connectivityProbeTarget, detectProvider, diagnoseModelDiscovery, extractErrorDetail, isTransientModelListError, makeAbortError, modelListTimeoutMs, providerKeyHint, sanitizeHeaderValue, suggestDeprecatedReplacement } from './model-registry-detect-provider';
import { installedCatalogModelIds, isCatalogListedModel } from './model-facts';
import type { ModelInfo, ProviderConnectivityResult, ValidateModelResult } from './model-registry-detect-provider';
import { buildModelStrings, modelMatchesVersionPrefix, modelStringsInitHooks, modelStringsSignature, rankClosestMatches, resolveModelAlias, suggestFamilyVersionFallback } from './model-registry-model-env-toggles';
import type { ProviderModelString } from './model-registry-model-env-toggles';
import type { ModelOverridesAffordance } from './model-registry-get-agent-model-options';
export { LEGACY_MODEL_REMAP_OPT_OUT_ENV, detectProvider, diagnoseModelDiscovery, extractErrorDetail, isLegacyModelRemapDisabled, listProviders, sanitizeHeaderValue, suggestDeprecatedReplacement } from './model-registry-detect-provider';
export type { ProviderConnectivityResult, ValidateModelResult } from './model-registry-detect-provider';
export { MODEL_ALIASES, MODEL_ENV_TOGGLES, MODEL_FAMILY_ALIASES, MODEL_SHORT_KEYS, getDefaultSubagentModel, getRuntimeMainLoopModel, isModelAlias, isModelFamilyAlias, isModelShortKey, modelMatchesVersionPrefix, modelStringsInitHooks, rankClosestMatches, resolveModelAlias, suggestFamilyVersionFallback } from './model-registry-model-env-toggles';
export type { ModelAlias, ProviderModelString, RuntimeMainLoopModelRequest } from './model-registry-model-env-toggles';
export { formatModelList, getAgentModelDisplay, getAgentModelOptions, getModelDescription, getModelDescriptionForModel, getModelDisplayName, getModelMetadata, getNewerVersionHint, resolveOverriddenModel } from './model-registry-get-agent-model-options';
export type { AgentModelOption, ModelOverridesAffordance } from './model-registry-get-agent-model-options';

/**
 * Low-level JSON GET for model discovery / connectivity probing.
 *
 * FUNCTIONAL (additive): accepts an optional {@link AbortSignal}. When supplied,
 * the in-flight request is torn down the instant the signal fires (and an already
 * -aborted signal rejects synchronously before any socket is opened) so a cancelled
 * `/model` listing / `/doctor connectivity` probe stops immediately instead of
 * running to the 10s timeout. Mirrors the reference's signal-threaded network waits
 * (services/api/withRetry.ts). A single `settled` latch + listener teardown ensures
 * the promise never double-settles when abort races the response/timeout.
 */
function httpGetJSON(
  url: string,
  headers: Record<string, string>,
  signal?: AbortSignal,
): Promise<unknown> {
  return new Promise((resolve, reject) => {
    if (signal?.aborted) { reject(makeAbortError()); return; }
    const parsed = new URL(url);
    const requester = parsed.protocol === 'https:' ? https : http;

    let settled = false;
    let onAbort: (() => void) | undefined;
    const finish = (apply: () => void): void => {
      if (settled) return;
      settled = true;
      if (onAbort) signal?.removeEventListener('abort', onAbort);
      apply();
    };

    const req = requester.get(url, {
      headers: { ...headers, Accept: 'application/json' },
      timeout: modelListTimeoutMs(),
    }, (res) => {
      const chunks: Buffer[] = [];
      res.on('data', (chunk: Buffer) => chunks.push(chunk));
      res.on('end', () => {
        const status = res.statusCode ?? 0;
        const bodyText = Buffer.concat(chunks).toString('utf-8');
        if (status < 200 || status >= 300) {
          // Parse the error body and surface the server's own human-readable
          // reason (data.message / data.error.message) on the thrown error, so
          // the diagnostic can tell the user WHY instead of a bare "HTTP 404".
          let detail: string | undefined;
          try { detail = extractErrorDetail(JSON.parse(bodyText)); } catch { /* non-JSON error body */ }
          const httpErr = new Error(`HTTP ${status}`) as Error & { statusCode: number; detail?: string; retryAfterMs?: number };
          httpErr.statusCode = status;
          if (detail) httpErr.detail = detail;
          // Capture a server-provided Retry-After so the discovery retry loop can
          // honor the advertised cool-down instead of blind backoff (parity with
          // the reference's withRetry Retry-After handling). Header names are
          // case-insensitive; Node lower-cases them.
          const retryAfterRaw = res.headers['retry-after'];
          const retryAfterMs = parseRetryAfterHeader(
            Array.isArray(retryAfterRaw) ? retryAfterRaw[0] : retryAfterRaw,
          );
          if (retryAfterMs !== null) httpErr.retryAfterMs = retryAfterMs;
          finish(() => reject(httpErr));
          return;
        }
        let payload: unknown;
        try {
          payload = JSON.parse(bodyText);
        } catch {
          finish(() => reject(new Error('Invalid JSON response')));
          return;
        }
        finish(() => resolve(payload));
      });
      res.on('error', (e) => finish(() => reject(e)));
    });

    if (signal) {
      onAbort = () => { req.destroy(); finish(() => reject(makeAbortError())); };
      signal.addEventListener('abort', onAbort, { once: true });
    }

    req.on('timeout', () => { req.destroy(); finish(() => reject(new Error('Timeout'))); });
    req.on('error', (e) => finish(() => reject(e)));
  });
}

/**
 * Test seam for the discovery retry loop: an injectable PRNG (for deterministic
 * jitter) and sleep (so tests don't actually wait). Mirrors provider.ts'
 * retryHooks seam so backoff timing is controllable without real delays.
 */
export const modelListRetryHooks: { random: () => number; sleep: (ms: number) => Promise<void> } = {
  random: Math.random,
  sleep: (ms: number) => new Promise(resolve => setTimeout(resolve, ms)),
};

/**
 * httpGetJSON with a bounded transient-error retry. Honors a server Retry-After
 * (captured onto the error by httpGetJSON) over blind backoff; otherwise waits
 * {@link MODEL_LIST_BASE_DELAY_MS} × 2^attempt with equal jitter (50–100%) to
 * de-synchronize concurrent callers. Rethrows the last error once attempts are
 * exhausted or the failure is non-transient.
 */
async function httpGetJSONRetrying(
  url: string,
  headers: Record<string, string>,
  signal?: AbortSignal,
): Promise<unknown> {
  let lastErr: unknown;
  for (let attempt = 0; attempt < MODEL_LIST_MAX_ATTEMPTS; attempt++) {
    try {
      return await httpGetJSON(url, headers, signal);
    } catch (err) {
      lastErr = err;
      if (attempt === MODEL_LIST_MAX_ATTEMPTS - 1 || !isTransientModelListError(err)) {
        throw err;
      }
      const retryAfterMs = (err as { retryAfterMs?: unknown })?.retryAfterMs;
      const waitMs = typeof retryAfterMs === 'number' && retryAfterMs > 0
        ? retryAfterMs
        : Math.round(MODEL_LIST_BASE_DELAY_MS * 2 ** attempt * (0.5 + 0.5 * modelListRetryHooks.random()));
      log('modelCapabilities', `[modelCapabilities] transient model-list error, retrying in ${waitMs}ms (attempt ${attempt + 1}/${MODEL_LIST_MAX_ATTEMPTS})`);
      await modelListRetryHooks.sleep(waitMs);
    }
  }
  throw lastErr;
}

export async function listModels(config: ProviderConfig, _signal?: AbortSignal): Promise<ModelInfo[]> {
  const provider = detectProvider(config);
  if (toApiProviderClass(provider) === 'bedrock') await ensureModelStringsInitialized(config);
  const ids = catalogModelsForDetectedProvider(provider);
  return ids.map(id => ({ id, name: id }));
}

/**
 * Like listModels, but surfaces a specific empty-state diagnostic instead of
 * silently swallowing failures. The success path is unchanged (diagnostic is
 * null whenever at least one model is returned), so callers that only need the
 * list can keep using listModels.
 */
const ESSENTIAL_TRAFFIC_SKIP_MSG =
  'Model capability refresh skipped: nonessential network traffic is disabled. '
  + 'Unset SUPERINFERENCE_DISABLE_NONESSENTIAL_TRAFFIC to enable live discovery.';

function openAiCompatRefreshAllowed(config: ProviderConfig): boolean {
  const base = (config.baseUrl ?? '').trim();
  if (!base) return false;
  const provider = detectProvider(config);
  if (provider === 'google') return false;
  return true;
}

const inFlightCapabilityRefresh = new Map<string, Promise<{ advertised: ModelInfo[]; registered: number }>>();

/**
 * Fetch an OpenAI-compatible `/models` payload and merge advertised context windows
 * and output caps into the dynamic capability overlay (catalog-listed ids only).
 * The committed catalog remains the picker allowlist; this call only enriches caps.
 */
export async function refreshAdvertisedModelCapabilities(
  config: ProviderConfig,
  signal?: AbortSignal,
): Promise<{ advertised: ModelInfo[]; registered: number }> {
  if (isEssentialTrafficOnly()) {
    throw new Error(ESSENTIAL_TRAFFIC_SKIP_MSG);
  }
  if (!openAiCompatRefreshAllowed(config)) {
    throw new Error('baseUrl is required for OpenAI-compatible capability refresh');
  }
  const provider = detectProvider(config);
  const key = `refresh:::${provider}:::${config.baseUrl ?? ''}:::${config.apiKey ?? ''}`;
  if (!signal) {
    const existing = inFlightCapabilityRefresh.get(key);
    if (existing) return existing;
  }
  const run = async (): Promise<{ advertised: ModelInfo[]; registered: number }> => {
    const baseUrl = config.baseUrl!.replace(/\/+$/, '');
    const url = `${baseUrl}/models`;
    const headers: Record<string, string> = {};
    if (config.apiKey) headers.Authorization = `Bearer ${sanitizeHeaderValue(config.apiKey)}`;
    const data = await httpGetJSONRetrying(url, headers, signal) as { data?: Array<Record<string, unknown>> };
    const raw = data.data || [];
    const models: ModelInfo[] = raw.map(m => ({
      id: String(m.id ?? ''),
      name: String(m.id ?? ''),
      owned_by: typeof m.owned_by === 'string' ? m.owned_by : undefined,
    }));
    const discovery = discoverFromModelList(raw);
    const cacheDir = modelCapabilitiesCacheDir();
    if (cacheDir) {
      const entries = discoveryToCacheEntries(discovery);
      if (entries.length > 0) {
        const wrote = writeModelCapabilitiesCache(cacheDir, entries);
        if (!wrote) log('modelCapabilities', '[modelCapabilities] cache unchanged, skipping write');
      }
    }
    log('modelCapabilities',
      `[modelCapabilities] refreshed ${models.length} advertised models`,
      {
        registered: discovery.registered.length,
        contextWindows: Object.keys(discovery.contextWindows).length,
      },
    );
    return { advertised: models, registered: discovery.registered.length };
  };
  const pending = run().finally(() => { inFlightCapabilityRefresh.delete(key); });
  if (!signal) inFlightCapabilityRefresh.set(key, pending);
  return pending;
}

async function maybeRefreshAdvertisedCapabilities(
  config: ProviderConfig,
  signal?: AbortSignal,
): Promise<string | null> {
  if (!openAiCompatRefreshAllowed(config)) return null;
  if (isEssentialTrafficOnly()) return ESSENTIAL_TRAFFIC_SKIP_MSG;
  try {
    const { advertised } = await refreshAdvertisedModelCapabilities(config, signal);
    if (advertised.length === 0) {
      return 'The model list endpoint returned an empty model list.';
    }
    return null;
  } catch (err) {
    return diagnoseModelDiscovery(err, detectProvider(config));
  }
}

export async function listModelsDiagnostic(
  config: ProviderConfig,
  signal?: AbortSignal,
): Promise<{ models: ModelInfo[]; diagnostic: string | null }> {
  const provider = detectProvider(config);
  if (toApiProviderClass(provider) === 'bedrock') await ensureModelStringsInitialized(config);
  const models = await listModels(config);
  let diagnostic: string | null = models.length > 0
    ? null
    : 'No catalog models are published for this provider.';
  const refreshNote = await maybeRefreshAdvertisedCapabilities(config, signal);
  if (refreshNote) {
    if (!diagnostic || refreshNote.includes('nonessential')) diagnostic = refreshNote;
    else if (models.length === 0) diagnostic = refreshNote;
  }
  return { models, diagnostic };
}

// Models that have already validated (provider+baseUrl+id) are never re-probed.
// Mirrors the reference's module-level validModelCache.
const validModelCache = new Set<string>();

/**
 * Actively probe the configured provider's reachability by issuing a real request
 * to its model-list endpoint and classifying the outcome. Respects the
 * essential-traffic-only privacy opt-out (a live probe is nonessential background
 * traffic → `status: 'skipped'`). A 2xx answer is `ok`; an endpoint that answers
 * with an auth/path error is `warn` + `reachable: true` (the network path is up,
 * the credentials or URL path are not); a timeout / DNS / connection-refused
 * failure is `error` + `reachable: false`. The single live-connectivity capability,
 * surfaced via `/doctor connectivity`.
 */
export async function probeProviderConnectivity(
  config: ProviderConfig,
  signal?: AbortSignal,
): Promise<ProviderConnectivityResult> {
  const provider = detectProvider(config);

  if (isEssentialTrafficOnly()) {
    return {
      provider,
      reachable: false,
      status: 'skipped',
      detail: `Connectivity probe skipped for ${provider}: nonessential network traffic is disabled. Unset SUPERINFERENCE_DISABLE_NONESSENTIAL_TRAFFIC to enable live probing.`,
      errorKind: 'none',
    };
  }

  const target = connectivityProbeTarget(provider, config);
  if (!target) {
    return {
      provider,
      reachable: false,
      status: 'error',
      detail: `No base URL configured for ${provider}. Set AI_BASE_URL (or pass --base-url) to probe connectivity.`,
      errorKind: 'network',
    };
  }

  const started = Date.now();
  try {
    await httpGetJSON(target.url, target.headers, signal);
    const latencyMs = Date.now() - started;
    return {
      provider,
      reachable: true,
      status: 'ok',
      detail: `Reached ${provider} at ${target.url} (${latencyMs}ms).`,
      errorKind: 'none',
      latencyMs,
    };
  } catch (err) {
    const latencyMs = Date.now() - started;
    const diagnostic = diagnoseModelDiscovery(err, provider);
    const errorKind = classifyDiscoveryDiagnostic(diagnostic);
    // An auth/path (api) error proves the endpoint answered → the network path is
    // reachable; only a timeout / DNS / connection-refused is a true connectivity
    // failure. Mirrors the reference's connectivity-vs-config distinction.
    const reachable = errorKind === 'auth' || errorKind === 'api';
    return {
      provider,
      reachable,
      status: reachable ? 'warn' : 'error',
      detail: diagnostic,
      errorKind,
      latencyMs,
    };
  }
}

const modelStringsCache = new Map<string, ProviderModelString[]>();
const modelStringsInFlight = new Map<string, Promise<ProviderModelString[]>>();

/**
 * Await-until-ready barrier that resolves the Bedrock inference profiles (via the
 * {@link modelStringsInitHooks} seam) and caches the resulting per-provider
 * model-string snapshot before it is used to build a model-option list — so a Bedrock
 * selection UI shows region/profile-correct strings rather than interim defaults
 * (parity: the reference's ensureModelStringsInitialized). A snapshot already cached for
 * the current signature returns immediately WITHOUT re-resolving (the idempotent fast
 * path), and concurrent callers for the same signature share a single in-flight
 * resolution (sequential-guarded). For a non-Bedrock provider the resolver returns an
 * empty profile list and the snapshot is the canonical ids unchanged. Returns the
 * resolved snapshot. Awaited by {@link listModels} / {@link listModelsDiagnostic} on
 * the Bedrock static-list path.
 */
export async function ensureModelStringsInitialized(config: ProviderConfig): Promise<ProviderModelString[]> {
  const sig = modelStringsSignature(config);
  const cached = modelStringsCache.get(sig);
  if (cached) return cached;
  const existing = modelStringsInFlight.get(sig);
  if (existing) return existing;
  const pending = (async () => {
    const isBedrock = toApiProviderClass(detectProvider(config)) === 'bedrock';
    // Only the Bedrock path has a profile fetch to await; every other provider
    // resolves synchronously with an empty profile list (canonical ids unchanged).
    const profiles = isBedrock ? await modelStringsInitHooks.resolveBedrockProfiles() : [];
    const strings = buildModelStrings(config, profiles);
    modelStringsCache.set(sig, strings);
    return strings;
  })().finally(() => { modelStringsInFlight.delete(sig); });
  modelStringsInFlight.set(sig, pending);
  return pending;
}

export function getBuiltinModelStrings(config: ProviderConfig): ProviderModelString[] {
  // Serve the initialized snapshot when the barrier has run for this signature;
  // otherwise compute the interim default inline from the current env (parity with
  // the reference's getModelStrings falling through to built-in strings pre-init).
  const cached = modelStringsCache.get(modelStringsSignature(config));
  if (cached) return cached;
  return buildModelStrings(config, getBedrockInferenceProfiles());
}

export async function validateModel(
  config: ProviderConfig,
  modelId: string,
  _signal?: AbortSignal,
): Promise<ValidateModelResult> {
  void config;
  const normalized = (modelId ?? '').trim();
  const available = installedCatalogModelIds();
  if (normalized === '') {
    return { valid: false, available, reason: 'Model name cannot be empty', errorKind: 'none' };
  }

  const effective = resolveModelAlias(normalized) ?? normalized;
  const catalogKey = effective.toLowerCase();

  if (!isCatalogListedModel(catalogKey)) {
    return {
      valid: false,
      available,
      reason: `Model "${catalogKey}" is not in the published catalog.`,
      errorKind: 'none',
    };
  }

  const cacheKey = `${detectProvider(config)}:::${config.baseUrl ?? ''}:::${catalogKey}`;
  validModelCache.add(cacheKey);
  return { valid: true, available, errorKind: 'none' };
}

/**
 * Canonical introspection descriptor for the settings-driven `modelOverrides`
 * affordance (parity: the reference's applyModelOverrides, utils/model/
 * modelStrings.ts:L57-L76). The resolution/display path for `modelOverrides`
 * already exists end to end — the `modelOverrides` settings key
 * ({@link ProviderConfig}), its config-waterfall loader + forward apply
 * (common/provider-config: loadModelOverrides / applyModelOverride on the send
 * path), the inverse map ({@link resolveOverriddenModel} / provider.ts'
 * CANONICAL_ID_TO_KEY), and the `/model` picker's clean-name display. What was
 * MISSING is the repo-mandated INTROSPECTION surface describing the knob: this
 * single descriptor is surfaced in `ami --introspect` (modelOverrides) so the
 * affordance — its key, map shape, scopes, and capability-preserving semantics —
 * is discoverable, closing the "no /config or introspection surface describing it"
 * parity gap. The SINGLE human-facing description of the knob (no parallel copy).
 */
export const MODEL_OVERRIDES_AFFORDANCE: ModelOverridesAffordance = {
  settingsKey: 'modelOverrides',
  valueShape: 'Record<canonicalModelId, providerModelString>',
  scopes: ['managed', 'project', 'global', 'local'],
  capabilityPreserving: true,
  description:
    'Map a canonical first-party model id to an arbitrary provider-specific model string ' +
    '(typically a Bedrock inference-profile ARN, or any gateway-specific deployment id). ' +
    'The canonical id still drives every capability / context-window / output-ceiling ' +
    'lookup; only the string SENT to the provider is overridden. A model may be pinned by ' +
    'EITHER its canonical id or the override string and gets identical capability-correct routing.',
};
