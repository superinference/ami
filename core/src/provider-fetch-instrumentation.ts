// Split from provider.ts (hand extraction — move-only fetch instrumentation).
import { randomUUID } from 'node:crypto';
import { appendFile as fsAppendFile, mkdir as fsMkdir } from 'node:fs/promises';
import { join as pathJoin, dirname as pathDirname } from 'node:path';
import { log, logError } from './logger';
import { MTLS_ENV, NODE_EXTRA_CA_CERTS_ENV, SYSTEM_CA_NODE_OPTIONS } from './utils/mtls';
import { buildRequestDumpEntries, getOrCreateDumpState } from './dump-prompts';
import type { ProviderConfig } from './types';
import {
  REQUEST_ID_HEADER, dumpPromptsEnabled, getPromptDumpDir, readDumpSseChunks,
} from './provider-with-eager-tool-streaming';
import type { PromptDumpDeps } from './provider-with-eager-tool-streaming';
import { requestUrl } from './provider-record-network-trust-diagnostics';


export function isFirstPartyBaseUrl(
  baseUrl: string | undefined,
  domains: readonly string[],
): boolean {
  if (!baseUrl) return false;
  let host: string;
  try {
    host = new URL(baseUrl).hostname.toLowerCase();
  } catch {
    return false;
  }
  return domains.some(d => {
    const dl = d.toLowerCase();
    return host === dl || host.endsWith(`.${dl}`);
  });
}

export const requestIdHooks: { generate: () => string } = { generate: randomUUID };

/**
 * Managed cloud gateways that log NO client request-id and whose strict proxies
 * risk 4xx-rejecting an unknown header (inc-4029 class). Mirrors the reference's
 * `getAPIProvider() === 'firstParty'` gate in buildFetch (client.ts:L364-367),
 * which injects the correlation header ONLY on the first-party Anthropic path and
 * never on Bedrock/Vertex/Foundry.
 */
const REQUEST_ID_INCOMPATIBLE_PROVIDERS: ReadonlySet<string> = new Set([
  'amazon-bedrock',
  'anthropic-vertex',
  'google-vertex',
  'azure-openai',
]);

/**
 * True when the resolved endpoint is safe to carry AMI's client request-id
 * header — i.e. a direct first-party-style API rather than a managed cloud
 * gateway (Bedrock/Vertex/Foundry) that drops it and may reject unknown headers.
 */
export function endpointAcceptsClientRequestId(provider: string | undefined): boolean {
  return !(provider !== undefined && REQUEST_ID_INCOMPATIBLE_PROVIDERS.has(provider));
}

/**
 * L6: build the client request-id header for an outgoing API call. Returns a
 * single `{ 'x-superinference-request-id': <uuid> }` entry so logs on both ends
 * can be correlated. Purely ADDITIVE: if the caller/config already set that
 * header (any casing), returns `{}` so the caller's value is never overwritten.
 * Also returns `{}` when `inject` is false (the endpoint is a managed gateway
 * that rejects unknown headers — see {@link endpointAcceptsClientRequestId}).
 */
export function buildRequestIdHeader(
  existingHeaders?: Record<string, string>,
  inject = true,
): Record<string, string> {
  if (!inject) return {};
  if (existingHeaders) {
    for (const key of Object.keys(existingHeaders)) {
      if (key.toLowerCase() === REQUEST_ID_HEADER) return {};
    }
  }
  return { [REQUEST_ID_HEADER]: requestIdHooks.generate() };
}

/**
 * Resolve the client request-id to use for a call: REUSE a caller-provided
 * `x-superinference-request-id` header (any casing) so the id on the wire and the
 * id surfaced on an error are the same, otherwise MINT a fresh one — but only when
 * {@link endpointAcceptsClientRequestId} allows it (managed gateways get no id, as
 * their strict proxies reject unknown headers). Returns undefined when no id should
 * be used, so the gateway path stays header-free and unchanged.
 */
export function resolveClientRequestId(
  config: Pick<ProviderConfig, 'extraHeaders'>,
  provider: string | undefined,
): string | undefined {
  if (config.extraHeaders) {
    for (const [k, v] of Object.entries(config.extraHeaders)) {
      if (k.toLowerCase() === REQUEST_ID_HEADER && v) return v;
    }
  }
  return endpointAcceptsClientRequestId(provider) ? requestIdHooks.generate() : undefined;
}

/**
 * Response-header names a provider/gateway may carry a per-request correlation id
 * under (first match wins). This is the SERVER-returned id surfaced on a `done` /
 * `error` chunk's {@link StreamChunk.responseHeaders} — distinct from the CLIENT
 * id minted via {@link buildRequestIdHeader} ({@link REQUEST_ID_HEADER}), though
 * the latter is in the list so a gateway that echoes it back is still matched.
 * Single source for every caller that needs the generation request-id (title /
 * branch-name aux queries, the cache-preserving prompt-suggestion fork): parity
 * with the reference recording `response.message.id` / the first assistant message's
 * `requestId` for RL-dataset joins. Lower-cased lookup.
 */
export const PROVIDER_RESPONSE_REQUEST_ID_HEADERS = [
  'anthropic-request-id',
  REQUEST_ID_HEADER,
  'x-request-id',
  'request-id',
  'openai-request-id',
] as const;

/**
 * Pull the provider/gateway correlation id out of a response's headers
 * (case-insensitive, first {@link PROVIDER_RESPONSE_REQUEST_ID_HEADERS} match).
 * Returns `undefined` when no header is present or `headers` is omitted. Used to
 * capture the generation request-id of a forked/background LLM run so it can be
 * joined back to telemetry / RL datasets (parity: the reference's `generationRequestId`).
 */
export function extractProviderRequestId(headers?: Record<string, string>): string | undefined {
  if (!headers) return undefined;
  const lower: Record<string, string> = {};
  for (const [k, v] of Object.entries(headers)) lower[k.toLowerCase()] = v;
  for (const name of PROVIDER_RESPONSE_REQUEST_ID_HEADERS) {
    const v = lower[name];
    if (v) return v;
  }
  return undefined;
}

/**
 * Wrap a fetch so each outgoing API request emits a debug trace of its pathname
 * and client request-id to the shared logger (gated by `AMI_DEBUG_LOG_LEVEL` /
 * component filter, like every other `log()` call — no new env knob). The id is
 * generated specifically so TIMEOUTS, which return no server request-id, can
 * still be correlated with server logs. Mirrors the reference's `[API REQUEST]`
 * buildFetch trace (client.ts:L380-383). Never throws — tracing can't perturb the
 * live request. No-op passthrough when `baseFetch` is undefined and no wrapper is
 * otherwise needed is handled by the caller.
 */
export function withRequestIdDebugTrace(
  baseFetch: typeof globalThis.fetch | undefined,
  source: string,
): typeof globalThis.fetch {
  const base = baseFetch ?? globalThis.fetch;
  return (async (input: any, init?: any) => { // eslint-disable-line @typescript-eslint/no-explicit-any
    let pathname = '<unknown>';
    try {
      const url = requestUrl(input as string | URL | { url?: unknown });
      const headers = new Headers(init?.headers as Record<string, string> | undefined);
      const id = headers.get(REQUEST_ID_HEADER);
      pathname = url ? new URL(url).pathname : '<unknown>';
      log('api', `[API REQUEST] ${pathname}${id ? ` ${REQUEST_ID_HEADER}=${id}` : ''} source=${source}`);
    } catch {
      // Never let tracing crash the fetch.
    }
    // Complete the request→response→error trace triad: forward the provider-SDK
    // transport RESPONSE status and any transport ERROR to the same debug sink the
    // request line uses (routed to stderr when isDebugToStderr()). Mirrors the reference's
    // createStderrLogger INFO/ERROR legs (services/api/client.ts:L73-86),
    // adapted to AMI's fetch-wrapper layer so a timeout/5xx/dropped connection is
    // visible in the same trace as its request. A non-ok status is logged at WARN
    // so it surfaces even when the level is raised above `debug`. All logging is
    // best-effort and NEVER perturbs the live request or masks the real error.
    try {
      const res = await base(input, init);
      try {
        log('api', `[API RESPONSE] ${pathname} status=${res.status} source=${source}`, undefined, res.ok ? 'debug' : 'warn');
      } catch {
        // Tracing must not perturb the returned response.
      }
      return res;
    } catch (err) {
      try {
        logError('api', `[API ERROR] ${pathname} source=${source}: ${err instanceof Error ? err.message : String(err)}`);
      } catch {
        // Never let tracing mask the original transport failure.
      }
      throw err;
    }
  }) as typeof globalThis.fetch;
}

/** Default JSONL appender: ensure the directory exists, then append one line. */
/**
 * Per-file serializer for the prompt-dump appends. Each line is mkdir + appendFile (two
 * awaits); issued concurrently, a later line could COMPLETE first, so a `response` line
 * could land in the file before the `init`/`message` lines of the same request. Every
 * append to one file now runs strictly after the previous one settles. Returns the
 * job's own completion; a failed job never blocks later ones.
 */
const dumpWriteChains = new Map<string, Promise<void>>();

export function serializedDumpWrite(filePath: string, job: () => Promise<void>): Promise<void> {
  const prev = dumpWriteChains.get(filePath) ?? Promise.resolve();
  const next = prev.then(job, job);
  const settled = next.catch(() => { /* surfaced to this job's caller only */ });
  dumpWriteChains.set(filePath, settled);
  void settled.then(() => { if (dumpWriteChains.get(filePath) === settled) dumpWriteChains.delete(filePath); });
  return next;
}

function appendDumpLine(filePath: string, line: string): Promise<void> {
  return serializedDumpWrite(filePath, async () => {
    await fsMkdir(pathDirname(filePath), { recursive: true });
    await fsAppendFile(filePath, line + '\n');
  });
}

/**
 * Compose a prompt/response debug-dump wrapper over `fetchImpl`. Returns
 * `fetchImpl` UNCHANGED (same reference) when dumping is disabled, so callers can
 * wrap unconditionally without altering identity-based branching or incurring any
 * overhead. See the section comment above for the two safety invariants.
 */
export function withPromptDump(
  fetchImpl: typeof globalThis.fetch,
  deps: PromptDumpDeps = {},
): typeof globalThis.fetch {
  const enabled = deps.enabled ?? dumpPromptsEnabled();
  if (!enabled) return fetchImpl;

  const dir = deps.dir ?? getPromptDumpDir();
  const sessionId = deps.sessionId ?? String(process.pid);
  const filePath = pathJoin(dir, `prompts-${sessionId}.jsonl`);
  const now = deps.now ?? (() => new Date().toISOString());
  const defer = deps.defer ?? ((fn: () => void) => { setImmediate(fn); });
  const write = deps.write ?? appendDumpLine;

  const safeWrite = (line: string): void => {
    try { void Promise.resolve(write(filePath, line)).catch(() => {}); } catch { /* best effort */ }
  };

  return (async (input: Parameters<typeof globalThis.fetch>[0], init?: RequestInit): Promise<Response> => {
    let timestamp: string | undefined;
    if (init?.method === 'POST' && typeof init.body === 'string') {
      timestamp = now();
      const body = init.body;
      const ts = timestamp;
      // Defer the parse+serialize (body carries the system prompt + every tool
      // schema — can be MBs) so it never blocks the live request. The per-session
      // DumpState deduplicates: the (multi-MB) system/tools blob is emitted ONCE
      // as `init`, then only as `system_update` when it actually drifts, and each
      // turn adds just the new user `message` — not the whole body again.
      defer(() => {
        try {
          const parsed: unknown = JSON.parse(body);
          if (parsed !== null && typeof parsed === 'object') {
            const state = getOrCreateDumpState(sessionId);
            for (const line of buildRequestDumpEntries(state, parsed as Record<string, unknown>, ts)) {
              safeWrite(line);
            }
          }
        } catch { /* ignore non-JSON / malformed body */ }
      });
    }

    const response = await fetchImpl(input, init);

    if (timestamp && response.ok) {
      // clone() so reading the capture stream never consumes the body the caller
      // reads. Fire-and-forget: the live call has already returned to the caller.
      const cloned = response.clone();
      const ts = timestamp;
      void (async () => {
        try {
          const ct = cloned.headers.get('content-type') ?? '';
          let data: unknown;
          if (ct.includes('text/event-stream') && cloned.body) {
            data = { stream: true, chunks: await readDumpSseChunks(cloned.body) };
          } else {
            data = await cloned.json();
          }
          safeWrite(JSON.stringify({ type: 'response', timestamp: ts, data }));
        } catch { /* best effort — never affect the live request */ }
      })();
    }

    return response;
  }) as typeof globalThis.fetch;
}

/**
 * Network/TLS env knobs surfaced via `ami --introspect` (repo invariant: every
 * capability is discoverable). Co-located with the transport code that reads them
 * so the manifest and runtime behavior cannot drift. Spread into the CLI feature
 * manifest's `experimentalEnvFlags` (cli/src/index.ts).
 */
export const NETWORK_ENV_FLAGS: ReadonlyArray<{ flag: string; affects: string; description: string }> = [
  {
    flag: 'AMI_PROXY_RESOLVES_HOSTS',
    affects: 'proxy-dns',
    description: 'Truthy to let the proxy resolve DNS: the dispatcher hands the raw hostname to the proxy instead of resolving it locally, for sandboxes where DNS is only reachable through the proxy (also accepts CLAUDE_CODE_PROXY_RESOLVES_HOSTS)',
  },
  {
    flag: MTLS_ENV.ca,
    affects: 'tls-trust',
    description: 'Custom CA bundle (file path or inline PEM) to TRUST for the upstream/proxy; merged WITH the bundled Mozilla roots (never replacing them) on the proxy/mTLS dispatcher so a private-CA endpoint is trusted without losing the default store',
  },
  {
    flag: NODE_EXTRA_CA_CERTS_ENV,
    affects: 'tls-trust',
    description: 'Node ambient extra-CA file; its contents are additionally merged onto the custom proxy/mTLS dispatcher trust store (Node honors it natively for non-dispatcher connections)',
  },
  {
    flag: SYSTEM_CA_NODE_OPTIONS.join(' / '),
    affects: 'tls-trust',
    description: 'Node.js options (on the command line or in NODE_OPTIONS) that make proxied and mTLS connections also trust the operating system\'s certificate store, besides the bundled certificates',
  },
];

/** Calls `onEnd` when a response body carries the `[DONE]` that closes an OpenAI-style stream. */
export function withStreamEndWitness(inner: typeof fetch, onEnd: () => void): typeof fetch {
  return (async (input: Parameters<typeof fetch>[0], init?: Parameters<typeof fetch>[1]) => {
    const res = await inner(input, init);
    if (!res.ok || !res.body) return res;
    const decoder = new TextDecoder();
    let tail = '';
    const watch = new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        const text = tail + decoder.decode(chunk, { stream: true });
        if (/(^|\n)data: ?\[DONE\]/.test(text)) onEnd();
        // Enough to join a marker split across two chunks.
        tail = text.slice(-16);
        controller.enqueue(chunk);
      },
    });
    return new Response(res.body.pipeThrough(watch), res);
  }) as typeof fetch;
}
