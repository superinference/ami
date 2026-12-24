// Split from hooks.ts (hand-extracted; behavior preserved).
import type { Message } from './types';
import { log as coreLog } from './logger';
import { validateUrlSafety, pinnedDnsLookup } from './tools/web-utils';
import { getSmallFastModel } from './model-capabilities';
import {
  createVerificationOutputTool,
  parseVerificationToolInput,
  VERIFICATION_OUTPUT_TOOL_NAME,
} from './tools/synthetic-output';
import { sanitizeHookOutput } from './hooks-session-context';
import {
  DEFAULT_HTTP_HOOK_TIMEOUT_MS,
  HOOK_VERIFICATION_CONTRACT,
  formatHttpHookBlockedMessage,
} from './hooks-hook-event-catalog';
import {
  HOOK_AGENT_DISALLOWED_TOOLS,
  MAX_AGENT_TURNS,
  combineHookAbort,
  isHttpHookUrlAllowed,
  resolveHookTimeoutMs,
} from './hooks-event-concurrency-limiter';
import { interpolateHookHeaderEnv } from './hooks-validate-hook-decision-output';
import {
  buildAgentHookSystemPrompt,
  buildStructuredOutputEnforcementNudge,
  parseHookVerification,
  substituteHookArguments,
} from './hooks-async-rewake-delivery-message';
import type {
  AgentHookConfig,
  CommandHookConfig,
  HttpHookConfig,
  HttpHookPolicy,
  PromptHookConfig,
} from './hooks-command-hook-config';
import type { EngineFactory } from './hooks-with-frontmatter-hook-plugin-root';
import type { HookOutcome } from './hooks-create-prompt-line-scanner';
import { runHttpHookViaProxyForManager } from './hooks-hook-manager-http-proxy-run';

/** Minimal {@link HookManager} surface for engine/HTTP hook runners. */
export type HookManagerEngineHttpRunHost = {
  _engineFactory: EngineFactory | null;
  _providerConfig: unknown;
  _cwd: string;
  _conversationHistoryProvider?: () => Message[];
  _hookEnginePermissionMode: string;
  _engineHookDepth: number;
  _httpHookPolicy: HttpHookPolicy;
  _validateUrlSafety: typeof validateUrlSafety;
  _proxiedHookFetch: typeof fetch | undefined;
  resolveHookTranscriptPath(): string | undefined;
  emitHookError(
    config: CommandHookConfig | PromptHookConfig | HttpHookConfig | AgentHookConfig,
    error: string,
  ): void;
  emit(event: 'hookError', payload: Record<string, unknown>): boolean;
};

/**
 * Shared runner for engine-backed hooks (prompt + agent).
 */
export async function runEngineHookForManager(
  host: HookManagerEngineHttpRunHost,
  
  kind: 'prompt' | 'agent',
  promptText: string,
  dataLabel: string,
  model: string | undefined,
  timeoutSeconds: number | undefined,
  defaultMs: number,
  eventData: string,
  signal?: AbortSignal,
  // Live-output sink (progress streaming): when supplied, the accumulating model
  // text is mirrored here on each `text_delta` so {@link streamHookProgress} can
  // publish incremental progress while the hook sub-engine runs — the reference's
  // execPromptHook / execAgentHook live `setResponseLength` affordance. Absent
  // for callers that don't stream progress (background/async firing).
  live?: { stdout: string; stderr: string },
  // Per-run options threaded from the typed hook config. `enforceStructuredOutput`
  // re-prompts an agent hook that stopped without a verification-tool verdict
  // (the reference's registerStructuredOutputEnforcement); agent-only.
  opts?: { enforceStructuredOutput?: boolean },
): Promise<{ output: string; error?: string }> {
  if (!host._engineFactory) {
    coreLog('hooks', `${kind} hook skipped: no engine factory available`);
    return { output: '' };
  }
  const providerConfig: Record<string, unknown> = { ...(host._providerConfig as Record<string, unknown> || {}) };
  if (model) {
    providerConfig.model = model;
  } else {
    // A prompt OR agent hook is a cheap verification verdict — default it to the
    // operator-configured small/fast model when one is set, so it doesn't burn the
    // main model's budget/latency. Parity: BOTH execPromptHook AND execAgentHook
    // default `model: hook.model ?? getSmallFastModel()` (execAgentHook.ts:L118).
    // With no env set, getSmallFastModel() returns undefined and the session model
    // is kept unchanged (current behavior preserved).
    const fast = getSmallFastModel();
    if (fast) providerConfig.model = fast;
  }

  const timeoutMs = resolveHookTimeoutMs(timeoutSeconds, defaultMs);
  const abort = combineHookAbort(signal, timeoutMs);

  // AGENT hooks are multi-turn stop/plan verifiers: give them a dedicated
  // verification system prompt, tell them where the conversation transcript is,
  // and scope-allow Read of exactly that transcript file so they can inspect the
  // prior conversation without a permission prompt (the reference execAgentHook
  // parity). Prompt hooks are single-shot verdicts and get none of host.
  const agentExtras: Record<string, unknown> = {};
  if (kind === 'agent') {
    const transcriptPath = host.resolveHookTranscriptPath();
    agentExtras.appendSystemPrompt = buildAgentHookSystemPrompt(transcriptPath);
    if (transcriptPath) {
      agentExtras.permissionRules = [{ tool: 'file_read', pattern: transcriptPath, action: 'allow' as const }];
    }
  }

  // PROMPT hooks evaluate a single-shot condition; when a conversation-history
  // provider is wired, seed the hook sub-engine with the live conversation so the
  // LLM judges the condition IN CONTEXT (e.g. "block only if the user did not
  // already agree earlier") rather than against the self-contained event payload
  // alone. The seeded messages become the sub-engine's prior turns and the hook's
  // composed user message is appended by submit() — exactly the reference's
  // execPromptHook `messagesToQuery = [...messages, userMessage]`. AGENT hooks are
  // excluded on purpose: they inspect the transcript FILE via the scoped Read
  // grant above, so inlining history too would double the context. An empty/absent
  // history leaves the prior (no-seed) behavior unchanged.
  const promptExtras: Record<string, unknown> = {};
  if (kind === 'prompt' && host._conversationHistoryProvider) {
    const history = host._conversationHistoryProvider();
    if (history.length > 0) promptExtras.initialMessages = [...history];
  }

  const engine = host._engineFactory({
    provider: providerConfig,
    cwd: host._cwd,
    // Advertise the reusable verification-result tool so an AI-driven hook can
    // return a one-call structured {ok, reason} verdict instead of free prose
    // (parity: the reference's createStructuredOutputTool, used by agent/prompt
    // hooks and background verification). The {ok,reason} text contract below
    // stays as the fallback, so a hook that answers in prose still parses.
    tools: [createVerificationOutputTool()],
    ...agentExtras,
    ...promptExtras,
    // Run under the session's permission context (not blanket auto-allow unless
    // that is the session's mode), so a hook agent cannot exceed the user's grant.
    permissionMode: host._hookEnginePermissionMode,
    abortController: abort.controller,
    disallowedTools: HOOK_AGENT_DISALLOWED_TOOLS,
    // Disable extended thinking for hook evaluation — a verification hook needs a
    // fast structured verdict, not a reasoning trace (the reference's
    // thinkingConfig:{type:'disabled'} for prompt/agent hooks).
    disableThinking: true,
    // Hard turn-count cap on agent (multi-turn) hooks so a verification agent
    // cannot loop indefinitely even inside the timeout budget (MAX_AGENT_TURNS).
    // Prompt hooks are single-shot, so the cap only applies to the agent kind.
    ...(kind === 'agent' ? { maxTurns: MAX_AGENT_TURNS } : {}),
  });

  // Compose the hook prompt, then prepend the {ok, reason} verification contract
  // so an AI-driven hook returns a parseable decision rather than free prose
  // (the reference's hookResponseSchema). When the prompt references the hook input
  // via a placeholder ($ARGUMENTS / $ARGUMENTS[n] / $n), substitute it in place
  // (the reference's addArgumentsToPrompt); otherwise append the event data under
  // the per-kind `dataLabel` ('Event data' / 'Context').
  const hasArgPlaceholder = /\$ARGUMENTS|\$\d/.test(promptText);
  const body = hasArgPlaceholder
    ? substituteHookArguments(promptText, eventData)
    : `${promptText}\n\n${dataLabel}:\n${eventData}`;
  const fullPrompt = `${HOOK_VERIFICATION_CONTRACT}\n\n${body}`;
  // Introspection debug trace (the reference execPromptHook's logForDebugging
  // "Processing prompt hook with prompt: …"): the exact processed prompt the
  // hook evaluates, so `--debug` / AMI_DEBUG_TO_STDERR reveals what it saw.
  coreLog('hooks', `${kind} hook processing prompt: ${body}`);
  let result = '';
  // Structured verdict captured from a verification-tool call (parity: the reference's
  // createStructuredOutputTool one-call verdict), preferred over the
  // free-text {ok,reason} contract when the hook used the tool.
  let toolVerdict: { ok: boolean; reason?: string } | undefined;
  let error: string | undefined;
  // Distinguish a cancelled/timed-out/errored run from a genuine completion: a
  // run that did not finish produced NO trustworthy verdict, so its partial
  // model text must NEVER be returned as a hook decision (the reference's
  // execPromptHook/execAgentHook return a 'cancelled'/non_blocking_error
  // outcome on abort/error, not the partial text).
  let errored = false;
  // Capture how the hook sub-engine terminated so a run that exhausted the
  // MAX_AGENT_TURNS cap (a multi-turn agent hook that never converged on a
  // verdict) gets a DISTINCT diagnostic — separate from a timeout/abort/error
  // or a conforming/non-conforming reply (the reference's execAgentHook logs
  // "Agent hook did not complete within N turns" as its own outcome, so an
  // operator can tell a stop/verify hook gave up on turns vs. on the clock).
  let exitReason: string | undefined;
  // Recursion guard (the reference's execPromptHook builds the user message directly
  // via createUserMessage "to avoid re-firing UserPromptSubmit hooks and cause
  // infinite recursion"): mark that an engine-backed hook is running so a sub-engine
  // sharing this HookManager cannot re-enter the UserPromptSubmit pipeline and
  // fork-bomb. {@link executeUserPromptSubmit} short-circuits while the depth is > 0.
  // Consume one engine submit stream into the shared accumulators (result /
  // toolVerdict / exitReason / error). Factored out so the structured-output
  // enforcement re-prompt can drive a SECOND submit through the identical event
  // handling without duplicating it.
  const consume = async (stream: AsyncIterable<{ type: string; text?: string; error?: string; toolName?: string; input?: Record<string, unknown>; exitReason?: string }>): Promise<void> => {
    for await (const event of stream) {
      if (abort.aborted()) break;
      if (event.type === 'text_delta' && event.text) {
        result += event.text;
        // Mirror the accumulating model text into the live sink so the progress
        // poll surfaces partial output/length while the hook sub-engine streams
        // (the reference's live setResponseLength affordance). No-op when the
        // caller supplied no sink (background/async firing).
        if (live) live.stdout = result;
      }
      // A verification-tool call carries the verdict directly in its input — the
      // last such call wins (a hook calls it exactly once per its instruction).
      if (event.type === 'tool_use_start' && event.toolName === VERIFICATION_OUTPUT_TOOL_NAME) {
        const v = parseVerificationToolInput(event.input);
        if (v) toolVerdict = v;
      }
      if (event.type === 'done') exitReason = event.exitReason;
      if (event.type === 'error') { error = event.error || 'hook engine error'; errored = true; break; }
    }
  };
  host._engineHookDepth++;
  try {
    await consume(engine.submit(fullPrompt));
    // Structured-output enforcement (the reference's registerStructuredOutputEnforcement,
    // hookHelpers.ts L66-L83): an agent hook that stopped WITHOUT ever calling the
    // verification tool produced no machine-readable verdict. When the hook opted in
    // via `enforceStructuredOutput`, re-prompt it ONCE with a precise nudge naming
    // the tool, instead of silently falling back to free-text. Only when the first
    // run completed cleanly (not aborted / errored) — a cancelled/errored run has no
    // model to nudge. Agent-only (prompt hooks are single-shot by contract).
    if (
      kind === 'agent' && opts?.enforceStructuredOutput &&
      !toolVerdict && !errored && !abort.aborted()
    ) {
      coreLog('hooks', `agent hook stopped without a ${VERIFICATION_OUTPUT_TOOL_NAME} verdict — enforcing structured output (one re-prompt)`);
      await consume(engine.submit(buildStructuredOutputEnforcementNudge()));
    }
  } catch (err) {
    error = String(err);
    errored = true;
    coreLog('hooks', `${kind} hook error: ${err}`);
  } finally {
    host._engineHookDepth--;
    abort.cleanup();
    engine.shutdown?.();
  }
  if (abort.timedOut()) coreLog('hooks', `${kind} hook hard-timeout after ${timeoutMs}ms`);
  // Turn-budget exhaustion diagnostic, distinct from a timeout: an agent hook
  // that ran out the MAX_AGENT_TURNS cap without converging on a verdict is a
  // different operator signal than a wall-clock timeout (the reference's "Agent
  // hook did not complete within N turns"). Only agent (multi-turn) hooks carry
  // the cap, so this is reported for `agent` kind only, and only when the run
  // produced no structured verdict (a hook that already answered via the
  // verification tool completed regardless of the engine's exit reason).
  // Surfaced on the observable `hookError` channel (engine → debug log +
  // analytics), never fed to the model, so the give-up is introspectable.
  if (
    kind === 'agent' && !toolVerdict && !abort.timedOut() && !abort.aborted() &&
    (exitReason === 'max_turns' || exitReason === 'max_steps')
  ) {
    const msg = `Agent hook did not complete within ${MAX_AGENT_TURNS} turns (exitReason: ${exitReason})`;
    coreLog('hooks', msg);
    host.emit('hookError', { hookType: 'agent', hook: 'agent hook', error: msg });
  }
  // Introspection debug trace (the reference's "Model response: …"): the raw
  // reply the hook produced, logged before any decision is derived from it.
  coreLog('hooks', `${kind} hook model reply: ${result}`);
  // A cancelled/timed-out/errored run yields no decision — discard the partial
  // output (never block/allow on half a reply) and report the run as failed so
  // a `once` hook retries instead of self-removing.
  if (abort.aborted() || errored) {
    const why = abort.timedOut() ? 'timed out' : abort.aborted() ? 'cancelled' : `errored: ${error}`;
    coreLog('hooks', `${kind} hook did not complete (${why}) — discarding partial output`);
    return { output: '', error: error ?? why };
  }
  // Structured verification result → block (ok:false) or allow (ok:true). A
  // one-call verdict from the verification tool is authoritative; otherwise fall
  // back to parsing a free-text {ok,reason} object from the model's reply.
  const verification = toolVerdict ?? parseHookVerification(result);
  if (verification) {
    // the reference wording parity: "<Prompt|Agent> hook condition was not met: …"
    const label = kind === 'agent' ? 'Agent' : 'Prompt';
    coreLog('hooks', verification.ok
      ? `${kind} hook condition was met`
      : `${kind} hook condition was not met: ${verification.reason ?? 'condition not met'}`);
    return {
      output: verification.ok ? '' : `DENY:${label} hook condition was not met: ${verification.reason ?? 'condition not met'}`,
      error,
    };
  }
  // Non-conforming output (did not match the {ok,reason} schema): surface a
  // distinct, non-blocking diagnostic (the reference's hook_non_blocking_error
  // "model response does not conform to expected schema") instead of silently
  // treating free-form prose as a verdict. AMI keeps its SYSTEM:/raw-context
  // passthrough superset here — the output is still applied as context, never
  // as a block — so the run stays non-blocking exactly as the reference's
  // non_blocking_error outcome does.
  coreLog('hooks', `${kind} hook output did not match the {ok,reason} schema — treating as non-blocking raw output`);
  return { output: sanitizeHookOutput(result), error };
}

export async function runHttpHookForManager(
  host: HookManagerEngineHttpRunHost,
  config: HttpHookConfig, eventData: string, signal?: AbortSignal, outcome?: HookOutcome): Promise<string> {
  const http = require('http');
  const https = require('https');
  // Fail-closed: an HTTP hook that times out or errors DENIES when onFailure:block.
  // Any failure path (allowlist/SSRF block, non-2xx, transport error, timeout) is
  // NOT a successful run — a once hook stays registered to retry (the reference parity).
  const onFail = () => { if (outcome) outcome.success = false; return config.onFailure === 'block' ? 'DENY:HTTP hook failed (fail-closed)' : ''; };
  // Fail-closed WITH the underlying cause: a transport error / timeout surfaces
  // its specific detail in the DENY reason and the debug log (the reference's
  // execHttpHook `logForDebugging("HTTP hook error: <msg>")` + distinct errorMsg),
  // instead of a generic "failed" with no diagnosable cause.
  const onFailWith = (detail: string) => {
    coreLog('hooks', `HTTP hook error: ${detail}`);
    if (outcome) outcome.success = false;
    // Fail-OPEN transport error/timeout would otherwise return '' silently —
    // surface it visibly (the reference parity). The block path already DENYs.
    if (config.onFailure !== 'block') host.emitHookError(config, detail);
    return config.onFailure === 'block' ? `DENY:HTTP hook failed: ${detail}` : '';
  };

  // (1) URL allowlist gate (three-state) — enforced BEFORE any I/O.
  if (!isHttpHookUrlAllowed(config.url, host._httpHookPolicy.allowedHttpHookUrls)) {
    coreLog('hooks', `HTTP hook blocked: ${config.url} not in allowedHttpHookUrls`);
    return onFail();
  }

  // (2) Header env-var interpolation, gated by the hook's allowedEnvVars ∩ the
  // global httpHookAllowedEnvVars setting. Built BEFORE the transport split so the
  // direct AND the proxied paths share the exact same interpolated/sanitized set.
  const envAllow = new Set(
    (config.allowedEnvVars ?? []).filter(v => (host._httpHookPolicy.httpHookAllowedEnvVars ?? []).includes(v)),
  );
  const headers: Record<string, string> = { 'Content-Type': 'application/json' };
  for (const [k, v] of Object.entries(config.headers ?? {})) {
    // Surface the reference's explanatory warning (execHttpHook.ts:L89-108) when a
    // header references an env var that is NOT on the allowlist, so the user learns
    // WHY `$TOKEN` resolved to empty instead of being silently dropped.
    headers[k] = interpolateHookHeaderEnv(v, envAllow, process.env, (name: string) =>
      coreLog('hooks', `HTTP hook header env var $${name} not in allowedEnvVars, skipping interpolation`),
    );
  }

  // (3) Cancellation + hard timeout as ONE combined signal (the canonical
  // combineHookAbort): the request is torn down on parent/user cancel OR the
  // per-hook timeout, matching command/prompt/agent hooks.
  const timeoutMs = resolveHookTimeoutMs(config.timeout, DEFAULT_HTTP_HOOK_TIMEOUT_MS);
  const abort = combineHookAbort(signal, timeoutMs);

  // Everything between here and the request Promise can throw/reject BEFORE the
  // Promise's done() (which owns abort.cleanup()) is wired up: an unparseable
  // `config.url` makes validateUrlSafety (and the subsequent `new URL`) throw, and
  // a lazy proxy import can reject. Any such throw must still release the
  // combineHookAbort deadline timer — otherwise it is left armed (10-min default)
  // and pins the event loop until it fires (a resource leak surfaced by an
  // invalid-URL hook). Cleanup + rethrow keeps the caller-visible rejection intact.
  let resolvedIP: string;
  let url: URL;
  try {
    // (4) Env-var proxy routing (HTTP(S)_PROXY, honoring NO_PROXY) — the reference's
    // execHttpHook routes the POST through a configured proxy and, in that case,
    // SKIPS the local SSRF/pinned-DNS guard: the proxy performs DNS for the target
    // and enforces its own egress allowlist (applying the guard would instead
    // validate the proxy's own — possibly private, e.g. 10.0.0.1:3128 — address and
    // wrongly block a corporate proxy). The URL allowlist above still applies. The
    // proxy URL + dispatcher come from the canonical provider helpers (no second
    // proxy implementation), loaded lazily to avoid a static import of the AI-SDK
    // stack from this leaf hook module. The cheap env-presence gate (the SAME gate
    // the canonical withProxyDispatcher uses) short-circuits the common no-proxy
    // case so an unproxied http hook never pays the provider-import cost.
    const anyProxyEnv = !!(
      process.env.https_proxy ?? process.env.HTTPS_PROXY ??
      process.env.http_proxy ?? process.env.HTTP_PROXY
    );
    if (anyProxyEnv) {
      const { resolveProxyForUrl } = await import('./provider');
      if (resolveProxyForUrl(process.env, config.url)) {
        coreLog('hooks', `HTTP hook POST to ${config.url} (via env-var proxy)`);
        return runHttpHookViaProxyForManager(host, config, eventData, headers, abort, timeoutMs, onFail, onFailWith);
      }
    }

    // (5) SSRF guard (direct connections only) — resolve + validate the hostname,
    // reusing the shared web-utils validator (blocks private/link-local/metadata
    // IPs) and pin the resolved IP to stop DNS-rebinding (TOCTOU). Loopback is
    // allowed (local dev webhook servers), matching the reference's ssrfGuardedLookup.
    const safety = await host._validateUrlSafety(config.url, undefined, { allowLoopback: true });
    if ('error' in safety) {
      // User-facing, code-tagged block message (the reference's ssrfError): always
      // inform why the hook was refused — fail-closed DENY when onFailure:block,
      // otherwise a non-blocking SYSTEM notice so the target is never silently
      // dropped (the affordance the reference surfaces to the user).
      const msg = formatHttpHookBlockedMessage(config.url, safety.error);
      coreLog('hooks', msg);
      if (outcome) outcome.success = false;
      abort.cleanup();
      return config.onFailure === 'block' ? `DENY:${msg}` : `SYSTEM:${msg}`;
    }
    resolvedIP = safety.resolvedIP;

    url = new URL(config.url);
  } catch (err) {
    // Release the still-armed deadline timer before the rejection propagates so a
    // failed-URL / failed-proxy-import hook cannot leave the event loop pinned.
    abort.cleanup();
    throw err;
  }
  const client = url.protocol === 'https:' ? https : http;
  // Introspection: log the outbound request target before any I/O (the reference's
  // execHttpHook `logForDebugging("Hooks: HTTP hook POST to <url>")`).
  coreLog('hooks', `HTTP hook POST to ${config.url}`);
  // Classify a transport failure: a combined-signal abort is a timeout/cancel
  // (name it so), anything else carries the Node error message.
  const failDetail = (err?: Error): string =>
    abort.timedOut() ? `timed out after ${timeoutMs}ms`
      : abort.aborted() ? 'request cancelled'
        : (err?.message || 'transport error');
  return new Promise((resolve) => {
    let settled = false;
    const done = (val: string) => { if (!settled) { settled = true; abort.cleanup(); resolve(val); } };
    const req = client.request(url, {
      method: 'POST',
      headers,
      signal: abort.signal,
      maxRedirects: 0,                       // stop redirect-based SSRF bypass
      lookup: pinnedDnsLookup(resolvedIP),
    }, (res: any) => {
      let body = '';
      res.on('data', (d: Buffer) => body += d);
      res.on('end', () => {
        // (4) Non-2xx is a failure — do NOT parse an error body as a decision.
        const status = res.statusCode as number; // always set on a client response
        // Introspection: response status + body length (the reference's
        // execHttpHook `logForDebugging("… response status <code>, body length <n>")`).
        coreLog('hooks', `HTTP hook response status ${status}, body length ${body.length}`);
        if (status < 200 || status >= 300) {
          // Non-2xx is "not ok" but not a transport error — keep the generic
          // fail-closed DENY (the specific status is already in the debug log).
          coreLog('hooks', `HTTP hook non-2xx (${status})`);
          done(onFail());
          return;
        }
        done(sanitizeHookOutput(body));
      });
      res.on('error', (err: Error) => done(onFailWith(failDetail(err))));
    });
    req.on('error', (err: Error) => done(onFailWith(failDetail(err))));
    req.write(eventData);
    req.end();
  });
}

/**
 * POST an HTTP hook through a configured env-var proxy (the reference's
 * execHttpHook proxy branch). The request is routed through the canonical
 * provider proxy/mTLS dispatcher wrapper ({@link withProxyDispatcher}) rather
 * than the raw http/https client — so there is ONE proxy implementation shared
 * with the model transport, not a second one here. The SSRF/pinned-DNS guard is
 * deliberately NOT applied: the proxy performs DNS for the target and enforces
 * its own egress allowlist (see the reordered gate in {@link runHttpHook}).
 * `redirect:'manual'` is the fetch equivalent of the direct path's
 * `maxRedirects:0`, keeping the redirect-based-SSRF-bypass protection.
 */
