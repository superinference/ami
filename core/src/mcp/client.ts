import { spawn, ChildProcess } from 'child_process';
import { extractCreatedTask, followMcpTask } from './client-task-follow';
import { EventEmitter } from 'events';
import { AMI_CLIENT_INFO } from '../version';
import type { McpOAuthProvider } from './oauth';
import { recursivelySanitizeUnicode } from '../tools/input-sanitizer';
import { sanitizeEnvForSubprocess } from '../tools/bash';
import { findExecutable } from '../utils/which';
import { boundedCall } from '../utils/bounded-call';
import '../utils/mtls';
import type { InProcessTransport } from './in-process-transport';
import { MCP_CHANNEL_CAPABILITY, MCP_CHANNEL_PERMISSION_CAPABILITY, MCP_MAX_PAGES, MCP_PROTOCOL_VERSION, MCP_WS_OPEN, getMcpConnectTimeout, getMcpHttpKeepaliveIntervalMs, getMcpToolHeartbeatIntervalMs, getMcpUserAgent, getMcpWsKeepaliveIntervalMs, isMcpWsKeepaliveSuppressed, resolveMcpWebSocketTlsOptions } from './client-mcp-elicitation-request';
import type { McpCompletionRef, McpCompletionResult, McpElicitationRequest, McpElicitationResult, McpLogLevel, McpLogMessage, McpPrompt, McpResource, McpResourceTemplate, McpSamplingRequest, McpSamplingResult, McpToolSchema, McpTransport, McpWebSocketFactory, McpWebSocketLike } from './client-mcp-elicitation-request';
import { HTTP_STREAM_LIVENESS_TIMEOUT_MS, HTTP_STREAM_RECONNECT_GIVE_UP_MS, MAX_MCP_URL_ELICITATION_RETRIES, MCP_URL_ELICITATION_REQUIRED_CODE, McpAuthError, McpRpcError, McpSessionExpiredError, extractUrlElicitations, is403RevokedToken, isValidJsonRpcMessage } from './client-validate-mcp-notification-params';
import { isTransientConnectError } from './manager-mcp-policy-compile';
import { MCP_MAX_STDIO_BUFFER } from './client-bound-mcp-response';
import { McpHttpGetStream } from './mcp-client-http-get-stream';
import { connectMcpViaSse } from './mcp-client-connect-sse';
import { computeMcpReconnectDelayMs, McpReconnectBackoffSleep } from './mcp-client-reconnect-timing';
import {
  appendMcpStderrTailLines,
  buildMcpStreamHeaders,
  formatMcpRequestTimeoutMessage,
  postMcpHttpServerResponse,
} from './mcp-client-request-helpers';
import { classifyMcpTerminalError, formatMcpStdioExitMessage, gracefulShutdownStdioChild, isMcpConnectionClosedError, isMcpSessionExpiredBody, mcpTerminalErrorContext } from './client-mcp-terminal-error';
import { dispatchMcpServerNotification, type McpNotificationDispatchHost } from './client-mcp-dispatch-notification';
import type { JsonRpcNotification, JsonRpcRequest, JsonRpcResponse, McpClientState, McpPromptMessage, McpTerminalError, McpUrlElicitation } from './client-validate-mcp-notification-params';
export { DEFAULT_MAX_MCP_OUTPUT_TOKENS, DEFAULT_MCP_CONNECT_TIMEOUT_MS, DEFAULT_MCP_HTTP_KEEPALIVE_INTERVAL_MS, DEFAULT_MCP_TOOL_HEARTBEAT_INTERVAL_MS, DEFAULT_MCP_WS_KEEPALIVE_INTERVAL_MS, MCP_CHANNEL_CAPABILITY, MCP_CHANNEL_PERMISSION_CAPABILITY, MCP_CHARS_PER_TOKEN, MCP_ELICITATION_ACTIONS, MCP_ELICITATION_MODES, MCP_LOG_LEVELS, MCP_MAX_PAGES, MCP_PROTOCOL_VERSION, MCP_TRANSPORTS, MCP_WS_OPEN, getMaxMcpOutputChars, getMaxMcpOutputTokens, getMcpConnectTimeout, getMcpHttpKeepaliveIntervalMs, getMcpToolHeartbeatIntervalMs, getMcpUserAgent, getMcpWsKeepaliveIntervalMs, isMcpWsKeepaliveSuppressed, resolveMcpWebSocketTlsOptions } from './client-mcp-elicitation-request';
export type { McpCompletionRef, McpCompletionResult, McpElicitationAction, McpElicitationMode, McpElicitationRequest, McpElicitationResult, McpLogLevel, McpLogMessage, McpPrompt, McpResource, McpResourceTemplate, McpSamplingMessage, McpSamplingRequest, McpSamplingResult, McpToolAnnotations, McpToolSchema, McpTransport, McpWebSocketFactory, McpWebSocketLike, McpWebSocketTlsOptions } from './client-mcp-elicitation-request';
export { MAX_MCP_URL_ELICITATION_RETRIES, MCP_CLIENT_STATES, MCP_STDERR_TAIL_LINES, MCP_TERMINAL_ERROR_CODES, MCP_URL_ELICITATION_REQUIRED_CODE, McpAuthError, McpRpcError, McpSessionExpiredError, extractUrlElicitations, is403RevokedToken, isValidJsonRpcMessage, normalizeIdeAtMention, normalizeIdeSelection, validateMcpNotificationParams } from './client-validate-mcp-notification-params';
export type { McpClientState, McpIdeAtMention, McpIdeSelection, McpPromptMessage, McpSelectionChangedParams, McpSelectionPoint, McpTerminalError, McpTerminalErrorCode, McpUrlElicitation } from './client-validate-mcp-notification-params';
export { DEFAULT_MCP_MAX_RESPONSE_BYTES, MCP_MAX_STDIO_BUFFER, boundMcpResponse } from './client-bound-mcp-response';
export { classifyMcpTerminalError, formatMcpStdioExitMessage, gracefulShutdownStdioChild, isMcpConnectionClosedError, isMcpSessionExpiredBody } from './client-mcp-terminal-error';
export { dispatchMcpServerNotification } from './client-mcp-dispatch-notification';
export { handleMcpServerElicitation, handleMcpServerSampling } from './client-mcp-server-inbound-requests';
export type { McpInboundRequestHost } from './client-mcp-server-inbound-requests';
export type { McpNotificationDispatchHost } from './client-mcp-dispatch-notification';

export class McpClient extends EventEmitter {
  private process: ChildProcess | null = null;
  private processPid: number | null = null;
  private requestId = 0;
  private pendingRequests = new Map<number, {
    resolve: (value: unknown) => void;
    reject: (error: Error) => void;
    /** Undefined when the request is deliberately unbounded (handshake — bounded by the outer connect guard instead). */
    timer: ReturnType<typeof setTimeout> | undefined;
    abortHandler?: () => void;
  }>();
  private buffer = '';
  private _state: McpClientState = 'disconnected';
  private _serverInfo: { name: string; version: string } | null = null;
  private _instructions: string | null = null;
  /** In-flight server→client requests (by their id) that a 'notifications/cancelled' can abort. */
  private _inboundAborts = new Map<number | string, AbortController>();
  private _serverCapabilities: Record<string, unknown> = {};
  private _protocolVersion: string | null = null;
  private _tools: McpToolSchema[] = [];
  private _resources: McpResource[] = [];
  private _prompts: McpPrompt[] = [];
  private transport: McpTransport = 'stdio';
  private sseUrl: string | null = null;
  /** The live WebSocket for a `ws`/`wss` transport (null on other transports). */
  private ws: McpWebSocketLike | null = null;
  /** The linked client-side transport for an `inprocess` transport (null otherwise). */
  private inProcessTransport: InProcessTransport | null = null;
  /** Factory for the WebSocket, injectable for tests; defaults to the runtime global. */
  private readonly webSocketFactory?: McpWebSocketFactory;
  private readonly command: string;
  private readonly args: string[];
  private readonly env: Record<string, string>;
  private readonly requestTimeout: number;
  private readonly connectTimeout: number;
  private rootPaths: string[];
  /** Static + dynamically-resolved request headers, refreshable via {@link setHeaders}. */
  private headers: Record<string, string>;
  /** Optional OAuth 2.1 layer for the HTTP transport (bearer token + 401 re-auth). */
  private readonly oauth?: McpOAuthProvider;

  private reconnectAttempts = 0;
  private maxReconnectAttempts = 5;
  /**
   * When false, {@link reconnect} does NOT run its automatic retry loop — it tears
   * the connection down and throws at once so a caller that owns its own recovery
   * (e.g. an external supervisor/poll loop) is not fighting a second reconnect
   * driver. Defaults to true. Parity with the reference's
   * `WebSocketTransportOptions.autoReconnect`.
   */
  private readonly autoReconnectEnabled: boolean;
  /** Keep-alive ping timer for a live `ws`/`wss` transport (null otherwise). */
  private wsKeepaliveTimer: ReturnType<typeof setInterval> | null = null;
  /** Wall-clock give-up budget (ms) for the client-level {@link reconnect} loop. */
  private readonly reconnectGiveUpMs: number;
  /**
   * Set true by {@link disconnect} so an in-flight {@link reconnect} loop can be
   * cancelled mid-retry (e.g. the server was stopped/disabled while a prior
   * attempt was sleeping) instead of burning the whole attempt budget. Reset at
   * the start of each reconnect run (after its own initial teardown).
   */
  private reconnectAborted = false;
  /**
   * True only while {@link reconnect} is inside its OWN connect attempt. A failed
   * attempt calls {@link disconnect} to tear down the half-open connection; this
   * flag lets disconnect() tell that internal teardown apart from an EXTERNAL
   * disconnect/stopServer (which must abort the loop).
   */
  private reconnectConnecting = false;
  /**
   * The resolver + timer of the reconnect loop's in-flight backoff sleep, so an
   * EXTERNAL {@link disconnect}/stopServer landing mid-backoff can wake it
   * immediately ({@link wakeReconnectSleep}) instead of the loop burning the full
   * (up to {@link HTTP_STREAM_RECONNECT_MAX_MS}) delay before noticing the abort.
   * Parity with the reference's wakePollLoop cancelling an in-flight at-capacity
   * sleep so a queued fault/reconnect can proceed at once (bridge/bridgeDebug.ts).
   */
  private readonly reconnectSleep = new McpReconnectBackoffSleep();
  private readonly httpGetStream: McpHttpGetStream;
  private hasTriggeredClose = false;
  private connectionStartTime: number | null = null;
  /** Rolling tail of the last {@link MCP_STDERR_TAIL_LINES} stdio-server stderr lines. */
  private _stderrTail: string[] = [];

  private progressCallbacks = new Map<string, (progress: { percent?: number; message?: string }) => void>();
  /** Monotonic source for a per-tool-call `_meta.progressToken` (see {@link callTool}). */
  private progressTokenSeq = 0;
  /** URIs this client has an active resources/subscribe for. */
  private subscribedResources = new Set<string>();

  // --- Streamable-HTTP server→client GET SSE stream state -------------------
  /** Session id returned by the server (Mcp-Session-Id), echoed on later calls. */
  private httpSessionId: string | null = null;
  /** Idle budget (ms) for the GET stream before it is treated as half-open and reconnected. */
  private readonly httpStreamLivenessTimeout: number;
  /**
   * Wall-clock (ms) of the last DATA frame on the Streamable-HTTP transport — an
   * inbound SSE chunk OR an outbound POST ({@link sendHttpRequest}). Drives the
   * activity-gated keepalive: a frame within the interval makes the next keepalive
   * tick a no-op. Excludes control bookkeeping (it is set only by real data).
   */
  private httpStreamLastDataActivity = 0;
  /** Proactive keepalive timer: fires an MCP `ping` data frame when the HTTP transport has been idle a full interval, defeating proxy idle-timeout RSTs. */
  private httpKeepaliveTimer: ReturnType<typeof setInterval> | null = null;
  /** Keepalive interval (ms) for the Streamable-HTTP transport (see {@link getMcpHttpKeepaliveIntervalMs}). */
  private readonly httpKeepaliveInterval: number;

  /** Injected by the manager/engine: resolve a server elicitation request. */
  onElicitation?: (request: McpElicitationRequest) => Promise<McpElicitationResult>;
  /**
   * Injected by the manager/engine: run an LLM turn for a sampling request. The
   * optional `signal` is the per-request abort the client forwards — it fires
   * when the server sends `notifications/cancelled` for this request or the
   * connection drops, so an in-flight server-initiated model turn is cancellable
   * (parity with the reference threading the SDK's `extra.signal`).
   */
  onSampling?: (request: McpSamplingRequest, signal?: AbortSignal) => Promise<McpSamplingResult>;

  private readonly notificationHost: McpNotificationDispatchHost;

  constructor(options: {
    command: string;
    args?: string[];
    env?: Record<string, string>;
    headers?: Record<string, string>;
    requestTimeout?: number;
    connectTimeout?: number;
    rootPaths?: string[];
    oauth?: McpOAuthProvider;
    /** Override the GET-stream liveness/idle timeout (ms). Defaults to {@link HTTP_STREAM_LIVENESS_TIMEOUT_MS} (45s). */
    httpStreamLivenessTimeout?: number;
    /**
     * Override the Streamable-HTTP keep-alive interval (ms) — how often an idle
     * HTTP transport sends an application-level `ping` DATA frame to keep an
     * intermediary proxy's idle timer from RSTing the connection. Defaults to
     * {@link getMcpHttpKeepaliveIntervalMs} (`MCP_HTTP_KEEPALIVE_INTERVAL_MS` or 5min).
     * Set below the proxy's idle window. Suppressed entirely when the host runs its
     * own heartbeat (`AMI_REMOTE`, see {@link isMcpWsKeepaliveSuppressed}).
     */
    httpStreamKeepaliveInterval?: number;
    /**
     * Wall-clock budget (ms) for the client-level {@link reconnect} loop before it
     * gives up, measured from the first attempt. Applied ALONGSIDE the attempt cap
     * (whichever trips first ends the loop), so a flaky link keeps retrying for a
     * bounded real-time window instead of only a few seconds of fixed-count
     * backoff. Defaults to {@link HTTP_STREAM_RECONNECT_GIVE_UP_MS} (10 min),
     * matching the GET-stream give-up budget.
     */
    reconnectGiveUpMs?: number;
    /**
     * When false, disable the automatic {@link reconnect} retry loop (a caller with
     * its own recovery mechanism opts out). Defaults to true. Parity with the reference's
     * `WebSocketTransportOptions.autoReconnect`.
     */
    autoReconnect?: boolean;
    /**
     * Factory for the WebSocket used by the `ws`/`wss` transport. Defaults to the
     * runtime's global `WebSocket` (Node 20+/Bun/undici). Injectable so tests can
     * drive the transport without a real socket. Receives resolved
     * {@link McpWebSocketTlsOptions} for a `wss://` URL so a `ws`-package factory can
     * apply mTLS/custom-CA trust.
     */
    webSocketFactory?: McpWebSocketFactory;
  }) {
    super();
    this.command = options.command;
    this.args = options.args ?? [];
    this.env = options.env ?? {};
    this.headers = options.headers ?? {};
    this.requestTimeout = options.requestTimeout ?? 30000;
    this.connectTimeout = options.connectTimeout ?? getMcpConnectTimeout();
    this.rootPaths = options.rootPaths ?? [];
    this.oauth = options.oauth;
    this.httpStreamLivenessTimeout = options.httpStreamLivenessTimeout ?? HTTP_STREAM_LIVENESS_TIMEOUT_MS;
    this.httpKeepaliveInterval = options.httpStreamKeepaliveInterval ?? getMcpHttpKeepaliveIntervalMs();
    this.reconnectGiveUpMs = options.reconnectGiveUpMs ?? HTTP_STREAM_RECONNECT_GIVE_UP_MS;
    this.autoReconnectEnabled = options.autoReconnect ?? true;
    this.webSocketFactory = options.webSocketFactory;
    const self = this;
    this.notificationHost = {
      emit: (event, ...args) => self.emit(event, ...args),
      getRoots: () => self.getRoots(),
      respondToServerRequest: (id, payload) => self.respondToServerRequest(id, payload),
      registerInboundAbort: (id, controller) => { self._inboundAborts.set(id, controller); },
      deleteInboundAbort: (id) => { self._inboundAborts.delete(id); },
      abortInboundRequest: (id) => { self._inboundAborts.get(id)?.abort(); },
      invalidateToolsList: () => { self._tools = []; },
      invalidateResourcesList: () => { self._resources = []; },
      invalidatePromptsList: () => { self._prompts = []; },
      getProgressCallback: (token) => self.progressCallbacks.get(token),
      get onElicitation() { return self.onElicitation; },
      get onSampling() { return self.onSampling; },
    };
    this.httpGetStream = new McpHttpGetStream({
      getTransport: () => self.transport,
      getSseUrl: () => self.sseUrl,
      getClientState: () => self._state,
      getLivenessTimeoutMs: () => self.httpStreamLivenessTimeout,
      buildStreamHeaders: (accept) => self.buildStreamHeaders(accept),
      routeMessage: (msg) => self.routeMessage(msg),
      emit: (event, ...args) => self.emit(event, ...args),
      onInboundDataActivity: () => { self.httpStreamLastDataActivity = Date.now(); },
    });
  }

  /**
   * Replace the client's request headers (static + dynamically-resolved). The
   * manager calls this at connect time for servers with a `headersHelper` so
   * rotating/short-lived auth headers are refreshed before the HTTP/SSE handshake.
   */
  setHeaders(headers: Record<string, string>): void {
    this.headers = { ...headers };
  }

  get state(): McpClientState { return this._state; }
  get serverInfo() { return this._serverInfo; }
  /** Server-authored usage instructions from InitializeResult (raw, untrimmed), or null. */
  get instructions(): string | null { return this._instructions; }
  get serverCapabilities(): Record<string, unknown> { return { ...this._serverCapabilities }; }
  /** The protocol version negotiated with the server (null until connected). */
  get protocolVersion(): string | null { return this._protocolVersion; }
  get tools(): McpToolSchema[] { return [...this._tools]; }
  get resources(): McpResource[] { return [...this._resources]; }
  get prompts(): McpPrompt[] { return [...this._prompts]; }
  get uptime(): number | null {
    return this.connectionStartTime ? Date.now() - this.connectionStartTime : null;
  }
  /** The retained tail of the stdio server's stderr (most recent lines last). */
  get stderrTail(): string[] { return [...this._stderrTail]; }
  /** False when the automatic {@link reconnect} retry loop is disabled (caller-owned recovery). */
  get autoReconnect(): boolean { return this.autoReconnectEnabled; }

  /**
   * Resolve how the stdio server process is launched. When
   * SUPERINFERENCE_MCP_SHELL_PREFIX is set (non-empty), the server is run THROUGH
   * that wrapper command instead of spawned directly: the prefix becomes the
   * executable and the whole `command arg1 arg2 …` line is handed to it as a
   * single argument, so a sandbox/shim (firejail, a seccomp wrapper, a login
   * shell) can mediate every stdio MCP server without editing each server config.
   * Absent the env var the configured command + args are spawned verbatim.
   */
  private resolveStdioLaunch(): { command: string; args: string[] } {
    const prefix = process.env.SUPERINFERENCE_MCP_SHELL_PREFIX?.trim();
    if (prefix) {
      return { command: prefix, args: [[this.command, ...this.args].join(' ')] };
    }
    // Resolve the executable name to its full PATH path up front so the launch is
    // deterministic across platforms (Windows PATHEXT especially); falls back to
    // the original name — spawn then applies its own PATH lookup — when unresolved.
    const { cmd, args } = findExecutable(this.command, this.args);
    return { command: cmd, args };
  }

  async connect(): Promise<void> {
    if (this._state === 'ready') return;
    this._state = 'connecting';
    this.hasTriggeredClose = false;

    // Scrub secrets (API keys, tokens, …) from the INHERITED environment before
    // handing it to an untrusted MCP server process; the server's own explicitly
    // configured env is intentional and layered on top (H31).
    const { command, args } = this.resolveStdioLaunch();
    this.process = spawn(command, args, {
      stdio: ['pipe', 'pipe', 'pipe'],
      env: { ...sanitizeEnvForSubprocess(process.env), ...this.env },
    });
    this.processPid = this.process.pid ?? null;

    this.process.stdin?.on('error', (err: NodeJS.ErrnoException) => {
      if (err.code !== 'EPIPE') {
        this.emit('stderr', `MCP stdin error: ${err.message}`);
      }
    });

    this.process.stdout!.on('data', (chunk: Buffer) => {
      const s = chunk.toString();
      this.buffer += s;
      // Only re-split the accumulated buffer when this chunk actually introduces a
      // newline: the post-processBuffer remainder never contains one (lines.pop()),
      // so a newline-free chunk can add no complete line. This avoids the O(n²)
      // full-buffer split when a single large message arrives across many chunks.
      // The overflow cap still runs unconditionally so an endless newline-free
      // stream is still bounded.
      if (s.includes('\n')) this.processBuffer();
      else this.enforceStdioBufferCap();
    });

    this.process.stderr!.on('data', (chunk: Buffer) => {
      const text = chunk.toString();
      this.appendStderrTail(text);
      this.emit('stderr', text);
    });

    this.process.on('error', (err) => {
      const classified = this.classifyError(err);
      this._state = 'error';
      this.rejectAllPending(err);
      this.emit('error', err);
      this.emit('terminal-error', classified);
    });

    this.process.on('close', (code, signal) => {
      if (this.hasTriggeredClose) return;
      this.hasTriggeredClose = true;
      const uptimeMs = this.uptime;
      this._state = 'disconnected';
      this.rejectAllPending(new Error(formatMcpStdioExitMessage(code, signal, this._stderrTail)));
      this.emit('close', code, uptimeMs);
    });

    // Bound the initialize handshake with the shared canonical `boundedCall` guard
    // (clears + unrefs the timer, swallows a post-deadline orphan rejection, rejects
    // with a descriptive message) instead of an inline Promise.race copy.
    try {
      await boundedCall(() => this.performInitialize(), {
        timeoutMs: this.connectTimeout,
        message: `MCP connection timed out after ${this.connectTimeout}ms`,
      });
    } catch (err) {
      this._state = 'error';
      this.disconnect();
      throw err;
    }
  }

  /**
   * WebSocket transport (`ws://` / `wss://`) — parity with the reference's
   * `WebSocketTransport` (`utils/mcpWebSocketTransport.ts`). Opens a WebSocket via
   * the injectable factory (defaulting to the runtime global, which exists on
   * Node 20+/Bun/undici), then runs the standard initialize handshake over it.
   * Inbound frames (each a complete JSON-RPC message) route through the SAME
   * dispatcher the stdio/http transports use, so server→client requests and
   * notifications are handled identically. The `wss://` scheme is driven by the
   * same code path (TLS is handled by the socket), satisfying dual ws/wss support.
   */
  async connectWebSocket(url: string): Promise<void> {
    if (this._state === 'ready') return;
    this._state = 'connecting';
    this.transport = url.startsWith('wss') ? 'wss' : 'ws';
    this.sseUrl = url;
    this.hasTriggeredClose = false;

    const factory = this.webSocketFactory
      ?? (globalThis as { WebSocket?: new (u: string) => McpWebSocketLike }).WebSocket;
    if (!factory) {
      this._state = 'error';
      throw new Error('MCP WebSocket transport unavailable: no global WebSocket in this runtime');
    }
    // Resolve TLS connect options (client cert/CA + secure floor) for a wss:// URL
    // so a ws-package-backed factory applies mTLS exactly like the HTTP transports;
    // the runtime global WebSocket ignores the extra argument.
    const tlsOptions = resolveMcpWebSocketTlsOptions(url);
    const ws = this.webSocketFactory ? this.webSocketFactory(url, tlsOptions) : new (factory as new (u: string) => McpWebSocketLike)(url);
    this.ws = ws;

    // Phase 1 — wait for the socket to open (bounded by the connect timeout).
    await new Promise<void>((resolve, reject) => {
      const timer = setTimeout(() => {
        cleanup();
        reject(new Error(`MCP WebSocket connection timed out after ${this.connectTimeout}ms`));
      }, this.connectTimeout);
      timer.unref?.();
      const onOpen = () => { clearTimeout(timer); cleanup(); resolve(); };
      const onError = () => { clearTimeout(timer); cleanup(); reject(new Error('MCP WebSocket connection error')); };
      const cleanup = () => { ws.removeEventListener('open', onOpen); ws.removeEventListener('error', onError); };
      if (ws.readyState === MCP_WS_OPEN) { clearTimeout(timer); resolve(); return; }
      ws.addEventListener('open', onOpen);
      ws.addEventListener('error', onError);
    }).catch((err) => {
      this._state = 'error';
      this.disconnect();
      throw err;
    });

    // Attach the persistent message/close handlers before the handshake so the
    // initialize RESPONSE (which arrives as a ws frame) is routed to the pending
    // request. A frame-level error is surfaced as a redacted diagnostic that NEVER
    // echoes the untrusted payload (parity with the reference's logForDiagnosticsNoPII).
    ws.addEventListener('message', (ev) => this.handleWsMessage((ev as { data?: unknown })?.data));
    ws.addEventListener('close', () => this.handleWsClose());

    // Phase 2 — run the initialize handshake over the socket, bounded by the same
    // timeout via the shared `boundedCall` guard (orphan-rejection-safe). The
    // handshake sends/receives through writeMessage/routeMessage.
    try {
      await boundedCall(() => this.performInitialize(), {
        timeoutMs: this.connectTimeout,
        message: `MCP WebSocket connection timed out after ${this.connectTimeout}ms`,
      });
    } catch (err) {
      this._state = 'error';
      this.disconnect();
      throw err;
    }
    // The socket is live + handshaked: start the keep-alive ping so an idle-timeout
    // proxy/LB does not silently drop it (and a failed ping forces a reconnect).
    this.startWsKeepalive();
  }

  /**
   * In-process transport (`inprocess`) — parity with the reference's
   * InProcessTransport / SdkControlTransport pair. Drives the standard initialize
   * handshake over a caller-provided {@link InProcessTransport} (typically the
   * client end of a {@link createLinkedTransportPair} whose server end is wired to
   * an in-process MCP server object), so a host embedding AMI can register a tool
   * server that runs in the SAME process — no subprocess, no socket. Inbound
   * messages route through the SAME dispatcher the stdio/http/ws transports use, so
   * server→client requests and notifications are handled identically.
   */
  async connectInProcess(transport: InProcessTransport): Promise<void> {
    if (this._state === 'ready') return;
    this._state = 'connecting';
    this.transport = 'inprocess';
    this.hasTriggeredClose = false;
    this.inProcessTransport = transport;

    // Route inbound frames (each already a parsed JSON-RPC message object) through
    // the shared dispatcher; a peer close tears this client down like any transport.
    transport.onmessage = (msg) => this.routeMessage(msg as JsonRpcResponse | JsonRpcNotification);
    transport.onclose = () => this.handleInProcessClose();
    transport.onerror = (err) => this.emit('stderr', `MCP in-process transport error: ${err.message}`);
    await transport.start();

    // Bound the handshake via the shared `boundedCall` guard (orphan-rejection-safe).
    try {
      await boundedCall(() => this.performInitialize(), {
        timeoutMs: this.connectTimeout,
        message: `MCP connection timed out after ${this.connectTimeout}ms`,
      });
    } catch (err) {
      this._state = 'error';
      this.disconnect();
      throw err;
    }
  }

  /** Handle a peer close of the in-process transport: reject pending work, emit `close`. */
  private handleInProcessClose(): void {
    if (this.hasTriggeredClose) return;
    this.hasTriggeredClose = true;
    const uptimeMs = this.uptime;
    this._state = 'disconnected';
    this.inProcessTransport = null;
    this.connectionStartTime = null;
    this.rejectAllPending(new Error('MCP in-process transport closed'));
    this.emit('close', null, uptimeMs);
  }

  /**
   * Start a periodic keep-alive ping on the live WebSocket transport. Each tick
   * sends an MCP `ping` request (bounded by the request timeout) and on failure
   * tears the socket down so the normal close→reconnect path runs. Suppressed when
   * {@link isMcpWsKeepaliveSuppressed} (an outer heartbeat already covers idle
   * timeout). The interval is unref'd so it never keeps the event loop alive.
   */
  private startWsKeepalive(): void {
    this.stopWsKeepalive();
    if (isMcpWsKeepaliveSuppressed()) return;
    const timer = setInterval(() => {
      if (this._state !== 'ready' || this.ws?.readyState !== MCP_WS_OPEN) return;
      this.ping().catch(() => {
        // A failed keep-alive ping means the socket is dead; close it so the
        // close handler's reconnect path runs instead of pinging into the void.
        const sock = this.ws;
        this.ws = null;
        if (sock) { try { sock.close(); } catch { /* already gone */ } }
      });
    }, getMcpWsKeepaliveIntervalMs());
    timer.unref?.();
    this.wsKeepaliveTimer = timer;
  }

  /** Stop the WebSocket keep-alive ping timer (idempotent). */
  private stopWsKeepalive(): void {
    if (this.wsKeepaliveTimer) {
      clearInterval(this.wsKeepaliveTimer);
      this.wsKeepaliveTimer = null;
    }
  }

  /**
   * Start the proactive Streamable-HTTP keep-alive. On each tick, if the transport
   * has been idle for a full {@link httpKeepaliveInterval} (no inbound SSE chunk and
   * no outbound POST in that window), send an MCP `ping` REQUEST — a real DATA frame
   * over the POST leg — to reset an intermediary proxy's idle timer (ping/pong and
   * SSE comment frames a proxy may ignore; a request body it cannot). This keeps a
   * long-idle connection warm PROACTIVELY instead of only recovering after the proxy
   * RSTs it ({@link scheduleHttpStreamReconnect}). Activity-gated so real traffic
   * makes a tick a no-op. Suppressed when an outer host heartbeat already covers
   * idle-timeout ({@link isMcpWsKeepaliveSuppressed} / `AMI_REMOTE`). The interval is
   * unref'd so it never keeps the event loop alive. Parity with the reference's
   * WebSocketTransport startKeepaliveInterval() keep_alive data frame.
   */
  private startHttpKeepalive(): void {
    this.stopHttpKeepalive();
    if (isMcpWsKeepaliveSuppressed()) return;
    const interval = this.httpKeepaliveInterval;
    const timer = setInterval(() => {
      if (this._state !== 'ready' || this.transport !== 'http' || this.httpGetStream.isClosed) return;
      const idleMs = Date.now() - this.httpStreamLastDataActivity;
      // Real traffic within the interval already kept the path warm — skip.
      if (idleMs < interval) return;
      this.emit('http-stream-keepalive', idleMs);
      this.ping().catch(() => {
        // A failed keep-alive ping means the POST leg is down; the GET-stream
        // liveness watchdog + reconnect path recover it, so nothing to do here.
      });
    }, interval);
    timer.unref?.();
    this.httpKeepaliveTimer = timer;
  }

  /** Stop the Streamable-HTTP keep-alive timer (idempotent). */
  private stopHttpKeepalive(): void {
    if (this.httpKeepaliveTimer) {
      clearInterval(this.httpKeepaliveTimer);
      this.httpKeepaliveTimer = null;
    }
  }

  /** Route one inbound WebSocket frame (a complete JSON-RPC message or batch). */
  private handleWsMessage(data: unknown): void {
    const text = typeof data === 'string' ? data : String(data);
    try {
      const parsed = JSON.parse(text);
      if (Array.isArray(parsed)) {
        for (const m of parsed) this.routeMessage(m as JsonRpcResponse | JsonRpcNotification);
      } else {
        this.routeMessage(parsed as JsonRpcResponse | JsonRpcNotification);
      }
    } catch {
      // No-PII diagnostic: a malformed frame from an untrusted server is surfaced
      // as a stable marker WITHOUT echoing the raw payload (parity with the reference's
      // mcpWebSocketTransport logForDiagnosticsNoPII).
      this.emit('parse-error', '[mcp websocket frame parse error]');
    }
  }

  /** Handle an unexpected WebSocket close: reject pending work and emit `close`. */
  private handleWsClose(): void {
    if (this.hasTriggeredClose) return;
    this.hasTriggeredClose = true;
    this.stopWsKeepalive();
    const uptimeMs = this.uptime;
    this._state = 'disconnected';
    this.ws = null;
    this.connectionStartTime = null;
    this.rejectAllPending(new Error('MCP WebSocket closed'));
    this.emit('close', null, uptimeMs);
  }

  /**
   * The client capabilities AMI advertises at `initialize`. Single source of
   * truth for all three transports so a server sees identical support
   * regardless of how it was launched: elicitation + sampling always (AMI can
   * fulfill both, gracefully declining/erroring when no handler is wired), and
   * roots (with listChanged) only when root paths were configured.
   */
  private buildClientCapabilities(): Record<string, unknown> {
    const caps: Record<string, unknown> = { elicitation: {}, sampling: {} };
    if (this.rootPaths.length > 0) {
      caps.roots = { listChanged: true };
    }
    return caps;
  }

  private async performInitialize(): Promise<void> {
    // The initialize handshake is bounded SOLELY by the outer `boundedCall(connectTimeout)`
    // guard at every connect call site. Pass a non-finite inner timeout so `sendRequest`
    // does not arm its own (`requestTimeout`-based) deadline — a short `requestTimeout`
    // must never abort the handshake before the connect budget, which otherwise raced the
    // wall clock under load. `connectTimeout` stays the single authority here.
    const initResult = await this.sendRequest('initialize', {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: this.buildClientCapabilities(),
      clientInfo: AMI_CLIENT_INFO,
    }, undefined, Number.POSITIVE_INFINITY) as { serverInfo?: { name: string; version: string }; capabilities?: Record<string, unknown>; protocolVersion?: string; instructions?: string };

    this._serverInfo = initResult.serverInfo ?? { name: 'unknown', version: '0.0.0' };
    this._serverCapabilities = initResult.capabilities ?? {};
    this._protocolVersion = initResult.protocolVersion ?? MCP_PROTOCOL_VERSION;
    this._instructions = typeof initResult.instructions === 'string' ? initResult.instructions : null;

    await this.sendNotification('notifications/initialized', {});

    this.connectionStartTime = Date.now();
    this._state = 'ready';
    this.emit('ready');
  }

  async connectSSE(url: string): Promise<void> {
    if (this._state === 'ready') return;
    this.transport = 'sse';
    this.sseUrl = url;
    this.hasTriggeredClose = false;
    return connectMcpViaSse(url, {
      getState: () => this._state,
      setState: (s) => { this._state = s; },
      getConnectTimeout: () => this.connectTimeout,
      getRequestTimeout: () => this.requestTimeout,
      getHeaders: () => this.headers,
      buildClientCapabilities: () => this.buildClientCapabilities(),
      classifyError: (err) => this.classifyError(err),
      emit: (event, ...args) => this.emit(event, ...args),
      onInitializeSuccess: (result) => {
        this._serverInfo = result.serverInfo ?? { name: 'unknown', version: '0.0.0' };
        this._serverCapabilities = result.capabilities ?? {};
        this._protocolVersion = result.protocolVersion ?? MCP_PROTOCOL_VERSION;
        this._instructions = typeof result.instructions === 'string' ? result.instructions : null;
        this.connectionStartTime = Date.now();
      },
    });
  }

  async connectHTTP(url: string): Promise<void> {
    if (this._state === 'ready') return;
    this._state = 'connecting';
    this.transport = 'http';
    this.sseUrl = url;
    this.hasTriggeredClose = false;

    const initResult = await this.sendHttpRequest('initialize', {
      protocolVersion: MCP_PROTOCOL_VERSION,
      capabilities: this.buildClientCapabilities(),
      clientInfo: AMI_CLIENT_INFO,
    }) as { serverInfo?: { name: string; version: string }; capabilities?: Record<string, unknown>; protocolVersion?: string; instructions?: string };

    this._serverInfo = initResult?.serverInfo ?? { name: 'unknown', version: '0.0.0' };
    this._serverCapabilities = initResult?.capabilities ?? {};
    this._protocolVersion = initResult?.protocolVersion ?? MCP_PROTOCOL_VERSION;
    this._instructions = typeof initResult?.instructions === 'string' ? initResult.instructions : null;

    await this.sendHttpRequest('notifications/initialized', {});

    this.connectionStartTime = Date.now();
    this._state = 'ready';
    this.emit('ready');

    // Streamable-HTTP: open the server→client GET SSE stream so the server can
    // push notifications and requests (sampling, elicitation, progress, roots).
    // Best-effort — a server that declines (405) leaves us on the POST-only path.
    this.httpGetStream.prepareForNewSession();
    this.openHttpStream().catch(() => { /* POST path remains fully usable */ });

    // Proactively keep the (possibly proxied) connection warm: an application-level
    // `ping` data frame on a sub-idle-timeout interval defeats idle-timeout RSTs
    // the GET-stream liveness watchdog would otherwise only recover from reactively.
    this.httpStreamLastDataActivity = Date.now();
    this.startHttpKeepalive();
  }

  private async sendWithRetry<T>(method: string, params: Record<string, unknown>, maxAttempts: number = 3): Promise<T> {
    let lastErr: unknown;
    for (let attempt = 0; attempt < maxAttempts; attempt++) {
      try {
        return await this.sendRequestAuto(method, params) as T;
      } catch (err) {
        lastErr = err;
        if (err instanceof McpSessionExpiredError || !isTransientConnectError(err)) throw err;
        if (attempt < maxAttempts - 1) {
          await new Promise(r => setTimeout(r, 1000 * (attempt + 1)));
        }
      }
    }
    throw lastErr;
  }

  /**
   * Drive a cursor-paginated list method to completion (2025-06-18). Follows
   * `nextCursor` until the server stops returning one, concatenating the array
   * under `key`. Bounded by MCP_MAX_PAGES so a server that never drops the
   * cursor cannot loop forever (it logs and stops rather than hanging).
   */
  private async collectPaginated<T>(method: string, key: string): Promise<T[]> {
    const items: T[] = [];
    let cursor: string | undefined;
    for (let page = 0; page < MCP_MAX_PAGES; page++) {
      const params: Record<string, unknown> = cursor !== undefined ? { cursor } : {};
      const result = await this.sendWithRetry<Record<string, unknown>>(method, params);
      const batch = (result?.[key] as T[] | undefined) ?? [];
      items.push(...batch);
      const next = result?.nextCursor;
      if (typeof next !== 'string' || next.length === 0) return items;
      cursor = next;
    }
    this.emit('pagination-capped', method, items.length);
    return items;
  }

  async listTools(): Promise<McpToolSchema[]> {
    this.assertReady();
    // Sanitize untrusted server-supplied tool metadata (H26).
    this._tools = recursivelySanitizeUnicode(await this.collectPaginated<McpToolSchema>('tools/list', 'tools'));
    return this._tools;
  }

  async callTool(name: string, args: Record<string, unknown> = {}, options?: { signal?: AbortSignal; timeoutMs?: number }): Promise<unknown> {
    this.assertReady();
    if (options?.signal?.aborted) {
      throw new Error('MCP tool call aborted');
    }
    // Tool calls use a separate (long) timeout so a slow tool is not killed by the
    // short connect/request timeout (H25/H30). A slow tool would otherwise go
    // silent for minutes; emit a periodic heartbeat so a frontend/log can show
    // "<tool> still running (Ns elapsed)" (parity with the reference).
    const startTime = Date.now();
    const heartbeat = setInterval(() => {
      const elapsedMs = Date.now() - startTime;
      this.emit('tool-heartbeat', {
        name,
        elapsedMs,
        elapsedSeconds: Math.floor(elapsedMs / 1000),
      });
    }, getMcpToolHeartbeatIntervalMs());
    // Never let the heartbeat timer keep the event loop alive on its own.
    heartbeat.unref?.();
    // Attach a unique `_meta.progressToken` to the call so the server can push
    // `notifications/progress` for THIS tool call; route those to a `tool-progress`
    // event carrying the determinate percent (when the server sends total) and any
    // message, so a frontend can render a live progress bar for the in-flight call
    // (parity with the reference's per-tool-call onProgress / progressToken). Cleared
    // the instant the call settles so the token map stays bounded.
    const progressToken = `mcp-${++this.progressTokenSeq}`;
    this.progressCallbacks.set(progressToken, (progress) => {
      this.emit('tool-progress', { name, percent: progress.percent, message: progress.message });
    });
    try {
      // URL-elicitation-required (-32042) retry loop: a server can refuse a tool
      // call until the user opens one or more URLs, returning the elicitations in
      // the error's `data`. Drive each elicitation (url mode) via the injected
      // handler, then re-run the call — bounded to MAX_MCP_URL_ELICITATION_RETRIES
      // so a server that keeps re-requesting cannot loop forever (parity with
      // the reference's callMCPToolWithUrlElicitationRetry).
      for (let attempt = 0; ; attempt++) {
        try {
          let result = await this.sendRequestAuto('tools/call', { name, arguments: args, _meta: { progressToken } }, options?.signal, options?.timeoutMs);
          // Task-augmented answer: follow the task to completion and return its result.
          const task = extractCreatedTask(result);
          if (task) {
            result = await followMcpTask(task, {
              request: (method, params, signal) => this.sendRequestAuto(method, params, signal, options?.timeoutMs),
              signal: options?.signal,
              onStatus: (t) => this.emit('tool-progress', { name, percent: undefined, message: t.statusMessage ?? `task ${t.status}` }),
            });
          }
          // Sanitize untrusted tool result content before it reaches the model (H26).
          return recursivelySanitizeUnicode(result);
        } catch (err) {
          if (!(err instanceof McpRpcError) || err.code !== MCP_URL_ELICITATION_REQUIRED_CODE) throw err;
          if (attempt >= MAX_MCP_URL_ELICITATION_RETRIES) throw err;
          const elicitations = extractUrlElicitations(err.data);
          // A -32042 with no well-formed url elicitations is unactionable — surface
          // the original error rather than silently retrying an identical call.
          if (elicitations.length === 0 || !this.onElicitation) throw err;
          const aborted = await this.resolveUrlElicitations(elicitations, options?.signal);
          // A declined/cancelled elicitation ends the call with an informative
          // (non-throwing) result — the user chose not to complete the step.
          if (aborted) return aborted;
          // All elicitations accepted — loop retries the tool call.
        }
      }
    } finally {
      clearInterval(heartbeat);
      this.progressCallbacks.delete(progressToken);
    }
  }

  /**
   * Present each URL elicitation from a `-32042` tool-call error to the user via
   * the injected {@link onElicitation} handler. Returns `undefined` when every
   * elicitation is accepted (caller retries the tool call), or a terminal MCP tool
   * result describing the decline/cancel otherwise (parity with the reference
   * returning an informative content block instead of throwing).
   */
  private async resolveUrlElicitations(
    elicitations: McpUrlElicitation[],
    signal?: AbortSignal,
  ): Promise<{ content: Array<{ type: 'text'; text: string }>; isError: true } | undefined> {
    for (const e of elicitations) {
      if (signal?.aborted) throw new Error('MCP tool call aborted');
      const result = await this.onElicitation!({
        message: e.message,
        requestedSchema: {},
        mode: 'url',
        url: e.url,
        elicitationId: e.elicitationId,
        signal,
      });
      if (result.action !== 'accept') {
        const verb = result.action === 'decline' ? 'declined' : 'cancelled';
        return {
          content: [{
            type: 'text',
            text: `URL elicitation was ${verb}. The tool could not complete because it requires opening ${e.url}.`,
          }],
          isError: true,
        };
      }
    }
    return undefined;
  }

  async listResources(): Promise<McpResource[]> {
    this.assertReady();
    // Serve the warm cache when populated — it is invalidated on
    // notifications/resources/list_changed and on disconnect, so a cache hit here
    // means the server's resource list has not changed since the last fetch
    // (parity with the reference's LRU-cached fetchResourcesForClient). A server
    // with zero resources leaves the cache empty and simply re-queries.
    if (this._resources.length > 0) return [...this._resources];
    this._resources = recursivelySanitizeUnicode(await this.collectPaginated<McpResource>('resources/list', 'resources'));
    return this._resources;
  }

  /** resources/templates/list — parameterized resource URIs (2025-06-18). */
  async listResourceTemplates(): Promise<McpResourceTemplate[]> {
    this.assertReady();
    return recursivelySanitizeUnicode(await this.collectPaginated<McpResourceTemplate>('resources/templates/list', 'resourceTemplates'));
  }

  async readResource(uri: string, signal?: AbortSignal): Promise<unknown> {
    this.assertReady();
    if (signal?.aborted) {
      throw new Error('MCP request aborted');
    }
    return recursivelySanitizeUnicode(await this.sendRequestAuto('resources/read', { uri }, signal));
  }

  /** resources/subscribe — ask the server to emit notifications/resources/updated for a URI. */
  async subscribeResource(uri: string): Promise<void> {
    this.assertReady();
    await this.sendRequestAuto('resources/subscribe', { uri });
    this.subscribedResources.add(uri);
  }

  async unsubscribeResource(uri: string): Promise<void> {
    this.assertReady();
    await this.sendRequestAuto('resources/unsubscribe', { uri });
    this.subscribedResources.delete(uri);
  }

  async listPrompts(): Promise<McpPrompt[]> {
    this.assertReady();
    this._prompts = recursivelySanitizeUnicode(await this.collectPaginated<McpPrompt>('prompts/list', 'prompts'));
    return this._prompts;
  }

  async getPrompt(name: string, args: Record<string, string> = {}): Promise<{ description?: string; messages: McpPromptMessage[] }> {
    this.assertReady();
    const result = await this.sendRequestAuto('prompts/get', { name, arguments: args }) as {
      description?: string;
      messages: McpPromptMessage[];
    };
    return recursivelySanitizeUnicode(result);
  }

  /** logging/setLevel — set the minimum severity the server should emit. */
  async setLogLevel(level: McpLogLevel): Promise<void> {
    this.assertReady();
    await this.sendRequestAuto('logging/setLevel', { level });
  }

  /** completion/complete — argument autocompletion for a prompt or resource template. */
  async complete(
    ref: McpCompletionRef,
    argument: { name: string; value: string },
    context?: { arguments?: Record<string, string> },
  ): Promise<McpCompletionResult> {
    this.assertReady();
    const params: Record<string, unknown> = { ref, argument };
    if (context) params.context = context;
    const result = await this.sendRequestAuto('completion/complete', params) as { completion?: McpCompletionResult };
    return result?.completion ?? { values: [] };
  }

  async ping(): Promise<void> {
    this.assertReady();
    await this.sendRequestAuto('ping', {});
  }

  async reconnect(): Promise<void> {
    this.disconnect();
    // autoReconnect disabled: the caller owns recovery, so do not run the retry
    // loop — fail fast after the teardown above (parity with the reference going
    // straight to 'closed' when WebSocketTransportOptions.autoReconnect is false).
    if (!this.autoReconnectEnabled) {
      throw new Error('MCP automatic reconnection is disabled (autoReconnect=false)');
    }
    // Our own teardown above flips the abort flag; clear it so THIS run can retry.
    this.reconnectAborted = false;
    const startTime = Date.now();
    while (this.reconnectAttempts < this.maxReconnectAttempts) {
      await this.reconnectSleep.sleep(computeMcpReconnectDelayMs(this.reconnectAttempts));
      // A disconnect()/stopServer landed while we were sleeping — abort gracefully
      // instead of continuing to retry a server the caller no longer wants.
      if (this.reconnectAborted) return;
      // Give up once the continuous outage exceeds the wall-clock budget, even if
      // attempts remain — a bounded real-time window rather than a fixed count.
      if (Date.now() - startTime >= this.reconnectGiveUpMs) {
        throw new Error(`MCP reconnection gave up after ${this.reconnectGiveUpMs}ms`);
      }
      this.reconnectConnecting = true;
      try {
        if ((this.transport === 'ws' || this.transport === 'wss') && this.sseUrl) {
          await this.connectWebSocket(this.sseUrl);
        } else if (this.transport === 'sse' && this.sseUrl) {
          await this.connectSSE(this.sseUrl);
        } else if (this.transport === 'http' && this.sseUrl) {
          // HTTP transport must re-establish over HTTP; falling through to
          // connect() would spawn an (empty) stdio command and never reconnect.
          await this.connectHTTP(this.sseUrl);
        } else {
          await this.connect();
        }
        this.reconnectAttempts = 0;
        return;
      } catch {
        this.reconnectAttempts++;
      } finally {
        this.reconnectConnecting = false;
      }
    }
    throw new Error(`MCP reconnection failed after ${this.maxReconnectAttempts} attempts`);
  }

  onToolProgress(callId: string, callback: (progress: { percent?: number; message?: string }) => void): void {
    this.progressCallbacks.set(callId, callback);
  }

  hasCapability(name: string): boolean {
    return name in this._serverCapabilities;
  }

  /**
   * Whether the connected server declared a given EXPERIMENTAL capability under
   * `capabilities.experimental` (MCP spec's extension namespace). Unlike
   * {@link hasCapability} (top-level standard capabilities), this inspects the
   * nested `experimental` object a server uses to opt into non-standard
   * extensions such as `claude/channel` (the reference-parity). Presence is keyed on a
   * declared value — a key mapped to `undefined` is treated as absent, mirroring
   * the reference's `experimental?.[name] !== undefined` check
   * (channelPermissions.ts:L191-192).
   */
  hasExperimentalCapability(name: string): boolean {
    const experimental = this._serverCapabilities.experimental;
    if (!experimental || typeof experimental !== 'object') return false;
    return (experimental as Record<string, unknown>)[name] !== undefined;
  }

  /**
   * Whether this server has OPTED IN to relaying permission prompts over a
   * message channel. Requires BOTH experimental capabilities to be declared —
   * {@link MCP_CHANNEL_CAPABILITY} AND {@link MCP_CHANNEL_PERMISSION_CAPABILITY}
   * — so a relay-only channel never becomes a permission surface by accident
   * (the reference-parity `filterPermissionRelayClients`, channelPermissions.ts:L177-194).
   * A server that declares neither, or only one, is NOT a permission-relay
   * surface. Surfaced via {@link McpServerStatus.channelPermissionRelay}.
   */
  supportsChannelPermissionRelay(): boolean {
    return (
      this.hasExperimentalCapability(MCP_CHANNEL_CAPABILITY) &&
      this.hasExperimentalCapability(MCP_CHANNEL_PERMISSION_CAPABILITY)
    );
  }

  getRoots(): Array<{ uri: string; name?: string }> {
    return this.rootPaths.map(p => ({
      uri: `file://${p}`,
      name: p.split('/').pop() || p,
    }));
  }

  /**
   * Update this client's workspace roots after connect and, when ready, push a
   * `notifications/roots/list_changed` so the server re-requests `roots/list`
   * (MCP spec: a client advertising `roots.listChanged` MUST notify on change).
   * Built on the public {@link notify} outbound API. A no-op (no notification) when
   * the roots are unchanged, so a redundant `setRoots` never spams the server.
   */
  async setRoots(paths: string[]): Promise<void> {
    const changed = paths.length !== this.rootPaths.length || paths.some((p, i) => p !== this.rootPaths[i]);
    this.rootPaths = [...paths];
    if (!changed || this._state !== 'ready') return;
    await this.notify('notifications/roots/list_changed');
  }

  /**
   * Revoke this server's OAuth tokens server-side (RFC 7009) and drop local
   * credential state — a user-initiated "sign out of this MCP server". Best-effort
   * and a no-op for a server without an OAuth provider. The manager calls this on
   * {@link McpManager.removeServer} (forget/reject), NOT on a transient stop, so a
   * temporarily-stopped server keeps its tokens.
   */
  async revokeAuth(): Promise<void> {
    await this.oauth?.revoke?.();
    // A forget is a FULL sign-out: beyond the server-side token revocation above,
    // drop ALL local auth state — the dynamically-registered client id/secret and
    // cached discovery, not just the tokens revoke() already cleared — so a later
    // re-add re-registers and re-discovers from scratch rather than reusing a stale
    // dynamic registration.
    await this.oauth?.invalidateCredentials?.('all');
  }

  disconnect(): void {
    // Cancel any in-flight reconnect loop — but NOT when this disconnect is the
    // loop's own teardown of a failed connect attempt (reconnectConnecting), which
    // must keep retrying. An external disconnect/stopServer while the loop is
    // sleeping aborts it. Invalidate the warm resource cache so a reconnected
    // client re-fetches rather than serving a list captured before the outage
    // (parity with the reference's onclose cache invalidation).
    if (!this.reconnectConnecting) {
      this.reconnectAborted = true;
      // Wake an in-flight backoff sleep so the loop sees the abort at once instead
      // of waiting out the remaining (up to 30s) delay.
      this.reconnectSleep.wakeEarly();
    }
    this._resources = [];
    if (this.hasTriggeredClose && !this.process) return;
    const wasConnected = this._state === 'ready' || this._state === 'connecting';
    this.hasTriggeredClose = true;
    this.stopWsKeepalive();
    this.closeHttpStream();

    // Tear down a WebSocket transport's live socket.
    if (this.ws) {
      const sock = this.ws;
      this.ws = null;
      try { sock.close(); } catch { /* already closed */ }
    }

    // Tear down an in-process transport's linked pair (symmetric + idempotent).
    if (this.inProcessTransport) {
      const tr = this.inProcessTransport;
      this.inProcessTransport = null;
      void tr.close().catch(() => { /* already closed */ });
    }

    const proc = this.process;
    const pid = this.processPid;
    const uptimeMs = this.uptime;
    this.process = null;
    this.processPid = null;
    this.connectionStartTime = null;

    if (proc) {
      this.gracefulShutdown(proc, pid);
    }

    this._state = 'disconnected';
    this.rejectAllPending(new Error('Client disconnected'));
    // Abort any in-flight server→client prompts so their handlers unblock.
    for (const controller of this._inboundAborts.values()) controller.abort();
    this._inboundAborts.clear();

    if (wasConnected) {
      this.emit('close', null, uptimeMs);
    }
  }

  private gracefulShutdown(proc: ChildProcess, pid: number | null): void {
    gracefulShutdownStdioChild(proc, pid);
  }

  classifyError(err: Error): McpTerminalError {
    return classifyMcpTerminalError(err);
  }

  /** Coverage/test seam — delegates to the extracted terminal-error helper. */
  private errorContext(code: string): string {
    return mcpTerminalErrorContext(code);
  }

  /** Coverage/test seam — delegates to the extracted session-expiry body check. */
  private isSessionExpiredBody(body: string): boolean {
    return isMcpSessionExpiredBody(body);
  }

  /** Coverage/test seam — delegates to the extracted reconnect backoff helper. */
  private reconnectDelay(attempt: number): number {
    return computeMcpReconnectDelayMs(attempt);
  }

  private assertReady(): void {
    if (this._state !== 'ready') {
      throw new Error(`MCP client not ready (state: ${this._state})`);
    }
  }

  /**
   * Transition to the `needs-auth` state and emit `needs-auth` after an
   * unrecoverable authentication failure (401 / 403-revoked that re-auth could not
   * fix), returning the {@link McpAuthError} to reject with. The manager surfaces
   * this as the per-server `needs-auth` status so the UI can prompt the user to
   * re-authenticate via `/mcp` (parity with the reference's needs-auth client
   * state). A subsequent successful connect/reconnect flips the state back to
   * `ready`, clearing the flag.
   */
  private flagNeedsAuth(message: string): McpAuthError {
    this._state = 'needs-auth';
    this.emit('needs-auth');
    return new McpAuthError(message);
  }

  private async sendRequestAuto(method: string, params: Record<string, unknown>, signal?: AbortSignal, timeoutMs?: number): Promise<unknown> {
    if ((this.transport === 'sse' || this.transport === 'http') && this.sseUrl) {
      return this.sendHttpRequest(method, params, signal, false, timeoutMs);
    }
    return this.sendRequest(method, params, signal, timeoutMs);
  }

  private async sendHttpRequest(method: string, params: Record<string, unknown>, signal?: AbortSignal, retried = false, timeoutMs?: number, forceNotification = false): Promise<unknown> {
    // A method may be sent as a JSON-RPC notification (no id, fire-and-forget) either
    // because it is a protocol `notifications/*` message OR because a caller (the public
    // {@link notify}) explicitly asked for notification semantics on a custom method.
    const isNotification = method.startsWith('notifications/') || forceNotification;
    const msg: Record<string, unknown> = { jsonrpc: '2.0', method, params };
    if (!isNotification) {
      msg.id = ++this.requestId;
    }
    const body = JSON.stringify(msg);
    const http = this.sseUrl!.startsWith('https') ? require('https') : require('http');
    // OAuth 2.1 (2025-06-18): attach the current bearer token, if any, before the request.
    const authHeader = this.oauth ? await this.oauth.authorizationHeader() : null;
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error('MCP request aborted'));
        return;
      }

      const headers: Record<string, string> = {
        'Content-Type': 'application/json',
        'Accept': 'application/json, text/event-stream',
        'User-Agent': getMcpUserAgent(),
        ...this.headers,
      };
      // 2025-06-18: every HTTP request after the initialize handshake MUST carry
      // the negotiated protocol version so the server pins compatible framing.
      if (method !== 'initialize' && this._protocolVersion) {
        headers['MCP-Protocol-Version'] = this._protocolVersion;
      }
      // Echo the server-assigned session id (if any) on every subsequent request.
      if (this.httpSessionId) {
        headers['Mcp-Session-Id'] = this.httpSessionId;
      }
      if (authHeader && !headers.Authorization && !headers.authorization) {
        headers.Authorization = authHeader;
      }
      const req = http.request(new URL(this.sseUrl!), {
        method: 'POST',
        headers,
        timeout: timeoutMs ?? this.requestTimeout,
      }, (res: any) => {
        const statusCode = res.statusCode;
        // Capture the session id the server assigns at initialize (2025 spec).
        const sid = res.headers?.['mcp-session-id'];
        if (typeof sid === 'string' && sid) this.httpSessionId = sid;
        // Collect raw chunks and decode ONCE on end: the old `data += d` coerced
        // every Buffer chunk to a UTF-8 string and built a cons-string (a redundant
        // per-chunk decode plus a multi-byte-boundary corruption hazard). A single
        // Buffer.concat + toString is behavior-identical for well-formed UTF-8.
        const chunks: Buffer[] = [];
        res.on('data', (d: Buffer) => chunks.push(d));
        res.on('end', () => {
          const data = Buffer.concat(chunks).toString('utf-8');
          // Notifications: server responds with 202 Accepted (empty body)
          if (isNotification) {
            resolve(undefined);
            return;
          }
          // OAuth 2.1: a 401 triggers (re)authorization; on success retry once.
          if (statusCode === 401 && this.oauth && !retried) {
            const www = (res.headers?.['www-authenticate'] as string | undefined) ?? null;
            this.oauth.onUnauthorized(www).then((ok: boolean) => {
              if (ok) {
                this.sendHttpRequest(method, params, signal, true, timeoutMs, forceNotification).then(resolve, reject);
              } else {
                reject(this.flagNeedsAuth('MCP HTTP 401 Unauthorized (authorization failed)'));
              }
            }).catch(reject);
            return;
          }
          // OAuth 2.1 step-up: a 403 insufficient_scope means the token is valid
          // but lacks a required scope — drive a full re-consent for the wider
          // scope and retry once on success (a non-step-up 403 is a real denial).
          if (statusCode === 403 && this.oauth && !retried) {
            const www = (res.headers?.['www-authenticate'] as string | undefined) ?? null;
            // A 403 whose challenge/body marks the token revoked/invalid is NOT a
            // scope step-up — the grant is gone, so drive a FULL re-authorization
            // (onUnauthorized) and retry once, mirroring the reference's also403Revoked.
            if (is403RevokedToken(www, data)) {
              this.oauth.onUnauthorized(www).then((ok: boolean) => {
                if (ok) {
                  this.sendHttpRequest(method, params, signal, true, timeoutMs, forceNotification).then(resolve, reject);
                } else {
                  reject(this.flagNeedsAuth('MCP HTTP 403 Forbidden (token revoked — re-authorization failed)'));
                }
              }).catch(reject);
              return;
            }
            this.oauth.onForbidden(www).then((ok: boolean) => {
              if (ok) {
                this.sendHttpRequest(method, params, signal, true, timeoutMs, forceNotification).then(resolve, reject);
              } else {
                reject(new Error('MCP HTTP 403 Forbidden (insufficient scope — authorization failed)'));
              }
            }).catch(reject);
            return;
          }
          if (statusCode === 404 && isMcpSessionExpiredBody(data)) {
            this._state = 'error';
            this.emit('session-expired');
            reject(new McpSessionExpiredError());
            return;
          }
          try {
            // Try direct JSON parse first; if that fails, extract from
            // SSE framing (text/event-stream: "event: message\ndata: {…}")
            let jsonStr = data;
            try {
              JSON.parse(jsonStr);
            } catch {
              const dataLine = data.split('\n').find(l => l.startsWith('data: '));
              if (dataLine) {
                jsonStr = dataLine.slice(6);
              }
            }
            const parsed = JSON.parse(jsonStr);
            if (parsed.error) {
              if (parsed.error.code === -32001 || isMcpConnectionClosedError(parsed.error.code, parsed.error.message)) {
                this._state = 'error';
                this.emit('session-expired');
                reject(new McpSessionExpiredError());
                return;
              }
              reject(new McpRpcError(parsed.error.code, parsed.error.message, parsed.error.data));
            } else {
              resolve(parsed.result);
            }
          } catch {
            reject(new Error('Invalid JSON response from MCP SSE server'));
          }
        });
      });

      const abortHandler = () => {
        req.destroy();
        reject(new Error('MCP request aborted'));
      };
      if (signal) {
        signal.addEventListener('abort', abortHandler, { once: true });
        req.on('close', () => signal.removeEventListener('abort', abortHandler));
      }

      req.on('error', (err: Error) => {
        const classified = this.classifyError(err);
        if (classified.code !== 'UNKNOWN') {
          this.emit('terminal-error', classified);
        }
        reject(err);
      });
      req.on('timeout', () => { req.destroy(); reject(new Error(this.formatTimeoutMessage(method, params, timeoutMs ?? this.requestTimeout))); });
      // Outbound POST is a data frame over the client→server leg — record it so the
      // proactive keepalive stays idle while real requests are already flowing.
      this.httpStreamLastDataActivity = Date.now();
      req.write(body);
      req.end();
    });
  }

  private async openHttpStream(): Promise<void> {
    return this.httpGetStream.open();
  }

  private async buildStreamHeaders(accept: string): Promise<Record<string, string>> {
    return buildMcpStreamHeaders({
      accept,
      headers: this.headers,
      protocolVersion: this._protocolVersion,
      httpSessionId: this.httpSessionId,
      oauth: this.oauth,
    });
  }

  private closeHttpStream(): void {
    this.httpGetStream.close(() => this.stopHttpKeepalive());
  }

  /** Pre-extract field names retained for stream-resilience / http-transport tests. */
  private get httpStreamClosed(): boolean {
    return this.httpGetStream.isClosed;
  }

  private set httpStreamClosed(closed: boolean) {
    if (!closed) this.httpGetStream.prepareForNewSession();
  }

  private get httpStreamReq(): { destroy: () => void } | null {
    return this.httpGetStream.activeRequest;
  }

  private set httpStreamReq(req: { destroy: () => void } | null) {
    this.httpGetStream.testActiveRequest = req;
  }

  private resetHttpStreamLiveness(): void {
    this.httpGetStream.armLivenessWatchdog();
  }

  private get httpStreamReconnectAttempts(): number {
    return this.httpGetStream.reconnectAttemptCount;
  }

  private set httpStreamReconnectAttempts(n: number) {
    this.httpGetStream.reconnectAttemptCount = n;
  }

  private get httpStreamReconnectStartTime(): number | null {
    return this.httpGetStream.reconnectBudgetStartTime;
  }

  private set httpStreamReconnectStartTime(t: number | null) {
    this.httpGetStream.reconnectBudgetStartTime = t;
  }

  private scheduleHttpStreamReconnect(): void {
    this.httpGetStream.scheduleHttpStreamReconnect();
  }

  /** Coverage/test seam — delegates to the extracted HTTP GET stream buffer. */
  private processHttpStreamBuffer(chunk?: string): void {
    this.httpGetStream.processHttpStreamBuffer(chunk ?? '');
  }

  private postServerResponse(id: number, payload: { result: unknown } | { error: { code: number; message: string } }): void {
    const url = this.sseUrl;
    if (!url) return;
    postMcpHttpServerResponse(url, id, payload, this.requestTimeout, (accept) => this.buildStreamHeaders(accept));
  }

  private formatTimeoutMessage(method: string, params: Record<string, unknown>, timeoutMs: number): string {
    return formatMcpRequestTimeoutMessage(method, params, timeoutMs, this._serverInfo?.name);
  }

  private appendStderrTail(text: string): void {
    appendMcpStderrTailLines(this._stderrTail, text);
  }

  private sendRequest(method: string, params: Record<string, unknown>, signal?: AbortSignal, timeoutMs?: number): Promise<unknown> {
    return new Promise((resolve, reject) => {
      if (signal?.aborted) {
        reject(new Error('MCP request aborted'));
        return;
      }

      const id = ++this.requestId;
      const request: JsonRpcRequest = {
        jsonrpc: '2.0',
        id,
        method,
        params,
      };

      const effectiveTimeout = timeoutMs ?? this.requestTimeout;
      // A non-finite `timeoutMs` means "no per-request deadline" — the caller bounds
      // this request itself (e.g. the initialize handshake, which is wrapped by the
      // outer `boundedCall(connectTimeout)` guard). Arming a second, shorter inner
      // timer there would let a small `requestTimeout` abort the handshake before the
      // connect budget elapses (a wall-clock race under load). Leaving it unbounded
      // keeps the connect timeout the single authority over the handshake deadline.
      const timer = Number.isFinite(effectiveTimeout)
        ? setTimeout(() => {
            this.pendingRequests.delete(id);
            reject(new Error(this.formatTimeoutMessage(method, params, effectiveTimeout)));
          }, effectiveTimeout)
        : undefined;

      let abortHandler: (() => void) | undefined;
      if (signal) {
        abortHandler = () => {
          clearTimeout(timer);
          this.pendingRequests.delete(id);
          this.sendCancelled(id, 'client aborted');
          reject(new Error('MCP request aborted'));
        };
        signal.addEventListener('abort', abortHandler, { once: true });
      }

      this.pendingRequests.set(id, { resolve, reject, timer, abortHandler });
      this.writeMessage(request);
    });
  }

  /** notifications/cancelled — tell the server we abandoned an in-flight request. */
  private sendCancelled(requestId: number, reason: string): void {
    try {
      if (this.process?.stdin?.writable) {
        this.writeMessage({ jsonrpc: '2.0', method: 'notifications/cancelled', params: { requestId, reason } });
      }
    } catch {
      /* best-effort: the connection may already be gone */
    }
  }

  private async sendNotification(method: string, params: Record<string, unknown>): Promise<void> {
    // Remote (http/sse) transports have no persistent write pipe — a notification is
    // a POST with no id (fire-and-forget, 202 Accepted). Local (stdio/ws) transports
    // frame it directly on the live connection.
    if ((this.transport === 'http' || this.transport === 'sse') && this.sseUrl) {
      await this.sendHttpRequest(method, params, undefined, false, undefined, true);
      return;
    }
    const notification: JsonRpcNotification = {
      jsonrpc: '2.0',
      method,
      params,
    };
    this.writeMessage(notification);
  }

  /**
   * Public outbound-notification API (the reference-parity `client.notification({method, params})`,
   * services/mcp/vscodeSdkMcp.ts) — push an application-level JSON-RPC notification to a
   * connected server, e.g. `notify('file_updated', { filePath, oldContent, newContent })`
   * or `notify('experiment_gates', { gates })`. Unlike the protocol-standard
   * {@link sendNotification} call sites (`notifications/initialized`), this accepts an
   * ARBITRARY method + params so a host embedding AMI can keep an MCP server informed of
   * host-side state. Transport-agnostic (stdio/ws frame it; http/sse POST it with no id).
   * Rejects when the client is not ready so a message is never silently dropped onto a
   * dead connection.
   */
  async notify(method: string, params: Record<string, unknown> = {}): Promise<void> {
    if (!method.trim()) throw new Error('notify() requires a non-empty method name');
    this.assertReady();
    await this.sendNotification(method, params);
  }

  private writeMessage(msg: JsonRpcRequest | JsonRpcNotification | JsonRpcResponse): void {
    // In-process transport: hand the message object straight to the linked peer.
    if (this.transport === 'inprocess') {
      if (!this.inProcessTransport || this.inProcessTransport.closed) {
        throw new Error('MCP in-process transport is closed');
      }
      // send() delivers on a microtask and surfaces a delivery fault via onerror;
      // the sync closed-guard above already covers the "not writable" contract.
      void this.inProcessTransport.send(msg).catch(() => { /* surfaced via onerror */ });
      return;
    }
    // WebSocket transport: each message is one discrete frame (no newline framing).
    if ((this.transport === 'ws' || this.transport === 'wss') && this.ws) {
      if (this.ws.readyState !== MCP_WS_OPEN) {
        throw new Error('MCP WebSocket is not open');
      }
      this.ws.send(JSON.stringify(msg));
      return;
    }
    if (!this.process?.stdin?.writable) {
      throw new Error('MCP server stdin not writable');
    }
    const json = JSON.stringify(msg);
    this.process.stdin.write(json + '\n');
  }

  /**
   * Reply to a server→client JSON-RPC request. Used by the ping/roots/
   * elicitation/sampling handlers so no server request is ever left unanswered.
   * Stdio writes the response to the child's stdin; the Streamable-HTTP transport
   * (whose server→client requests arrive on the GET SSE stream) POSTs it back to
   * the same endpoint. With neither available this is a safe no-op.
   */
  private respondToServerRequest(id: number, payload: { result: unknown } | { error: { code: number; message: string } }): void {
    // In-process: the reply is delivered to the linked peer.
    if (this.transport === 'inprocess' && this.inProcessTransport && !this.inProcessTransport.closed) {
      try { this.writeMessage({ jsonrpc: '2.0', id, ...payload } as JsonRpcResponse); } catch { /* peer gone */ }
      return;
    }
    // WebSocket: the reply is a frame on the same socket.
    if ((this.transport === 'ws' || this.transport === 'wss') && this.ws) {
      try { this.writeMessage({ jsonrpc: '2.0', id, ...payload } as JsonRpcResponse); } catch { /* socket gone */ }
      return;
    }
    if (this.process?.stdin?.writable) {
      this.writeMessage({ jsonrpc: '2.0', id, ...payload } as JsonRpcResponse);
      return;
    }
    if ((this.transport === 'http' || this.transport === 'sse') && this.sseUrl) {
      this.postServerResponse(id, payload);
    }
  }

  private processBuffer(): void {
    const lines = this.buffer.split('\n');
    this.buffer = lines.pop()!;

    for (const line of lines) {
      const trimmed = line.trim();
      if (!trimmed) continue;
      try {
        const msg = JSON.parse(trimmed) as JsonRpcResponse | JsonRpcNotification;
        this.routeMessage(msg);
      } catch {
        this.emit('parse-error', trimmed);
      }
    }

    this.enforceStdioBufferCap();
  }

  /**
   * L31: bound the accumulated read buffer. Every complete (newline-delimited)
   * message has already been routed; what remains is a single not-yet-terminated
   * line. If that remainder exceeds the cap, a server is either never sending a
   * newline or streaming one oversized line — drop it and signal the overflow
   * rather than letting the buffer grow without bound. Runs on every chunk (even
   * newline-free ones) so the bound holds regardless of framing.
   */
  private enforceStdioBufferCap(): void {
    if (this.buffer.length > MCP_MAX_STDIO_BUFFER) {
      const droppedBytes = this.buffer.length;
      this.buffer = '';
      this.emit(
        'protocol-error',
        `MCP stdio read buffer exceeded ${MCP_MAX_STDIO_BUFFER} bytes without a complete message; dropped ${droppedBytes} buffered bytes`,
      );
    }
  }

  /**
   * Dispatch a parsed JSON-RPC message to the right handler. Shared by the stdio
   * read loop (processBuffer) and the Streamable-HTTP GET stream so server→client
   * requests and notifications are handled identically across transports.
   */
  private routeMessage(msg: JsonRpcResponse | JsonRpcNotification): void {
    // Reject a malformed JSON-RPC envelope before dispatch: an untrusted server can
    // push arbitrary JSON (a bare primitive, an array where an object is expected, an
    // object with neither id nor method). Such a frame would otherwise silently
    // vanish (no branch matches) or throw inside a branch — surface it instead.
    if (!isValidJsonRpcMessage(msg)) {
      this.emit('protocol-error', "MCP server sent a malformed JSON-RPC message (expected jsonrpc:'2.0' with an id or method)");
      return;
    }
    if ('id' in msg && msg.id !== undefined && 'method' in msg) {
      this.handleNotification(msg as JsonRpcNotification);
    } else if ('id' in msg && msg.id !== undefined) {
      this.handleResponse(msg as JsonRpcResponse);
    } else if ('method' in msg) {
      this.handleNotification(msg as JsonRpcNotification);
    }
  }

  private handleResponse(response: JsonRpcResponse): void {
    const pending = this.pendingRequests.get(response.id);
    if (!pending) return;

    clearTimeout(pending.timer);
    if (pending.abortHandler) {
      // Can't remove from signal directly, but the once:true handles cleanup
    }
    this.pendingRequests.delete(response.id);

    if (response.error) {
      if (response.error.code === -32001) {
        this.emit('session-expired');
        pending.reject(new McpSessionExpiredError());
        return;
      }
      pending.reject(new McpRpcError(response.error.code, response.error.message, response.error.data));
    } else {
      pending.resolve(response.result);
    }
  }

  private handleNotification(notification: JsonRpcNotification): void {
    try {
      this.dispatchNotification(notification);
    } catch (err) {
      // Per-notification error boundary: a single malformed notification or a
      // throwing 'notification' listener must not crash or stall the shared read
      // loop that processes every subsequent message. Isolate and surface it as a
      // dedicated diagnostic (NOT the EventEmitter 'error' event, which would
      // rethrow when unhandled).
      this.emit('notification-error', notification.method, err instanceof Error ? err : new Error(String(err)));
    }
  }

  private dispatchNotification(notification: JsonRpcNotification): void {
    dispatchMcpServerNotification(this.notificationHost, notification);
  }

  private rejectAllPending(error: Error): void {
    for (const [id, pending] of this.pendingRequests) {
      clearTimeout(pending.timer);
      pending.reject(error);
    }
    this.pendingRequests.clear();
  }
}
