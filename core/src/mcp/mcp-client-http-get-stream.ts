// Extracted from client.ts
import {
  HTTP_STREAM_RECONNECT_GIVE_UP_MS,
  HTTP_STREAM_SEEN_SEQ_CAP,
  HTTP_STREAM_SEEN_SEQ_PRUNE_MARGIN,
} from './client-validate-mcp-notification-params';
import type { JsonRpcNotification, JsonRpcResponse, McpClientState } from './client-validate-mcp-notification-params';
import { PERMANENT_HTTP_STREAM_CODES } from './client-bound-mcp-response';
import type { McpTransport } from './client-mcp-elicitation-request';
import { computeMcpReconnectDelayMs } from './mcp-client-reconnect-timing';

export interface McpHttpGetStreamHost {
  getTransport(): McpTransport;
  getSseUrl(): string | null;
  getClientState(): McpClientState;
  getLivenessTimeoutMs(): number;
  buildStreamHeaders(accept: string): Promise<Record<string, string>>;
  routeMessage(msg: JsonRpcResponse | JsonRpcNotification): void;
  emit(event: string, ...args: unknown[]): boolean;
  onInboundDataActivity(): void;
}

/**
 * Streamable-HTTP server→client GET SSE stream (MCP spec). Owns buffering, dedup,
 * liveness, and bounded reconnect for the long-lived notification channel.
 */
export class McpHttpGetStream {
  private closed = false;
  private buffer = '';
  private carryCr = false;
  private req: { destroy: () => void } | null = null;
  private livenessTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectAttempts = 0;
  private reconnectStartTime: number | null = null;
  private lastSequenceNum = 0;
  private readonly seenSequenceNums = new Set<number>();
  /** Optional override for stream-resilience tests that drove the pre-extract field. */
  private testReqOverride: { destroy: () => void } | null | undefined;

  constructor(private readonly host: McpHttpGetStreamHost) {}

  get isClosed(): boolean {
    return this.closed;
  }

  /** In-flight GET request handle (null when idle); used by disconnect tests. */
  get activeRequest(): { destroy: () => void } | null {
    if (this.testReqOverride !== undefined) return this.testReqOverride;
    return this.req;
  }

  set testActiveRequest(req: { destroy: () => void } | null) {
    this.testReqOverride = req;
  }

  /** Coverage/test seam — arms the GET-stream liveness watchdog without inbound data. */
  armLivenessWatchdog(): void {
    this.resetLiveness();
  }

  get reconnectAttemptCount(): number {
    return this.reconnectAttempts;
  }

  set reconnectAttemptCount(n: number) {
    this.reconnectAttempts = n;
  }

  get reconnectBudgetStartTime(): number | null {
    return this.reconnectStartTime;
  }

  set reconnectBudgetStartTime(t: number | null) {
    this.reconnectStartTime = t;
  }

  get lastEventSequenceNum(): number {
    return this.lastSequenceNum;
  }

  /** Exposed for stream-resilience tests that drove the pre-extract private scheduler. */
  scheduleHttpStreamReconnect(): void {
    this.scheduleReconnect();
  }

  /** Coverage seam — preserves the pre-split `McpClient#processHttpStreamBuffer` name. */
  processHttpStreamBuffer(chunk = ''): void {
    this.appendChunk(chunk);
  }

  /** Reset reconnect counters when the HTTP transport handshakes successfully. */
  prepareForNewSession(): void {
    this.closed = false;
    this.reconnectAttempts = 0;
    this.reconnectStartTime = null;
  }

  close(stopHttpKeepalive: () => void): void {
    this.closed = true;
    stopHttpKeepalive();
    this.clearLiveness();
    const req = this.req;
    this.req = null;
    if (req) {
      try { req.destroy(); } catch { /* already gone */ }
    }
  }

  async open(): Promise<void> {
    if (this.host.getTransport() !== 'http' || !this.host.getSseUrl() || this.closed) return;
    const sseUrl = this.host.getSseUrl()!;
    const http = sseUrl.startsWith('https') ? require('https') : require('http');
    const headers = await this.host.buildStreamHeaders('text/event-stream');
    const streamUrl = new URL(sseUrl);
    if (this.lastSequenceNum > 0) {
      streamUrl.searchParams.set('from_sequence_num', String(this.lastSequenceNum));
      headers['Last-Event-ID'] = String(this.lastSequenceNum);
    }
    if (this.closed) return;
    this.buffer = '';
    this.carryCr = false;
    const req = http.request(streamUrl, { method: 'GET', headers }, (res: {
      statusCode?: number;
      resume: () => void;
      setEncoding: (enc: string) => void;
      on: (ev: string, fn: (...a: unknown[]) => void) => void;
    }) => {
      const statusCode = res.statusCode;
      if (statusCode === 405 || statusCode === 404 || statusCode === 501) {
        res.resume();
        this.req = null;
        this.host.emit('http-stream-unsupported', statusCode);
        return;
      }
      if (statusCode !== undefined && PERMANENT_HTTP_STREAM_CODES.has(statusCode)) {
        res.resume();
        this.req = null;
        this.closed = true;
        this.host.emit('http-stream-closed', statusCode);
        return;
      }
      if (statusCode !== 200) {
        res.resume();
        this.req = null;
        this.scheduleReconnect();
        return;
      }
      this.reconnectAttempts = 0;
      this.reconnectStartTime = null;
      this.resetLiveness();
      res.setEncoding('utf-8');
      res.on('data', (chunk: unknown) => {
        this.resetLiveness();
        this.host.onInboundDataActivity();
        this.appendChunk(String(chunk));
      });
      res.on('end', () => { this.clearLiveness(); this.req = null; this.scheduleReconnect(); });
      res.on('error', () => { this.clearLiveness(); this.req = null; this.scheduleReconnect(); });
    });
    req.on('error', () => { this.clearLiveness(); this.req = null; this.scheduleReconnect(); });
    this.req = req;
    req.end();
  }

  private appendChunk(chunk = ''): void {
    let s = chunk;
    if (this.carryCr) {
      this.carryCr = false;
      s = '\r' + s;
    }
    if (s.endsWith('\r')) {
      this.carryCr = true;
      s = s.slice(0, -1);
    }
    this.buffer += s.replace(/\r\n/g, '\n');
    let sep: number;
    while ((sep = this.buffer.indexOf('\n\n')) !== -1) {
      const rawEvent = this.buffer.slice(0, sep);
      this.buffer = this.buffer.slice(sep + 2);
      this.handleSseEvent(rawEvent);
    }
  }

  private handleSseEvent(rawEvent: string): void {
    const dataParts: string[] = [];
    let eventId: string | null = null;
    for (const line of rawEvent.split('\n')) {
      if (line.startsWith('data:')) {
        dataParts.push(line.slice(line.startsWith('data: ') ? 6 : 5));
      } else if (line.startsWith('id:')) {
        eventId = line.slice(line.startsWith('id: ') ? 4 : 3);
      }
    }
    if (eventId !== null) {
      const seqNum = parseInt(eventId, 10);
      if (!Number.isNaN(seqNum)) {
        if (this.seenSequenceNums.has(seqNum)) {
          this.host.emit('http-stream-duplicate', seqNum);
          return;
        }
        this.seenSequenceNums.add(seqNum);
        if (this.seenSequenceNums.size > HTTP_STREAM_SEEN_SEQ_CAP) {
          const threshold = this.lastSequenceNum - HTTP_STREAM_SEEN_SEQ_PRUNE_MARGIN;
          for (const n of this.seenSequenceNums) {
            if (n < threshold) this.seenSequenceNums.delete(n);
          }
        }
        if (seqNum > this.lastSequenceNum) this.lastSequenceNum = seqNum;
      }
    }
    if (dataParts.length === 0) return;
    const payload = dataParts.join('\n');
    try {
      const parsed = JSON.parse(payload);
      if (Array.isArray(parsed)) {
        for (const m of parsed) this.host.routeMessage(m as JsonRpcResponse | JsonRpcNotification);
      } else {
        this.host.routeMessage(parsed as JsonRpcResponse | JsonRpcNotification);
      }
    } catch {
      this.host.emit('parse-error', payload);
    }
  }

  private scheduleReconnect(): void {
    if (this.closed || this.host.getClientState() !== 'ready') return;
    const now = Date.now();
    if (this.reconnectStartTime === null) this.reconnectStartTime = now;
    if (now - this.reconnectStartTime >= HTTP_STREAM_RECONNECT_GIVE_UP_MS) {
      this.host.emit('http-stream-closed');
      return;
    }
    const attempt = this.reconnectAttempts++;
    const delay = computeMcpReconnectDelayMs(attempt);
    const timer = setTimeout(() => {
      if (this.closed || this.host.getClientState() !== 'ready') return;
      this.open().catch(() => { /* bounded retry */ });
    }, delay);
    timer.unref?.();
  }

  private resetLiveness(): void {
    this.clearLiveness();
    const timer = setTimeout(() => {
      this.livenessTimer = null;
      this.host.emit('http-stream-liveness-timeout');
      const req = this.req;
      this.req = null;
      if (req) { try { req.destroy(); } catch { /* already gone */ } }
      this.scheduleHttpStreamReconnect();
    }, this.host.getLivenessTimeoutMs());
    timer.unref?.();
    this.livenessTimer = timer;
  }

  private clearLiveness(): void {
    if (this.livenessTimer) {
      clearTimeout(this.livenessTimer);
      this.livenessTimer = null;
    }
  }
}