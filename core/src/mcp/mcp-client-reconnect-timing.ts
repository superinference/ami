// Extracted from client.ts
import {
  HTTP_STREAM_RECONNECT_BASE_MS,
  HTTP_STREAM_RECONNECT_MAX_MS,
  RECONNECT_JITTER_FRAC,
} from './client-validate-mcp-notification-params';

/** Capped exponential reconnect delay (ms) with ±25% jitter. */
export function computeMcpReconnectDelayMs(attempt: number): number {
  const base = Math.min(HTTP_STREAM_RECONNECT_BASE_MS * Math.pow(2, attempt), HTTP_STREAM_RECONNECT_MAX_MS);
  const jitter = base * RECONNECT_JITTER_FRAC * (2 * Math.random() - 1);
  return Math.max(0, Math.round(base + jitter));
}

/**
 * Backoff sleep that can be woken early (e.g. disconnect while a reconnect loop sleeps).
 * The timer is unref'd so it never keeps the event loop alive on its own.
 */
export class McpReconnectBackoffSleep {
  private wake: (() => void) | null = null;
  private timer: ReturnType<typeof setTimeout> | null = null;

  sleep(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      this.wake = resolve;
      const timer = setTimeout(() => {
        this.timer = null;
        this.wake = null;
        resolve();
      }, ms);
      timer.unref?.();
      this.timer = timer;
    });
  }

  wakeEarly(): void {
    if (this.timer) {
      clearTimeout(this.timer);
      this.timer = null;
    }
    const wake = this.wake;
    this.wake = null;
    if (wake) wake();
  }
}