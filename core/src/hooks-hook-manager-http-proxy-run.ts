// Split from hooks.ts (hand-extracted; behavior preserved).
import { log as coreLog } from './logger';
import { combineHookAbort } from './hooks-event-concurrency-limiter';
import { sanitizeHookOutput } from './hooks-session-context';
import type { HttpHookConfig } from './hooks-command-hook-config';
import type { HookManagerEngineHttpRunHost } from './hooks-hook-manager-engine-http-run';

export async function runHttpHookViaProxyForManager(
  host: HookManagerEngineHttpRunHost,
  
  config: HttpHookConfig,
  eventData: string,
  headers: Record<string, string>,
  abort: ReturnType<typeof combineHookAbort>,
  timeoutMs: number,
  onFail: () => string,
  onFailWith: (detail: string) => string,
): Promise<string> {
  const failDetail = (err?: Error): string =>
    abort.timedOut() ? `timed out after ${timeoutMs}ms`
      : abort.aborted() ? 'request cancelled'
        : (err?.message || 'transport error');
  try {
    // Default lazily to the provider proxy/mTLS dispatcher wrapper; a wrapper is
    // only installed when a proxy/mTLS env is present (it is here, by construction)
    // so it routes the request through the undici ProxyAgent. undici absent → the
    // wrapper is a no-op passthrough, which still succeeds for a reachable target.
    let doFetch = host._proxiedHookFetch;
    if (!doFetch) {
      const { withProxyDispatcher } = await import('./provider');
      doFetch = withProxyDispatcher(undefined, process.env) ?? fetch;
    }
    const res = await doFetch(config.url, {
      method: 'POST',
      headers,
      body: eventData,
      signal: abort.signal,
      redirect: 'manual', // == direct path's maxRedirects:0 (redirect-SSRF guard)
    });
    abort.cleanup();
    const body = await res.text();
    coreLog('hooks', `HTTP hook response status ${res.status}, body length ${body.length}`);
    if (res.status < 200 || res.status >= 300) {
      coreLog('hooks', `HTTP hook non-2xx (${res.status})`);
      return onFail();
    }
    return sanitizeHookOutput(body);
  } catch (err) {
    abort.cleanup();
    return onFailWith(failDetail(err instanceof Error ? err : undefined));
  }
}
