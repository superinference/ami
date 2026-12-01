// Split from manager.ts — policy compilation, URL normalization, connect-error classification.
import { McpSessionExpiredError } from './client-validate-mcp-notification-params';
import type { McpServerConfig } from './manager-mcp-server-config';
import {
  wildcardToRegExp,
  type CompiledMcpPolicy,
  type McpPolicyEntry,
  type McpPolicyTarget,
} from './manager-resolve-disabled-mcp-servers';

export function getLoggingSafeMcpBaseUrl(config: McpServerConfig | undefined): string | undefined {
  if (!config || typeof config.url !== 'string') return undefined;
  try {
    const url = new URL(config.url);
    url.search = '';
    return url.toString().replace(/\/$/, '');
  } catch {
    return undefined;
  }
}

const TRANSIENT_CODES = new Set(['ECONNREFUSED', 'ECONNRESET', 'ETIMEDOUT', 'EPIPE', 'ENOTFOUND', 'EAI_AGAIN']);

export function normalizeMcpUrl(raw: string): string | null {
  try {
    const u = new URL(raw.trim());
    const pathname = u.pathname.replace(/\/+$/, '');
    return `${u.protocol}//${u.host.toLowerCase()}${pathname}`;
  } catch {
    return null;
  }
}

export function compileMcpPolicy(entries: readonly McpPolicyEntry[], opts?: { caseInsensitiveNames?: boolean }): CompiledMcpPolicy {
  const ci = opts?.caseInsensitiveNames === true;
  const foldName = (n: string): string => (ci ? n.toLowerCase() : n);
  const p: CompiledMcpPolicy = { ci, names: new Set(), namePatterns: [], urls: new Set(), urlPatterns: [], commands: [], pluginSources: new Set(), pluginSourcePatterns: [] };
  const addName = (n: string): void => {
    const trimmed = n.trim();
    if (trimmed.includes('*')) p.namePatterns.push(wildcardToRegExp(foldName(trimmed)));
    else p.names.add(foldName(trimmed));
  };
  const addPluginSource = (s: string): void => {
    const trimmed = s.trim();
    if (!trimmed) return;
    if (trimmed.includes('*')) p.pluginSourcePatterns.push(wildcardToRegExp(foldName(trimmed)));
    else p.pluginSources.add(foldName(trimmed));
  };
  for (const e of entries || []) {
    if (!e) continue;
    if (typeof e === 'string') {
      const s = e.trim();
      if (!s) continue;
      if (s.includes('*')) {
        if (/:\/\//.test(s)) p.urlPatterns.push(wildcardToRegExp(s));
        else p.namePatterns.push(wildcardToRegExp(foldName(s)));
      } else {
        const norm = normalizeMcpUrl(s);
        if (norm) p.urls.add(norm);
        else p.names.add(foldName(s));
      }
      continue;
    }
    if ('serverName' in e && typeof e.serverName === 'string' && e.serverName) {
      addName(e.serverName);
    } else if ('serverCommand' in e && Array.isArray(e.serverCommand)) {
      p.commands.push(e.serverCommand.map(String));
    } else if ('serverUrl' in e && typeof e.serverUrl === 'string' && e.serverUrl) {
      if (e.serverUrl.includes('*')) p.urlPatterns.push(wildcardToRegExp(e.serverUrl));
      else { const norm = normalizeMcpUrl(e.serverUrl); if (norm) p.urls.add(norm); }
    } else if ('pluginSource' in e && typeof e.pluginSource === 'string' && e.pluginSource) {
      addPluginSource(e.pluginSource);
    } else if ('marketplace' in e && 'plugin' in e && typeof e.marketplace === 'string' && typeof e.plugin === 'string' && e.plugin) {
      addPluginSource(`${e.plugin}@${e.marketplace}`);
      addPluginSource(e.plugin);
    }
  }
  return p;
}

export function matchMcpPolicy(policy: CompiledMcpPolicy, name: string, config?: McpPolicyTarget): boolean {
  const candidate = policy.ci ? name.trim().toLowerCase() : name.trim();
  if (policy.names.has(candidate)) return true;
  if (policy.namePatterns.some((re) => re.test(candidate))) return true;
  if (config?.url) {
    const raw = config.url.trim();
    const norm = normalizeMcpUrl(raw);
    if (norm && policy.urls.has(norm)) return true;
    if (policy.urlPatterns.some((re) => re.test(raw) || (norm !== null && re.test(norm)))) return true;
  }
  if (config?.command && policy.commands.length > 0) {
    const actual = [config.command, ...(config.args ?? [])];
    if (policy.commands.some((c) => c.length === actual.length && c.every((x, i) => x === actual[i]))) return true;
  }
  if (config?.pluginSource) {
    const src = policy.ci ? config.pluginSource.trim().toLowerCase() : config.pluginSource.trim();
    if (policy.pluginSources.has(src)) return true;
    if (policy.pluginSourcePatterns.some((re) => re.test(src))) return true;
  }
  return false;
}

export function isHandshakeFailure(err: unknown): boolean {
  if (isTransientConnectError(err)) return false;
  const msg = err instanceof Error ? err.message : String(err);
  return /exited with code|\binitialize\b|protocol[- ]?version|unsupported protocol|protocolVersion/i.test(msg);
}

export function isTransientConnectError(err: unknown): boolean {
  if (err instanceof McpSessionExpiredError) return false;
  const code = (err as { code?: string })?.code;
  if (code && TRANSIENT_CODES.has(code)) return true;
  const msg = err instanceof Error ? err.message : String(err);
  return /ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|socket hang up|connect ENOENT/i.test(msg);
}