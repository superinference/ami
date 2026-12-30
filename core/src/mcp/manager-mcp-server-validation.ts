// Split from manager.ts — IDE autoconnect, config shape validation, desktop import.
import * as fs from 'fs';
import * as path from 'path';
import { isEnvTruthy } from '../privacy-level';
import { isEnvDefinedFalsy } from '../utils/env';
import { defaultDesktopImportEnv, stripJsonBom } from './manager-find-mcp-config-scopes';
import type { DesktopImportEnv } from './manager-find-mcp-config-scopes';
import type { McpServerConfig } from './manager-mcp-server-config';
import { MCP_IDE_AUTOCONNECT_ENV, MCP_IDE_SSE_PORT_ENV, normalizeMcpServerEntry } from './manager-resolve-mcp-server-headers';
import type { IdeAutoConnectOptions } from './manager-resolve-mcp-server-headers';
import { isValidCallbackPort } from './manager-resolve-disabled-mcp-servers';

/** Transport values AMI understands (for config validation / `type` mapping).
 *  Includes the reference-parity IDE discriminants (`sse-ide`/`ws-ide`) and the
 *  in-process `sdk` transport so a `{ "type": "sse-ide", … }` entry validates. */
const SUPPORTED_MCP_TRANSPORTS = new Set(['stdio', 'sse', 'http', 'ws', 'wss', 'sse-ide', 'ws-ide', 'sdk']);

/** Terminals of code editors that embed a terminal and expose an MCP SSE endpoint. */
const SUPPORTED_IDE_TERM_PROGRAMS = new Set(['vscode', 'cursor', 'windsurf']);

/**
 * True when the current terminal is a known code-editor terminal
 * (the reference-parity `isSupportedTerminal`): VS Code / Cursor / Windsurf expose an
 * embedded terminal whose `TERM_PROGRAM` identifies the host editor, which is a
 * strong signal the user wants the editor integration auto-connected.
 */
export function isSupportedIdeTerminal(env: NodeJS.ProcessEnv = process.env): boolean {
  const tp = env.TERM_PROGRAM;
  return tp !== undefined && SUPPORTED_IDE_TERM_PROGRAMS.has(tp.toLowerCase());
}

/**
 * Re-exported from the canonical env-utils home ({@link isEnvDefinedFalsy}) so the
 * IDE auto-connect waterfall and every other opt-out site share ONE definition
 * (§0b.6 — no per-site re-derivation). The hard-opt-out companion to
 * {@link isEnvTruthy}: `true` ONLY for an EXPLICIT falsy env value
 * (`0`/`false`/`no`/`off`), never for unset/empty.
 */
export { isEnvDefinedFalsy };

/**
 * Decide whether to auto-connect to a code-editor-launched MCP endpoint, matching
 * the reference's `addIde` waterfall (useIDEIntegration.ts:L32-36):
 *   (config knob OR `--ide` flag OR a supported editor terminal OR an inherited
 *    SSE port OR a pending extension install OR a truthy `AMI_AUTO_CONNECT_IDE`)
 *   AND NOT an explicit falsy `AMI_AUTO_CONNECT_IDE`.
 * The explicit-falsy override is a HARD opt-out that wins over every enabling input.
 */
export function shouldAutoConnectIde(opts: IdeAutoConnectOptions = {}): boolean {
  const env = opts.env ?? process.env;
  const override = env[MCP_IDE_AUTOCONNECT_ENV];
  if (isEnvDefinedFalsy(override)) return false;
  return Boolean(
    opts.configEnabled ||
    opts.flag ||
    isSupportedIdeTerminal(env) ||
    env[MCP_IDE_SSE_PORT_ENV] ||
    opts.ideToInstall ||
    isEnvTruthy(override),
  );
}

/** URL schemes a remote MCP endpoint may use (well-formedness validation). */
const MCP_URL_SCHEMES = new Set(['http:', 'https:', 'ws:', 'wss:']);

/**
 * Infer a REMOTE transport from an endpoint URL's scheme when a config supplies a
 * `url` but no explicit `transport` (the reference-parity scheme inference, ide.tsx:L585-593
 * `url.startsWith('ws:') ? 'ws-ide' : 'sse-ide'`): a `ws:`/`wss:` URL is a WebSocket
 * transport, an `http:`/`https:` URL is the Streamable-HTTP transport. Returns
 * `undefined` for a non-URL / unknown scheme so the caller falls back to its default
 * (stdio) dispatch. This stops a `{ "url": "wss://…" }` entry with no `transport`
 * from being wrongly dispatched down the stdio `connect()` path.
 */
export function inferMcpTransportFromUrl(url: string | undefined): 'ws' | 'wss' | 'http' | undefined {
  if (!url) return undefined;
  try {
    const proto = new URL(url.trim()).protocol;
    if (proto === 'ws:') return 'ws';
    if (proto === 'wss:') return 'wss';
    if (proto === 'http:' || proto === 'https:') return 'http';
  } catch {
    return undefined;
  }
  return undefined;
}

/**
 * True when `raw` is a well-formed remote MCP endpoint URL — it parses as a URL AND
 * its scheme is one of http/https/ws/wss (the reference-parity add-time URL validation,
 * xaaIdpCommand.ts:L44-58: a user-supplied URL is validated as a real URL BEFORE it
 * is persisted, so one malformed value cannot poison the settings file on next load).
 * Enforced at `/mcp add` time (not config load) so a hand-edited config stays lenient,
 * exactly like {@link validateMcpServerName}.
 */
export function isValidMcpUrl(raw: string): boolean {
  try {
    return MCP_URL_SCHEMES.has(new URL(raw.trim()).protocol);
  } catch {
    return false;
  }
}

/**
 * Lightweight runtime validation of an (untrusted) MCP server config entry before
 * it reaches a child-process spawn / HTTP request (the reference-parity schema guard).
 * Returns a list of human-readable problems ([] when valid): `command`/`url` must
 * be strings, `args` a string array, `env`/`headers` string→string objects, and
 * `transport` one of stdio|sse|http|ws|wss. The entry is skipped when non-empty.
 */
export function validateMcpServerConfigShape(cfg: unknown): string[] {
  if (typeof cfg !== 'object' || cfg === null || Array.isArray(cfg)) {
    return ['server config must be a JSON object'];
  }
  const c = cfg as Record<string, unknown>;
  const issues: string[] = [];
  if (c.command !== undefined && typeof c.command !== 'string') issues.push('`command` must be a string');
  if (c.url !== undefined && typeof c.url !== 'string') issues.push('`url` must be a string');
  if (c.args !== undefined && (!Array.isArray(c.args) || c.args.some((a) => typeof a !== 'string'))) {
    issues.push('`args` must be an array of strings');
  }
  for (const key of ['env', 'headers', 'userConfig'] as const) {
    const v = c[key];
    if (v !== undefined) {
      if (typeof v !== 'object' || v === null || Array.isArray(v) || Object.values(v as Record<string, unknown>).some((x) => typeof x !== 'string')) {
        issues.push(`\`${key}\` must be an object of string values`);
      }
    }
  }
  for (const key of ['pluginRoot', 'pluginDataDir', 'ideName'] as const) {
    if (c[key] !== undefined && typeof c[key] !== 'string') issues.push(`\`${key}\` must be a string`);
  }
  if (c.containerConfig !== undefined) issues.push(...containerConfigIssues(c.containerConfig));
  if (c.noSandboxEnv !== undefined && !isStringRecord(c.noSandboxEnv)) issues.push('`noSandboxEnv` must map variable names to strings');
  if (c.transport !== undefined && !SUPPORTED_MCP_TRANSPORTS.has(String(c.transport))) {
    issues.push(`unsupported transport "${String(c.transport)}" (expected stdio, sse, http, ws, wss, sse-ide, ws-ide, or sdk)`);
  }
  if (c.oauth !== undefined) {
    if (typeof c.oauth !== 'object' || c.oauth === null || Array.isArray(c.oauth)) {
      issues.push('`oauth` must be an object');
    } else {
      const o = c.oauth as Record<string, unknown>;
      // the reference-parity McpOAuthConfigSchema: an explicit AS-metadata override must be an
      // https URL (never plaintext — it drives token/credential exchange), and a pinned
      // callback port must be a usable TCP port (positive integer in range).
      if (o.authServerMetadataUrl !== undefined) {
        if (typeof o.authServerMetadataUrl !== 'string' || !isHttpsUrl(o.authServerMetadataUrl)) {
          issues.push('`oauth.authServerMetadataUrl` must be an https:// URL');
        }
      }
      if (o.callbackPort !== undefined && !isValidCallbackPort(o.callbackPort as number)) {
        issues.push('`oauth.callbackPort` must be a positive integer (1..65535)');
      }
    }
  }
  return issues;
}

function isStringRecord(value: unknown): boolean {
  return typeof value === 'object' && value !== null && !Array.isArray(value) && Object.values(value).every((v) => typeof v === 'string');
}

function containerConfigIssues(value: unknown): string[] {
  if (typeof value !== 'object' || value === null || Array.isArray(value)) return ['`containerConfig` must be an object'];
  const c = value as Record<string, unknown>;
  const issues: string[] = [];
  if (typeof c.image !== 'string' || !c.image) issues.push('`containerConfig.image` must be a non-empty string');
  if (c.build !== undefined && (typeof c.build !== 'string' || !c.build)) issues.push('`containerConfig.build` must be a directory path');
  if (c.workspace !== undefined && (typeof c.workspace !== 'string' || !c.workspace.startsWith('/'))) {
    issues.push('`containerConfig.workspace` must be an absolute path in the container');
  }
  if (c.extraArgs !== undefined && (!Array.isArray(c.extraArgs) || c.extraArgs.some((a) => typeof a !== 'string'))) {
    issues.push('`containerConfig.extraArgs` must be an array of strings');
  }
  return issues;
}

/**
 * True when `value` parses as a URL whose protocol is exactly `https:`. Used to
 * validate OAuth metadata-URL overrides, which (unlike loopback auth endpoints) must
 * never be plaintext. Distinct from oauth.ts `assertSecureUrl` (which tolerates
 * http loopback) because an AS-metadata URL has no loopback exception.
 */
function isHttpsUrl(value: string): boolean {
  try {
    return new URL(value).protocol === 'https:';
  } catch {
    return false;
  }
}

/** The Windows directory names that are not real user profiles (skipped when
 *  scanning /mnt/c/Users for a desktop config). Mirrors the reference's skip list. */
const WSL_NON_USER_DIRS = new Set(['Public', 'Default', 'Default User', 'All Users']);

/**
 * Resolve the path to a desktop MCP client's `claude_desktop_config.json`
 * (the reference-parity `getClaudeDesktopConfigPath`), or `null` when the platform is
 * unsupported or no config file can be located:
 *  - macOS → `~/Library/Application Support/Claude/claude_desktop_config.json`;
 *  - WSL → first `${USERPROFILE}` (backslashes→slashes, drive-letter stripped) mapped
 *    to `/mnt/c<path>/AppData/Roaming/Claude/…` if it exists, else a scan of
 *    `/mnt/c/Users/<user>/AppData/Roaming/Claude/…` skipping system profiles;
 *  - every other platform → `null` (the reference throws; AMI returns null so an importer
 *    can simply report "nothing to import").
 */
export function resolveDesktopMcpConfigPath(e: DesktopImportEnv = defaultDesktopImportEnv()): string | null {
  if (e.platform === 'darwin') {
    return path.join(e.homedir, 'Library', 'Application Support', 'Claude', 'claude_desktop_config.json');
  }
  if (e.platform === 'linux' && e.isWsl) {
    const profile = e.env.USERPROFILE ? e.env.USERPROFILE.replace(/\\/g, '/') : null;
    if (profile) {
      const wslPath = profile.replace(/^[A-Za-z]:/, '');
      const candidate = `/mnt/c${wslPath}/AppData/Roaming/Claude/claude_desktop_config.json`;
      if (e.exists(candidate)) return candidate;
    }
    let names: string[] = [];
    try { names = e.readdir('/mnt/c/Users'); } catch { names = []; }
    for (const user of names) {
      if (WSL_NON_USER_DIRS.has(user)) continue;
      const candidate = path.posix.join('/mnt/c/Users', user, 'AppData', 'Roaming', 'Claude', 'claude_desktop_config.json');
      if (e.exists(candidate)) return candidate;
    }
  }
  return null;
}

/**
 * Read + validate the MCP servers declared in a desktop client's
 * `claude_desktop_config.json` (the reference-parity `readClaudeDesktopMcpServers`), as a
 * `{ name: config }` map. Every value goes through the same
 * {@link normalizeMcpServerEntry}/{@link validateMcpServerConfigShape} guard used for
 * a config file (a malformed entry is skipped per-entry, not fatal), and only stdio
 * servers (those with a `command`) are returned — the desktop app only persists
 * stdio servers. A missing / unreadable / malformed file, or an unsupported
 * platform, yields `{}` (never throws). The fs/platform seams are injectable for
 * testing.
 */
export function readDesktopMcpServers(opts?: {
  env?: DesktopImportEnv;
  readFile?: (configPath: string) => string;
}): Record<string, McpServerConfig> {
  const env = opts?.env ?? defaultDesktopImportEnv();
  const readFile = opts?.readFile ?? ((p: string) => fs.readFileSync(p, 'utf-8'));
  const configPath = resolveDesktopMcpConfigPath(env);
  if (!configPath) return {};
  let raw: string;
  try {
    raw = readFile(configPath);
  } catch {
    return {};
  }
  let parsed: unknown;
  try {
    parsed = JSON.parse(stripJsonBom(raw).replace(/^\s*\/\/.*$/gm, ''));
  } catch {
    return {};
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) return {};
  const mcpServers = (parsed as Record<string, unknown>).mcpServers;
  if (!mcpServers || typeof mcpServers !== 'object' || Array.isArray(mcpServers)) return {};
  const out: Record<string, McpServerConfig> = {};
  for (const [name, serverConfig] of Object.entries(mcpServers as Record<string, unknown>)) {
    const normalized = normalizeMcpServerEntry(serverConfig);
    if (validateMcpServerConfigShape(normalized).length > 0) continue;
    const cfg = normalized as McpServerConfig;
    // The desktop app persists stdio servers (a `command`); a remote entry with no
    // command is not a desktop-importable server.
    if (!cfg.command) continue;
    out[name] = cfg;
  }
  return out;
}