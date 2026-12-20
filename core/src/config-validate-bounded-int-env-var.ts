// Split from config.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';
import { log as coreLog } from './logger';
import type { ProjectConfig } from './config';

/**
 * Resolve the persisted {@link ProjectConfig.additionalDirectories} to a de-duped list
 * of absolute directory paths to add to the tool-access workspace (parity: the reference
 * Code's `permissions.additionalDirectories`). Relative entries resolve against the
 * project root `cwd`; blank/non-string entries are dropped. Unioned with the
 * remembered `/add-dir` store into the PermissionManager allowed read roots at engine
 * setup. Takes the already-MERGED config (the accumulated cross-layer list) so there
 * is ONE place that normalizes the paths.
 */
export function resolveAdditionalDirectories(
  config: ProjectConfig | null | undefined,
  cwd: string,
): string[] {
  const dirs = config?.additionalDirectories;
  if (!Array.isArray(dirs)) return [];
  const out: string[] = [];
  for (const dir of dirs) {
    if (typeof dir !== 'string' || !dir.trim()) continue;
    const resolved = path.isAbsolute(dir) ? path.normalize(dir) : path.resolve(cwd, dir.trim());
    if (!out.includes(resolved)) out.push(resolved);
  }
  return out;
}

/**
 * Idempotent, guarded rename of a single config KEY (parity: the reference's
 * `migrate*AtStartup` pattern — e.g. `migrateReplBridgeEnabledToRemoteControlAtStartup`
 * — driven by a `saveGlobalConfig(prev => next)` read-modify-write). Returns a NEW
 * config with `oldKey`'s value copied (through `coerce`) into `newKey` and `oldKey`
 * deleted, but ONLY on the exact `(oldKey present AND newKey unset)` branch; every other
 * case is a no-op that returns the SAME reference, which gives two boundary guards:
 *   1. old key absent  → nothing to migrate (safe to re-run every launch);
 *   2. new key already set → NEVER clobber the user's explicit value.
 * Re-running after a successful migration is a no-op (the old key is gone). Pure — the
 * durable write is the caller's (see {@link runConfigKeyMigrations}).
 */
export function migrateConfigKey(
  config: ProjectConfig,
  oldKey: string,
  newKey: string,
  coerce: (value: unknown) => unknown = (v) => v,
): ProjectConfig {
  const rec = config as Record<string, unknown>;
  if (!(oldKey in rec)) return config;
  if (rec[newKey] !== undefined) return config;
  const next: Record<string, unknown> = { ...rec };
  next[newKey] = coerce(rec[oldKey]);
  delete next[oldKey];
  return next as ProjectConfig;
}

/** One deprecated→successor config-key rename applied at startup by {@link runConfigKeyMigrations}. */
export interface ConfigKeyMigration {
  /** The deprecated key to read + delete. */
  from: string;
  /** The successor key to write (only when currently unset). */
  to: string;
  /** Optional value transform (e.g. `Boolean`) applied while copying `from`→`to`. */
  coerce?: (value: unknown) => unknown;
}

/**
 * The ordered registry of deprecated config-key renames. APPEND a new
 * {@link ConfigKeyMigration} here whenever a config key is renamed/deprecated so an
 * existing user's saved value is carried forward (coerced) instead of being silently
 * orphaned — exactly as new directory/value migrations are appended to the startup set.
 * Empty until the first key deprecation; the runner below iterates it every launch.
 */
export const DEPRECATED_CONFIG_KEY_MIGRATIONS: ReadonlyArray<ConfigKeyMigration> = [];

// ---------------------------------------------------------------------------
// Bounded-integer env-var validation (DoS-cap + structured status)
// ---------------------------------------------------------------------------

/** Outcome kind of a {@link validateBoundedIntEnvVar} parse. */
export type BoundedIntStatus =
  /** A valid in-range integer was supplied and used verbatim. */
  | 'ok'
  /** No value (absent/empty) was supplied; the default was used. */
  | 'default'
  /** The value exceeded `max` and was clamped down to it. */
  | 'capped'
  /** The value was non-numeric or below `min`; the default was used. */
  | 'invalid';

/** Structured result of parsing a bounded-integer env var. */
export interface BoundedIntResult {
  /** The value to actually use (always within [min, max]). */
  effective: number;
  status: BoundedIntStatus;
  /** A human/debug diagnostic for the `capped`/`invalid` cases (else undefined). */
  message?: string;
}

/** Tuning for {@link validateBoundedIntEnvVar}. `min` defaults to 1 (positive). */
export interface BoundedIntOptions {
  /** Fallback used when the value is absent or invalid. */
  default: number;
  /** Lowest accepted value (inclusive). Below it the value is rejected. Default 1. */
  min?: number;
  /** Highest accepted value (inclusive). Above it the value is CAPPED to this. */
  max?: number;
}

/**
 * Parse a numeric environment variable into a bounded, trustworthy integer —
 * the single canonical replacement for the ad-hoc `parseInt(env) || DEFAULT` /
 * `Number(env) || DEFAULT` reads scattered across the codebase, which silently
 * coerce NaN/0/negative to the default but apply NO upper ceiling, so a mistaken
 * or hostile `AMI_FIND_MAX_DEPTH=99999999` / `SI_MODEL_LIST_TIMEOUT_MS=huge`
 * flows through verbatim and enables resource-exhaustion / hang (DoS).
 *
 * Returns a structured `{ effective, status, message }` so a caller (and an
 * operator, via the debug log) learns WHEN a value was capped or rejected
 * rather than it failing silently:
 *  - absent/empty            → `{ default }` (no diagnostic);
 *  - NaN or `< min`          → `{ invalid }`, `effective = default`, logged;
 *  - `> max`                 → `{ capped }`,  `effective = max`,     logged;
 *  - otherwise               → `{ ok }`,      `effective = value`.
 *
 * Parity: the reference's `validateBoundedIntEnvVar` (envValidation.ts) upper-limit
 * cap + invalid/capped status reporting. When `name` is empty the debug log is
 * suppressed (the thin {@link parsePositiveIntEnv} wrapper reuses this without a
 * name), so there is exactly one bounded-int implementation.
 */
export function validateBoundedIntEnvVar(
  name: string,
  raw: string | undefined,
  opts: BoundedIntOptions,
): BoundedIntResult {
  const min = opts.min ?? 1;
  if (raw === undefined || raw.trim() === '') {
    return { effective: opts.default, status: 'default' };
  }
  const n = parseInt(raw, 10);
  if (!Number.isFinite(n) || n < min) {
    const message = `${name || 'bounded int'}="${raw}" is not an integer >= ${min}; using default ${opts.default}`;
    if (name) coreLog('config', message);
    return { effective: opts.default, status: 'invalid', message };
  }
  if (opts.max !== undefined && n > opts.max) {
    const message = `${name || 'bounded int'}=${n} exceeds the maximum ${opts.max}; capped to ${opts.max}`;
    if (name) coreLog('config', message);
    return { effective: opts.max, status: 'capped', message };
  }
  return { effective: n, status: 'ok' };
}

// ---------------------------------------------------------------------------
// Unified tool-output spill threshold (parity: the reference toolResultStorage.ts)
// ---------------------------------------------------------------------------

/**
 * Built-in GLOBAL default ceiling (chars) for a tool result before it is spilled to
 * a file. Parity: the reference's `DEFAULT_MAX_RESULT_SIZE_CHARS` — the single default
 * against which each tool's own declared cap is clamped, so one tunable value governs
 * every tool that has no bespoke cap (web_fetch, PDF extraction, …). Distinct from the
 * per-tool {@link ProjectConfig.bashOutputMaxChars}/{@link ProjectConfig.taskOutputMaxChars}
 * knobs, which stay their own thing.
 */
export const DEFAULT_TOOL_OUTPUT_MAX_CHARS = 50_000;

/** Env override for the global tool-output cap (validated + bounded), mirroring the
 *  per-tool `TASK_MAX_OUTPUT_LENGTH` env knob. */
export const TOOL_OUTPUT_MAX_CHARS_ENV = 'AMI_TOOL_OUTPUT_MAX_CHARS';
