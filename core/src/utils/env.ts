/**
 * Environment-variable utilities: numeric/boolean coercion, `.env` file parsing
 * and loading, and env-var waterfall resolution.
 *
 * These are intentionally dependency-free and side-effect-free (except the thin
 * {@link loadDotenv} filesystem wrapper, and an OPTIONAL injected `log` callback
 * on {@link validateBoundedEnvInt}/{@link collectEnvLimitDiagnostics} — no logger
 * is imported here), so they are safe to import from any layer. Credential
 * redaction lives in `credential-guard` and tool-argument boolean coercion lives
 * in `utils/coerce`; this module does NOT duplicate them.
 */

import 'node:os';
import { ENV_INT_STATUS, coerceEnvInt } from './env-is-wsl';
export { ENV_INT_STATUS, isWSL, parseEnvInt } from './env-is-wsl';
export type { EnvIntBounds } from './env-is-wsl';
export type EnvIntStatus = (typeof ENV_INT_STATUS)[number];

/**
 * Structured result of validating a bounded integer env var: the value actually
 * used (`effective`), its `status`, and a human-readable `message` whenever the
 * raw value was rejected or clamped (so a caller can surface the misconfiguration
 * instead of silently discarding it).
 */
export interface BoundedEnvIntResult {
  effective: number;
  status: EnvIntStatus;
  message?: string;
}

/**
 * Validate a numeric env override against a lower bound and an upper cap, telling
 * the caller WHAT happened so a mistyped or over-limit value is surfaced rather
 * than silently swallowed:
 *
 * - unset/empty            → `{ effective: defaultValue, status: 'valid' }`
 * - non-numeric or `< min` → `status: 'invalid'`, `effective` is the default
 * - `> upperLimit`         → `status: 'capped'`,  `effective` is `upperLimit`
 * - otherwise              → `status: 'valid'`,   `effective` is the parsed value
 *
 * `min` defaults to `1` (the common "must be positive" case); pass `min: 0` where
 * zero is legitimately meaningful (e.g. a depth/concurrency "unlimited" sentinel).
 * Unlike {@link parseEnvInt} with bounds (which rejects an over-cap value back to
 * the default), this CLAMPS an over-cap value to `upperLimit` and reports it.
 *
 * Pass `log` to emit the diagnostic `message` whenever the value is rejected
 * (`invalid`) or clamped (`capped`) — parity with the reference's
 * `validateBoundedIntEnvVar`, which calls `logForDebugging` on those paths so a
 * misconfigured override surfaces to the debug log, not only to the return value.
 * The callback is injected (rather than importing a logger here) so this module
 * stays dependency-free; the real consumer wires the core debug logger.
 */
export function validateBoundedEnvInt(
  name: string,
  value: string | undefined,
  defaultValue: number,
  upperLimit: number,
  options: { min?: number; log?: (line: string) => void } = {},
): BoundedEnvIntResult {
  if (value === undefined || value === '') {
    return { effective: defaultValue, status: 'valid' };
  }
  const min = options.min ?? 1;
  const n = coerceEnvInt(value);
  if (n === null || n < min) {
    const result: BoundedEnvIntResult = {
      effective: defaultValue,
      status: 'invalid',
      message: `${name}: invalid value "${value}" (using default ${defaultValue})`,
    };
    options.log?.(result.message!);
    return result;
  }
  if (n > upperLimit) {
    const result: BoundedEnvIntResult = {
      effective: upperLimit,
      status: 'capped',
      message: `${name}: capped from ${n} to ${upperLimit}`,
    };
    options.log?.(result.message!);
    return result;
  }
  return { effective: n, status: 'valid' };
}

/** A numeric env var paired with its default + recommended bounds, for diagnostics. */
export interface EnvLimitSpec {
  name: string;
  defaultValue: number;
  upperLimit: number;
  /** Inclusive lower bound; defaults to 1 (must be positive). */
  min?: number;
}

/** A non-valid env-limit finding produced by {@link collectEnvLimitDiagnostics}. */
export interface EnvLimitDiagnostic extends BoundedEnvIntResult {
  name: string;
  message: string;
}

/**
 * Canonical catalog of AMI's numeric env overrides and their recommended bounds.
 * Consumed by the `/doctor` "env-limits" check so a misconfigured concurrency,
 * timeout, or subagent limit is reported to the user. Advisory: it flags values
 * outside the recommended range even where the consuming call site does not hard
 * enforce the bound.
 */
export const AMI_ENV_INT_LIMITS: readonly EnvLimitSpec[] = [
  { name: 'SUPERINFERENCE_MAX_TOOL_CONCURRENCY', defaultValue: 10, upperLimit: 1000, min: 1 },
  { name: 'SUPERINFERENCE_PARALLEL_TOOL_TIMEOUT', defaultValue: 120_000, upperLimit: 3_600_000, min: 1 },
  { name: 'SUPERINFERENCE_SEQUENTIAL_TOOL_TIMEOUT', defaultValue: 600_000, upperLimit: 3_600_000, min: 1 },
  { name: 'CLAUDE_CODE_MAX_CONCURRENT_SUBAGENTS', defaultValue: 20, upperLimit: 1000, min: 1 },
  { name: 'CLAUDE_CODE_MAX_SUBAGENTS_PER_SESSION', defaultValue: 200, upperLimit: 100_000, min: 1 },
  { name: 'CLAUDE_CODE_MAX_SUBAGENT_SPAWN_DEPTH', defaultValue: 0, upperLimit: 100, min: 0 },
  // Output-length caps (parity: the reference's Doctor env-validation surface,
  // Doctor.tsx L142-161 — BASH_MAX_OUTPUT_LENGTH / TASK_MAX_OUTPUT_LENGTH). These
  // are the knobs the bash/task tools already clamp at their enforcing call sites
  // (resolveBashMaxOutput → BASH_MAX_OUTPUT_UPPER_LIMIT; resolveTaskMaxChars →
  // TASK_MAX_OUTPUT_UPPER_LIMIT, default DEFAULT_TASK_MAX_CHARS); surfacing them
  // here so a misconfigured output cap is REPORTED by /doctor, not only silently
  // clamped. Bounds kept in lock-step with those constants by a drift test.
  { name: 'BASH_MAX_OUTPUT_LENGTH', defaultValue: 200_000, upperLimit: 200_000, min: 1 },
  { name: 'TASK_MAX_OUTPUT_LENGTH', defaultValue: 32_000, upperLimit: 160_000, min: 1 },
];

/**
 * Run {@link validateBoundedEnvInt} over a list of specs and return only the
 * entries that are `invalid` or `capped` (each with a message). An empty result
 * means every numeric override is within range. Defaults to the live process env
 * and the {@link AMI_ENV_INT_LIMITS} catalog.
 *
 * Pass `options.log` to also emit each non-valid finding's message to the debug
 * logger (parity with the reference's per-validation `logForDebugging` call); the
 * callback is injected so this module stays dependency-free.
 */
export function collectEnvLimitDiagnostics(
  specs: readonly EnvLimitSpec[] = AMI_ENV_INT_LIMITS,
  env: Record<string, string | undefined> = process.env,
  options: { log?: (line: string) => void } = {},
): EnvLimitDiagnostic[] {
  const out: EnvLimitDiagnostic[] = [];
  for (const spec of specs) {
    const r = validateBoundedEnvInt(spec.name, env[spec.name], spec.defaultValue, spec.upperLimit, {
      min: spec.min,
      log: options.log,
    });
    if (r.status !== 'valid' && r.message) {
      out.push({ name: spec.name, effective: r.effective, status: r.status, message: r.message });
    }
  }
  return out;
}

/**
 * Parse an environment variable as a floating-point number, accepting the same
 * digit-separator and scientific-notation forms as {@link parseEnvInt} but
 * WITHOUT truncation. Returns the fallback for undefined/empty/non-finite input.
 */
export function parseEnvFloat(envVar: string | undefined, fallback: number): number {
  if (!envVar) return fallback;
  const cleaned = envVar.replace(/_/g, '').trim();
  if (cleaned === '') return fallback;
  const n = Number(cleaned);
  if (!Number.isFinite(n)) return fallback;
  return n;
}

/**
 * The one env-bool vocabulary. Every env-bool reader in AMI (isEnvTruthy, parseEnvFlag,
 * parseEnvBool, isEnvDefinedFalsy) uses these words, so a knob set to `disabled` is off
 * everywhere and `enabled` is on everywhere.
 */
const ENV_TRUE = new Set(['1', 'true', 'yes', 'on', 'y', 't', 'enable', 'enabled']);
const ENV_FALSE = new Set(['0', 'false', 'no', 'off', 'n', 'f', 'disable', 'disabled', '']);

/** Is this knob on? Set and not an off word (`0`, `false`, `no`, `off`, `n`, `f`,
 *  `disable`, `disabled`) and not empty. Any other value counts as on. */
export function isEnvTruthy(v: string | undefined): boolean {
  return v !== undefined && !ENV_FALSE.has(v.trim().toLowerCase());
}

/** Three-state: `true` for an on word, `false` for an off word, `undefined` when unset,
 *  empty or unrecognized, so a caller's `??` chain falls through. */
export function parseEnvFlag(raw: string | undefined): boolean | undefined {
  if (raw === undefined) return undefined;
  const v = raw.trim().toLowerCase();
  if (v === '') return undefined;
  if (ENV_TRUE.has(v)) return true;
  if (ENV_FALSE.has(v)) return false;
  return undefined;
}

/**
 * Parse an environment variable as a boolean using the conventional set of
 * truthy/falsy spellings (case- and whitespace-insensitive):
 *
 * - true:  `1`, `true`, `yes`, `on`, `y`, `t`, `enable`, `enabled`
 * - false: `0`, `false`, `no`, `off`, `n`, `f`, `disable`, `disabled`, `""`
 *
 * Unrecognised values (and `undefined`) return the fallback. This is distinct
 * from `utils/coerce`'s `coerceBool`, which is for JSON tool-call arguments and
 * only accepts the literal string `"true"`.
 */
export function parseEnvBool(envVar: string | undefined, fallback = false): boolean {
  if (envVar === undefined) return fallback;
  const v = envVar.trim().toLowerCase();
  if (ENV_TRUE.has(v)) return true;
  if (ENV_FALSE.has(v)) return false;
  return fallback;
}

/**
 * The explicit opt-out words for {@link isEnvDefinedFalsy}: the off words without the
 * empty string. A variable set to `""` reads as *unset*, not as an explicit disable, so
 * a default-ON knob stays on.
 */
const ENV_DEFINED_FALSY = new Set([...ENV_FALSE].filter((w) => w !== ''));

/**
 * Three-state env-flag check: `true` ONLY when a variable is *explicitly set to a
 * off word* (`0`/`false`/`no`/`off`/`n`/`f`/`disable`/`disabled`, case- and
 * whitespace-insensitive), and
 * `false` for everything else — including unset (`undefined`), an empty string,
 * and arbitrary non-falsy text. This is the distinction a plain truthy check
 * cannot express: it lets a caller tell "the user turned this OFF" apart from "the
 * user did not set it", so a default-ON capability only flips off on an explicit
 * opt-out. A `boolean` is accepted for already-coerced config values: `false` →
 * defined-falsy.
 *
 * Canonical home for the helper every layer shares (the MCP IDE auto-connect
 * override, the CLI update-check / syntax-highlight / personality opt-outs) — a
 * single definition instead of a per-site re-derivation — the hard-opt-out companion
 * to {@link isEnvTruthy}.
 */
export function isEnvDefinedFalsy(value: string | boolean | undefined): boolean {
  if (value === undefined) return false;
  if (typeof value === 'boolean') return !value;
  return ENV_DEFINED_FALSY.has(value.trim().toLowerCase());
}

export interface DotenvParseOptions {
  /** Expand `${VAR}` / `$VAR` / `${VAR:-default}` references. Default `true`. */
  expand?: boolean;
  /**
   * Extra variables consulted first during expansion, before `process.env` and
   * the values parsed so far from the same source.
   */
  env?: Record<string, string | undefined>;
}

export interface LoadDotenvOptions extends DotenvParseOptions {
  /** Apply parsed values to `process.env`. Default `false` (parse only). */
  apply?: boolean;
  /** When applying, overwrite variables already present. Default `false`. */
  override?: boolean;
}

