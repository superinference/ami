// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as path from 'path';
import { ToolContext } from '../types';
import { sessionEnvOverrides } from '../session-env-vars';
import { resolveTmpBase } from '../utils/shell';
import { coerceNumber } from '../utils/coerce';
import { validateBoundedIntEnvVar } from '../config';
import {
  PROXY_FANOUT_GROUPS,
  SAFE_PREFIX_PATTERNS,
  SAFE_PREFIX_RE,
  SENSITIVE_SUFFIX_PATTERNS,
  applyCaBundleFanout,
  applyProxyFanout,
  isExecutableOnPath,
  isSafeEnvVar,
} from './bash-build-bash-input-schema';
import { MIN_OUTPUT_LENGTH, MAX_OUTPUT_LENGTH, parseEnvMs } from './bash-strip-redundant-cd-prefix';

/** Test seam: forget the memoized python-shim decision. */
export function _resetPythonShimCache(): void { cachedPythonShimDir = undefined; }


/**
 * Enforced upper bound for the bash output cap (parity: the reference's
 * BASH_MAX_OUTPUT_UPPER_LIMIT). AMI keeps its deliberately generous 200k default
 * (a superset of the reference's 30k default) and makes that the enforced ceiling too, so
 * a mistaken or hostile `BASH_MAX_OUTPUT_LENGTH=99999999` cannot flow through and
 * exhaust the context (resource-exhaustion / DoS) — it is capped to this bound.
 */
export const BASH_MAX_OUTPUT_UPPER_LIMIT = MAX_OUTPUT_LENGTH;

/**
 * [functional parity] Resolve the effective bash output-character cap. Honors
 * BASH_MAX_OUTPUT_LENGTH (parity: the reference's BASH_MAX_OUTPUT_LENGTH tuning
 * knob — registered in env-protection's SAFE_ENV_VARS and merged by the config
 * layer). Routes through the canonical {@link validateBoundedIntEnvVar} so the knob
 * is bounded, not just defaulted: absent/invalid/below-MIN_OUTPUT_LENGTH falls back
 * to the 200k default, and a value above {@link BASH_MAX_OUTPUT_UPPER_LIMIT} is
 * capped (previously an absurd value flowed through verbatim — a DoS hole). One
 * implementation of "parse a bounded output limit", shared with the task cap.
 */
export function resolveBashMaxOutput(): number {
  // Routed through the canonical bounded-int helper so an absent/non-positive value
  // falls back to the default AND an out-of-range value is capped to
  // BASH_MAX_OUTPUT_UPPER_LIMIT (DoS/memory-exhaustion guard) instead of forcing the
  // tool to buffer gigabytes — parity with the reference's upper-limit cap (U208).
  // min:1 (not MIN_OUTPUT_LENGTH) so a small-but-positive value is accepted and then
  // clamped UP to the floor via Math.max — whereas 0 / negative / NaN are rejected as
  // invalid and fall back to the default. An over-large value is capped to the upper
  // limit; Math.max then re-asserts the floor (UPPER_LIMIT >= MIN_OUTPUT_LENGTH, so it
  // is a no-op for the cap path). One expression satisfies both the 1000-char floor
  // (bash-tool-parity) and the enforced upper bound (U208).
  const r = validateBoundedIntEnvVar('BASH_MAX_OUTPUT_LENGTH', process.env.BASH_MAX_OUTPUT_LENGTH, {
    default: MAX_OUTPUT_LENGTH,
    min: 1,
    max: BASH_MAX_OUTPUT_UPPER_LIMIT,
  });
  return Math.max(MIN_OUTPUT_LENGTH, r.effective);
}

/** Ceiling / default for a backgrounded (run_in_background) command's own timeout. */
const MAX_BG_TIMEOUT_MS = 2 * 60 * 60 * 1000;
const DEFAULT_BG_TIMEOUT_MS = 30 * 60 * 1000;

/**
 * Resolve a backgrounded command's timeout (ms). A positive per-call `timeout`
 * wins; otherwise the SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS env knob, then
 * the 30-minute default — all clamped to the 2-hour ceiling. The env knob is read
 * via {@link parseEnvMs}, which rejects NaN AND non-positive values (so
 * `=-5`/`=0`/`=abc` fall back to the default): the previous inline
 * `parseInt(raw,10)` idiom let a negative value through, yielding a nonsensical
 * negative timeout (and `=abc` → NaN → `Math.min(NaN, …)` → NaN). Parity: the reference's
 *  envValidation rejects `isNaN(parsed) || parsed <= 0`.
 */
export function resolveBackgroundTimeoutMs(inputTimeout: unknown): number {
  const coerced = coerceNumber(inputTimeout, 0);
  const requested = coerced > 0 ? coerced : undefined;
  const envMs = parseEnvMs('SUPERINFERENCE_BACKGROUND_COMMAND_TIMEOUT_MS', MAX_BG_TIMEOUT_MS);
  return Math.min(requested ?? envMs ?? DEFAULT_BG_TIMEOUT_MS, MAX_BG_TIMEOUT_MS);
}

export const SENSITIVE_ENV_SET = new Set([
  'AWS_ACCESS_KEY_ID', 'AWS_SECRET_ACCESS_KEY', 'AWS_SESSION_TOKEN',
  'AWS_SECURITY_TOKEN',
  'GITHUB_TOKEN', 'GH_TOKEN', 'GH_ENTERPRISE_TOKEN',
  'GITHUB_ENTERPRISE_TOKEN', 'GITHUB_APP_PRIVATE_KEY',
  'ANTHROPIC_API_KEY', 'ANTHROPIC_AUTH_TOKEN', 'OPENAI_API_KEY',
  'GOOGLE_APPLICATION_CREDENTIALS', 'GOOGLE_API_KEY',
  'AZURE_CLIENT_SECRET', 'AZURE_TENANT_ID',
  'DATABASE_URL', 'REDIS_URL',
  'NPM_TOKEN', 'NODE_AUTH_TOKEN',
  'YARN_NPM_AUTH_TOKEN', 'YARN_NPM_AUTH_IDENT',
  'COREPACK_NPM_TOKEN', 'COREPACK_NPM_PASSWORD', 'COREPACK_NPM_USERNAME',
  'BUN_CONFIG_TOKEN',
  'PYPI_TOKEN',
  'SSH_AUTH_SOCK', 'GIT_ASKPASS',
  // --- Credential-bearing vars whose "secret" word is NOT the last name
  //     segment, so the suffix patterns below cannot catch them. These mirror
  //     the GitHub-Actions subprocess scrub list: a prompt-injection attack in
  //     a bash command (e.g. `echo $ALL_INPUTS`) could otherwise exfiltrate
  //     these tokens. The parent AMI process keeps them (lazy SDK reads); only
  //     spawned child processes are scrubbed.
  'CLAUDE_CODE_OAUTH_TOKEN', 'ANTHROPIC_FOUNDRY_API_KEY',
  'ANTHROPIC_CUSTOM_HEADERS',
  // OTLP exporter headers — documented to carry Authorization=Bearer tokens for
  // monitoring backends; read in-process by the OTEL SDK, never needed by children.
  'OTEL_EXPORTER_OTLP_HEADERS', 'OTEL_EXPORTER_OTLP_LOGS_HEADERS',
  'OTEL_EXPORTER_OTLP_METRICS_HEADERS', 'OTEL_EXPORTER_OTLP_TRACES_HEADERS',
  // Cloud bearer creds whose token word is mid-name.
  'AWS_BEARER_TOKEN_BEDROCK', 'AZURE_CLIENT_CERTIFICATE_PATH',
  // GitHub Actions OIDC — minting an App installation token → repo takeover.
  'ACTIONS_ID_TOKEN_REQUEST_URL', 'ACTIONS_ID_TOKEN_REQUEST_TOKEN',
  // GitHub Actions artifact/cache API — cache poisoning → supply-chain pivot.
  'ACTIONS_RUNTIME_URL', 'ACTIONS_RUNTIME_TOKEN',
  // action-specific duplicates — ALL_INPUTS contains anthropic_api_key as JSON.
  'ALL_INPUTS', 'OVERRIDE_GITHUB_TOKEN', 'DEFAULT_WORKFLOW_TOKEN', 'SSH_SIGNING_KEY',
]);

// NOTE: distinct from the exported env-access-guard `isSensitiveEnvVar` (which is a coarse
// substring gate for whether a plugin may READ an env value). THIS policy decides what to
// STRIP from a spawned subprocess's env (exact set + safe-var exclusions + suffix patterns)
// — a different threat model, hence a different name (audit #21: not a duplicate, renamed to
// end the same-name collision).
function isSubprocessSensitiveEnvVar(key: string): boolean {
  // GitHub Actions auto-creates INPUT_<NAME> duplicates of `with:` inputs
  // (e.g. INPUT_ANTHROPIC_API_KEY, INPUT_ALL_INPUTS), duplicating the same
  // secrets under a prefixed name — scrub those exactly as their base var.
  const input = /^INPUT_(.+)$/i.exec(key);
  if (input && isSubprocessSensitiveEnvVar(input[1])) return true;
  if (SENSITIVE_ENV_SET.has(key)) return true;
  if (isSafeEnvVar(key)) return false;
  return SENSITIVE_SUFFIX_PATTERNS.some(p => p.test(key));
}

export function sanitizeEnvForSubprocess(env: Record<string, string | undefined>): Record<string, string | undefined> {
  const out: Record<string, string | undefined> = {};
  for (const key of Object.keys(env)) {
    if (!isSubprocessSensitiveEnvVar(key)) {
      out[key] = env[key];
    }
  }
  return out;
}

/**
 * Read-only introspection view of the subprocess-env ISOLATION policy applied to
 * every child process spawned by the `bash` tool — i.e. what overriding/stripping
 * AMI injects into spawned shells. Pure (reads the static policy only; no spawn).
 *
 * Parity note: the reference exposes isolation-state getters (e.g. `tmuxSocket.ts`'s
 * `getClaudeTmuxEnv()` / `isSocketInitialized()`) so a caller can inspect what env
 * a child inherits. AMI's isolation is credential-stripping rather than a socket,
 * so this surfaces THAT policy — the exact secret names scrubbed, the suffix
 * patterns, the safe-var exclusions, the INPUT_<NAME> duplicate handling, and the
 * fact that explicit per-session `/env NAME=VALUE` overrides are merged back in —
 * making "what does AMI change about a spawned bash's environment?" answerable via
 * `ami --introspect` without reading source (introspection-on-every-change rule).
 */
export function describeSubprocessEnvIsolation(): {
  /** Exact credential-bearing var names stripped from a spawned child's env. */
  strippedExact: string[];
  /** Suffix regexes (source form) that also mark a var as sensitive → stripped. */
  strippedSuffixPatterns: string[];
  /** Benign vars force-KEPT even if a pattern would otherwise strip them. */
  safeVarPatterns: string[];
  /** `INPUT_<NAME>` (GitHub-Actions) duplicates are scrubbed as their base name. */
  scrubsInputPrefixDuplicates: boolean;
  /** Explicit `/env NAME=VALUE` overrides are merged into the spawned env. */
  sessionEnvOverridesApplied: boolean;
  /** `NODE_EXTRA_CA_CERTS` is fanned out to the per-runtime trust-store vars. */
  caBundleFanoutVars: string[];
  /** Proxy var groups fanned across upper/lower case so all tools share one relay. */
  proxyFanoutVars: string[];
  note: string;
} {
  return {
    strippedExact: [...SENSITIVE_ENV_SET].sort(),
    strippedSuffixPatterns: SENSITIVE_SUFFIX_PATTERNS.map(p => p.source),
    safeVarPatterns: [SAFE_PREFIX_RE.source, ...SAFE_PREFIX_PATTERNS.map(p => p.source)],
    scrubsInputPrefixDuplicates: true,
    sessionEnvOverridesApplied: true,
    caBundleFanoutVars: ['SSL_CERT_FILE', 'REQUESTS_CA_BUNDLE', 'CURL_CA_BUNDLE'],
    proxyFanoutVars: PROXY_FANOUT_GROUPS.flatMap(g => [...g]),
    note: 'the parent AMI process KEEPS these vars (lazy SDK reads); only spawned bash children have them stripped. Explicit /env overrides are then merged in. A single NODE_EXTRA_CA_CERTS / proxy var is fanned out so curl/python/gh share one trust store and relay.',
  };
}

// Cache the resolved shim dir for the process (undefined = not yet computed, null = not applicable).
let cachedPythonShimDir: string | null | undefined;
/**
 * Many modern distros ship only `python3` (no `python` symlink), so an agent that runs
 * `python foo.py` hits `bash: python: command not found` and the task fails unverified (ui#25).
 * When — and only when — `python` is absent but `python3` is present, materialize a tiny
 * `python` → `python3` shim in a private 0700 temp dir (random name, owned by us, so it is NOT
 * an attacker-plantable PATH-injection vector) and return its path to prepend to PATH. Returns
 * null when a real `python` exists, when there is no `python3` to delegate to, on Windows, or on
 * any fs error. Memoized per process. `pathValue`/`make` are injectable for tests.
 *
 * The shim directory is created under {@link resolveTmpBase} (which honors
 * `AMI_TMPDIR`/`CLAUDE_CODE_TMPDIR`), NOT the raw `os.tmpdir()`. Under a restrictive
 * sandbox the global tmpdir is not writable — only the sandbox-pinned tmp dir is —
 * so routing the aux-file write through the same base the sandbox exports keeps the
 * shim materializable instead of failing on an un-writable `/tmp` (parity: the reference's
 * PowerShell provider sandbox-tmpdir fallback for provider aux files).
 */
export function ensurePythonShimDir(pathValue: string | undefined = process.env.PATH, make = true): string | null {
  if (cachedPythonShimDir !== undefined) return cachedPythonShimDir;
  if (process.platform === 'win32' ||
      isExecutableOnPath('python', pathValue) ||
      !isExecutableOnPath('python3', pathValue)) {
    cachedPythonShimDir = null;
    return null;
  }
  try {
    const tmpBase = resolveTmpBase();
    const dir = make ? fs.mkdtempSync(path.join(tmpBase, 'ami-pyshim-')) : path.join(tmpBase, 'ami-pyshim');
    if (make) {
      const shim = path.join(dir, 'python');
      fs.writeFileSync(shim, '#!/bin/sh\nexec python3 "$@"\n', { mode: 0o755 });
      fs.chmodSync(shim, 0o755); // writeFileSync mode is subject to umask; force exec bits
    }
    cachedPythonShimDir = dir;
  } catch {
    cachedPythonShimDir = null;
  }
  return cachedPythonShimDir;
}

function scrubEnv(extra?: Record<string, string>): NodeJS.ProcessEnv {
  const env = sanitizeEnvForSubprocess({ ...process.env }) as NodeJS.ProcessEnv;
  applyCaBundleFanout(env);
  applyProxyFanout(env);
  env.GIT_EDITOR = 'false';
  env.GIT_PAGER = 'cat';
  env.EDITOR = 'false';
  env.VISUAL = 'false';
  env.PAGER = 'cat';
  env.DEBIAN_FRONTEND = 'noninteractive';
  env.GIT_TERMINAL_PROMPT = '0';
  env.AI_AGENT = 'superinference';
  env.PIP_PROGRESS_BAR = 'off';
  env.TQDM_DISABLE = '1';
  env.PYTHONDONTWRITEBYTECODE = '1';
  env.MANPAGER = 'cat';
  delete env.FORCE_COLOR;
  env.NO_COLOR = '1';
  // python → python3 shim: prepend a private shim dir so `python foo.py` works on python3-only
  // hosts instead of failing with "command not found" (issue #25). No-op when a real `python`
  // already exists (shim dir is null).
  const shimDir = ensurePythonShimDir(env.PATH);
  // A shim exists only when python3 was found on env.PATH, so PATH is non-empty here.
  if (shimDir) env.PATH = shimDir + path.delimiter + env.PATH;
  // Active-skill env (e.g. CLAUDE_SKILL_DIR / CLAUDE_PLUGIN_ROOT) so imported the reference skills
  // that shell out via $CLAUDE_SKILL_DIR work (issue #22). Applied last; never stripped.
  if (extra) for (const [k, v] of Object.entries(extra)) env[k] = v;
  // Imported-skill helper resolution (issue #33): when a skill is active, PREPEND its
  // `scripts/` dir and the skill dir to PATH — mirroring the python-shim prepend above and
  // honoring issue #33's suggested fix ("put $CLAUDE_SKILL_DIR / the skill's scripts/ dir on
  // PATH"). Imported the reference skills frequently ship a helper under `<skillDir>/scripts/`;
  // without this, invoking it by BARE name (e.g. `impeccable`) from a cwd that is NOT the
  // skill dir failed with "command not found" (the agent's cwd is usually a scratch/project
  // dir). PATH is composed FROM the already-scrubbed base (never REPLACED — putting PATH in
  // skillEnv itself would clobber the base + python shim), so the skill dirs take precedence
  // for bare-name lookups while every system binary still resolves. Set CLAUDE_SKILL_DIR
  // (not SKILL_DIR, which is the same value) is the trigger. REGRESSION LOCK: if a skill is
  // active and `<skillDir>/scripts` is NOT on PATH, imported-skill helpers break again.
  // AMI_SKILL_DIR is the canonical var AMI exports; CLAUDE_SKILL_DIR is the compat alias
  // for imported the reference skills (both point at the same dir).
  const activeSkillDir = extra?.AMI_SKILL_DIR ?? extra?.CLAUDE_SKILL_DIR;
  if (activeSkillDir) {
    const skillPathEntries = [path.join(activeSkillDir, 'scripts'), activeSkillDir].join(path.delimiter);
    env.PATH = env.PATH ? skillPathEntries + path.delimiter + env.PATH : skillPathEntries;
  }
  return env;
}

/**
 * Build the subprocess env for a bash spawn: the scrubbed base env plus the
 * active skill's env AND any session-scoped env vars the user set via `/env`.
 * User-set session vars are merged first and the framework skill env
 * (CLAUDE_SKILL_DIR / CLAUDE_PLUGIN_ROOT) applied last so an operator cannot
 * accidentally clobber the skill wiring. Parity: the reference's shell provider
 * merges `getSessionEnvVars()` into `getEnvironmentOverrides()` for every
 * spawned command (the REPL process itself is never mutated). The lookup is
 * session-scoped via `context.sessionId`.
 */
export function buildSubprocessEnv(context: ToolContext): NodeJS.ProcessEnv {
  const overrides = sessionEnvOverrides(context.sessionId);
  const extra = Object.keys(overrides).length > 0
    ? { ...overrides, ...(context.skillEnv ?? {}) }
    : context.skillEnv;
  return scrubEnv(extra);
}