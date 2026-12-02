import { isEnvTruthy } from '../privacy-level';
import type { ToolRegistryGuardOptions } from './tool-registry-guard';

/**
 * PARITY (additive): centralized capability gates for conditional tool
 * registration. Mirrors the reference's feature-flag pattern — `tasks.ts`
 * conditionally registers task types behind `feature('WORKFLOW_SCRIPTS')` /
 * `feature('MONITOR_TOOL')`, `agentSwarmsEnabled.ts` exposes a single
 * `isAgentSwarmsEnabled()` gate checked everywhere teammates are referenced,
 * and `useLspInitializationNotification.tsx` only activates the LSP subsystem
 * "when ENABLE_LSP_TOOL is set".
 *
 * AMI keeps these subsystems ON by default (they are shipped, loved
 * differentiators — never dropped to match a reference's default-off), while
 * adding a single source-of-truth toggle so an operator can disable a whole
 * subsystem uniformly from ONE place instead of passing `--deny` per tool name.
 * This is purely additive: the default preserves AMI's always-on behavior.
 */

/**
 * Parse a default-ON capability env flag. Unset or empty → enabled; an explicit
 * falsey token ('0'/'false'/'no'/'off') → disabled; any other value → enabled.
 * Reuses {@link isEnvTruthy} for the canonical falsey-token vocabulary so the
 * off-switch spelling matches every other AMI env flag.
 */
export function capabilityEnabled(raw: string | undefined): boolean {
  if (raw === undefined || raw.trim() === '') return true;
  return isEnvTruthy(raw);
}

/** Env-var prefixes for a generic feature flag, most-specific (AMI-native) first,
 *  then the Claude Code-compatible alias — same dual-name convention as the
 *  DISABLE_NONESSENTIAL_TRAFFIC / DISABLE_BACKGROUND_TASKS pairs. */
const FEATURE_FLAG_ENV_PREFIXES = ['SUPERINFERENCE', 'CLAUDE_CODE'] as const;

/**
 * Build the generic feature-flag env-var name for a capability. Parity: the reference
 * Code's `feature(<NAME>)` reads a `CLAUDE_CODE_FEATURE_<NAME>` override; AMI
 * accepts its own `SUPERINFERENCE_FEATURE_<NAME>` spelling first. The NAME is
 * upper-cased and every non-alphanumeric run is collapsed to a single `_`
 * (leading/trailing separators trimmed), so `workflow-scripts`,
 * `workflow_scripts` and `WORKFLOW_SCRIPTS` all resolve to the same flag.
 */
export function featureFlagEnvName(
  name: string,
  prefix: (typeof FEATURE_FLAG_ENV_PREFIXES)[number] = 'SUPERINFERENCE',
): string {
  const norm = name
    .trim()
    .toUpperCase()
    .replace(/[^A-Z0-9]+/g, '_')
    .replace(/^_+|_+$/g, '');
  return `${prefix}_FEATURE_${norm}`;
}

/**
 * Generic named-capability gate (parity: the reference's `feature()` + its
 * `features` map). The ONE reader of the previously-inert
 * `ProjectConfig.features` map: `applyConfigFeatureFlags` (config.ts) bridges the
 * persisted map onto the `SUPERINFERENCE_FEATURE_<NAME>` env at startup, so this
 * stays a pure env reader — no `config` threading through every tool
 * `isEnabled()` closure — while the config knob still takes effect.
 *
 * Resolution (first decisive signal wins): the AMI-native env override
 * `SUPERINFERENCE_FEATURE_<NAME>`, then the Claude-compatible
 * `CLAUDE_CODE_FEATURE_<NAME>` alias, then `defaultEnabled`. A set, non-empty env
 * value decides via {@link isEnvTruthy} (`0`/`false`/`no`/`off` disable, any
 * other value enables).
 */
export function isFeatureEnabled(
  name: string,
  env: NodeJS.ProcessEnv = process.env,
  defaultEnabled = true,
): boolean {
  for (const prefix of FEATURE_FLAG_ENV_PREFIXES) {
    const raw = env[featureFlagEnvName(name, prefix)];
    if (raw !== undefined && raw.trim() !== '') return isEnvTruthy(raw);
  }
  return defaultEnabled;
}

/**
 * Resolve a default-ON subsystem gate that has BOTH a dedicated env switch and a
 * generic feature-flag name. The dedicated env var (the most specific operator
 * signal) wins when set and non-empty; otherwise the generic
 * {@link isFeatureEnabled} flag decides (so the `config.features` map can gate the
 * subsystem), defaulting ON to preserve AMI's always-on behavior.
 */
export function subsystemEnabled(
  dedicated: string | undefined,
  featureName: string,
  env: NodeJS.ProcessEnv = process.env,
): boolean {
  if (dedicated !== undefined && dedicated.trim() !== '') return isEnvTruthy(dedicated);
  return isFeatureEnabled(featureName, env, true);
}

/** Canonical feature-flag names for the default-ON subsystem gates (parity with
 *  the reference's `feature('WORKFLOW_SCRIPTS')`-style task-registry gating). */
export const WORKFLOW_SCRIPTS_FEATURE = 'WORKFLOW_SCRIPTS';
export const CRON_FEATURE = 'CRON';
export const AGENT_TEAMS_FEATURE = 'AGENT_TEAMS';
export const LSP_FEATURE = 'LSP';

/** Env var that toggles the multi-agent teammate subsystem (default ON). */
export const AGENT_TEAMS_ENV = 'AMI_AGENT_TEAMS';
/** CLI flag that force-enables the teammate subsystem (mirrors the reference's `--agent-teams`). */
export const AGENT_TEAMS_ON_FLAG = '--agent-teams';
/** CLI flag that force-disables the teammate subsystem. */
export const AGENT_TEAMS_OFF_FLAG = '--no-agent-teams';

/**
 * Single runtime gate for the multi-agent teammate subsystem (`task`,
 * `team_create`, `team_delete`, `send_message`). The one place to check whether
 * teammates are enabled, so prompt/tool-registration/UI stay consistent.
 *
 * Resolution order (first match wins): `--no-agent-teams` → off,
 * `--agent-teams` → on, then {@link AGENT_TEAMS_ENV}, then the generic
 * `AGENT_TEAMS` feature flag (from `config.features`). Default ON.
 */
export function isTeammatesEnabled(
  env: NodeJS.ProcessEnv = process.env,
  argv: readonly string[] = process.argv,
): boolean {
  if (argv.includes(AGENT_TEAMS_OFF_FLAG)) return false;
  if (argv.includes(AGENT_TEAMS_ON_FLAG)) return true;
  return subsystemEnabled(env[AGENT_TEAMS_ENV], AGENT_TEAMS_FEATURE, env);
}

/** Env var that toggles the LSP tool subsystem (default ON). */
export const LSP_ENV = 'AMI_LSP';

/**
 * Gate for the LSP tools (`diagnostics`, `find_references`, `lsp`). Parity with
 * the reference's ENABLE_LSP_TOOL knob, but default ON (AMI ships LSP always-on) with
 * {@link LSP_ENV} as the disable switch, with the generic `LSP` feature flag
 * (from `config.features`) as a fallback.
 */
export function isLspEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return subsystemEnabled(env[LSP_ENV], LSP_FEATURE, env);
}

/**
 * Env vars that disable background-task execution (default: ENABLED). When either
 * is truthy the bash tool (a) omits `run_in_background` from the model-facing input
 * schema, (b) drops the background guidance sentence from its description, and
 * (c) forces a `run_in_background: true` request to run in the foreground. Lets an
 * operator in a locked-down environment turn the capability fully off from one
 * place. Parity: the reference's `CLAUDE_CODE_DISABLE_BACKGROUND_TASKS` (read via
 * `isEnvTruthy`), whose spelling is accepted alongside the AMI-native name — same
 * dual-name convention analytics.ts uses for the DISABLE_NONESSENTIAL_TRAFFIC pair.
 */
export const DISABLE_BACKGROUND_TASKS_ENV = 'AMI_DISABLE_BACKGROUND_TASKS';
/** Claude Code-compatible spelling accepted alongside {@link DISABLE_BACKGROUND_TASKS_ENV}. */
export const DISABLE_BACKGROUND_TASKS_ENV_COMPAT = 'CLAUDE_CODE_DISABLE_BACKGROUND_TASKS';

/**
 * True when background tasks are disabled by {@link DISABLE_BACKGROUND_TASKS_ENV}
 * (or its Claude-compatible alias). This is a disable switch — default OFF means
 * background tasks stay ENABLED (AMI's always-on default), so it uses truthy
 * detection rather than {@link capabilityEnabled}'s default-ON semantics.
 */
export function isBackgroundTasksDisabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return isEnvTruthy(env[DISABLE_BACKGROUND_TASKS_ENV]) || isEnvTruthy(env[DISABLE_BACKGROUND_TASKS_ENV_COMPAT]);
}

/**
 * Env var that disables the git/commit guidance in the bash tool description
 * (default: ENABLED — the git sentence is shown). When truthy, the bash tool
 * drops the "Git: `git commit` via bash is blocked … never commit unless
 * explicitly asked" sentence from its model-facing description. Parity: the reference
 * Code's `shouldIncludeGitInstructions()` / `getCommitAndPRInstructions()` gate
 * (prompt.ts), which omits the git/commit-PR section for deployments that steer
 * the model away from git entirely. This is a disable switch, so it uses truthy
 * detection rather than {@link capabilityEnabled}'s default-ON semantics.
 */
export const DISABLE_GIT_INSTRUCTIONS_ENV = 'AMI_DISABLE_GIT_INSTRUCTIONS';

/**
 * True when the bash git/commit guidance is disabled by
 * {@link DISABLE_GIT_INSTRUCTIONS_ENV}. Default OFF → git guidance stays in the
 * description.
 */
export function isGitInstructionsDisabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return isEnvTruthy(env[DISABLE_GIT_INSTRUCTIONS_ENV]);
}

/**
 * Env var that globally disables the lightweight host (unshare) auto-sandbox
 * (default: ENABLED — the auto-wrap stays on). When truthy the bash tool never
 * wraps a command with the unshare backend in the non-container branch, even
 * when a SANDBOX_TRIGGER_PATTERN matches. Parity: the reference's
 * `SandboxManager.isSandboxingEnabled()` — a single off-switch for all
 * auto-sandboxing. Container mode (`sandbox.mode === 'container'`) is governed
 * separately and is NOT affected. Per-call `SandboxPolicy.enabled === false`
 * provides the same off-switch scoped to one engine config.
 */
export const DISABLE_HOST_SANDBOX_ENV = 'AMI_DISABLE_SANDBOX';

/**
 * True when the lightweight host sandbox is disabled by
 * {@link DISABLE_HOST_SANDBOX_ENV}. Default OFF → the host auto-sandbox stays on.
 */
export function isHostSandboxDisabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return isEnvTruthy(env[DISABLE_HOST_SANDBOX_ENV]);
}

/**
 * Env var that forbids the `dangerouslyDisableSandbox` escape hatch entirely
 * (default: ALLOWED — the parameter is advertised and honored). When truthy the
 * bash tool (a) omits `dangerouslyDisableSandbox` from the model-facing input
 * schema and (b) ignores it at runtime, so a model can never run a command
 * outside the sandbox. Parity: the reference's
 * `SandboxManager.areUnsandboxedCommandsAllowed()` policy knob, whose prompt
 * states 'the `dangerouslyDisableSandbox` parameter is disabled by policy'. This
 * is the env-level analogue of the per-config
 * `SandboxPolicy.allowUnsandboxedCommands === false` runtime gate — either one
 * locks out the override.
 */
export const DISABLE_SANDBOX_ESCAPE_ENV = 'AMI_DISABLE_SANDBOX_ESCAPE';

/**
 * True when the `dangerouslyDisableSandbox` escape hatch is forbidden by
 * {@link DISABLE_SANDBOX_ESCAPE_ENV}. Default OFF → the override is available.
 */
export function isSandboxEscapeDisabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return isEnvTruthy(env[DISABLE_SANDBOX_ESCAPE_ENV]);
}

/**
 * Env var that switches the host auto-sandbox from AMI's narrow trigger-pattern
 * allowlist to the reference's DEFAULT-DENY coverage model (default: OFF — the
 * trigger allowlist is used). When truthy, {@link shouldUseSandbox} sandboxes
 * EVERY command that is not explicitly exempt, instead of only the ~11 hardcoded
 * trigger patterns (curl/wget/interpreters/eval/…). This closes the structural
 * coverage hole where a compiled/local binary (`./evil`), `nc`, `ssh`, `scp`,
 * `rsync`, `dd`, `socat`, a path-invoked shell script, or a bare `> /etc/…`
 * redirection runs with NO sandbox because it matches no trigger. Parity: the reference
 * Code's `shouldUseSandbox()` (tools/BashTool/shouldUseSandbox.ts), which returns
 * `true` for all commands once sandboxing is enabled and `false` only for
 * excluded commands. Disable switch semantics (default OFF → trigger allowlist),
 * so it uses truthy detection rather than {@link capabilityEnabled}.
 */
export const SANDBOX_DEFAULT_DENY_ENV = 'AMI_SANDBOX_DEFAULT_DENY';

/**
 * True when the host auto-sandbox should cover every non-exempt command
 * (default-deny) rather than only the hardcoded trigger patterns, per
 * {@link SANDBOX_DEFAULT_DENY_ENV}. Default OFF → AMI's trigger allowlist is used.
 */
export function isSandboxDefaultDeny(env: NodeJS.ProcessEnv = process.env): boolean {
  return isEnvTruthy(env[SANDBOX_DEFAULT_DENY_ENV]);
}

/** Env var that toggles the workflow-scripts tool (default ON). */
export const WORKFLOW_SCRIPTS_ENV = 'AMI_WORKFLOW_SCRIPTS';

/**
 * Gate for the `workflow` tool. Parity with the reference's `feature('WORKFLOW_SCRIPTS')`
 * conditional task registration, so the capability can be flipped off from one
 * place without removing code. The dedicated {@link WORKFLOW_SCRIPTS_ENV} wins;
 * otherwise the generic `WORKFLOW_SCRIPTS` feature flag (from `config.features`)
 * decides. Default ON.
 */
export function isWorkflowScriptsEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return subsystemEnabled(env[WORKFLOW_SCRIPTS_ENV], WORKFLOW_SCRIPTS_FEATURE, env);
}

/** Env var that toggles the cron / scheduled-prompt subsystem (default ON). */
export const CRON_ENV = 'AMI_CRON';

/**
 * Gate for the cron / scheduling tools (`cron_create`, `cron_delete`,
 * `cron_list`, `schedule_wakeup`). Parity with the reference's `isKairosCronEnabled()`
 * feature-flag check on its ScheduleCron tools, but default ON (AMI ships
 * scheduling always-on) with {@link CRON_ENV} as the single disable switch and
 * the generic `CRON` feature flag (from `config.features`) as a fallback.
 */
export function isCronEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  return subsystemEnabled(env[CRON_ENV], CRON_FEATURE, env);
}

/** AMI-native env var that toggles the richer `task_tracker` tool (default ON). */
export const TASK_TRACKER_ENV = 'AMI_TASK_TRACKER';
/** Canonical feature-flag name for the task-tracker gate (`config.features`). */
export const TASK_TRACKER_FEATURE = 'ENABLE_TASKS';
/**
 * Claude Code-compatible dedicated knob (parity: `CLAUDE_CODE_ENABLE_TASKS`, read by
 * the reference's `isTodoV2Enabled()`). Unlike the generic `CLAUDE_CODE_FEATURE_<NAME>`
 * alias, the reference spells this one WITHOUT the `FEATURE_` infix, so it needs a dedicated
 * reader to match the exact env surface SDK/headless users already set.
 */
export const CLAUDE_ENABLE_TASKS_ENV = 'CLAUDE_CODE_ENABLE_TASKS';

/**
 * Gate for the richer `task_tracker` tool. AMI ships BOTH `task_tracker` (rich,
 * dependency-aware, multi-owner) AND `todo_write` (lightweight checklist) and keeps
 * both ON by default — a protected superset over the reference, which exposes only one
 * at a time behind `isTodoV2Enabled()`. This adds the MISSING capability: an opt-in/out
 * knob so an SDK/headless caller can drop the heavier task tooling and rely on
 * `todo_write` alone, exactly as `CLAUDE_CODE_ENABLE_TASKS` lets a reference caller toggle
 * task mode. Resolution (first decisive signal wins): the Claude-compatible
 * {@link CLAUDE_ENABLE_TASKS_ENV} knob, then AMI's dedicated {@link TASK_TRACKER_ENV},
 * then the generic `ENABLE_TASKS` feature flag (so `config.features` can gate it).
 * Default ON — AMI's always-both behavior is preserved when nothing is set.
 */
export function isTaskTrackerEnabled(env: NodeJS.ProcessEnv = process.env): boolean {
  const claudeKnob = env[CLAUDE_ENABLE_TASKS_ENV];
  if (claudeKnob !== undefined && claudeKnob.trim() !== '') return isEnvTruthy(claudeKnob);
  return subsystemEnabled(env[TASK_TRACKER_ENV], TASK_TRACKER_FEATURE, env);
}

/**
 * Env var holding a comma-separated blanket DENY list for the advertised tool pool.
 * PARITY (additive): mirrors the reference's `filterToolsByDenyRules` (tools.ts) — a
 * config-driven blocklist that strips tools from the pool before the model sees them,
 * instead of AMI's previously fixed-at-compile-time reserved set. Each entry is one of:
 *   - an exact tool name (`web_search`),
 *   - a `name*` prefix wildcard (`cron_*` drops the whole cron family),
 *   - an `mcp__<server>` server rule that drops every `mcp__<server>__*` tool.
 * Empty / unset → nothing denied (AMI's always-on default is preserved).
 */
export const DENY_TOOLS_ENV = 'AMI_DENY_TOOLS';

/** Split a comma-separated env value into a trimmed, non-empty list. Shared by the
 *  deny-list and registry-guard parsers so every CSV knob splits identically. */
function splitCsvEnv(raw: string | undefined): string[] {
  if (!raw) return [];
  return raw
    .split(',')
    .map((entry) => entry.trim())
    .filter((entry) => entry.length > 0);
}

/** Parse {@link DENY_TOOLS_ENV} into a de-duplicated, trimmed rule set. */
export function parseDeniedTools(env: NodeJS.ProcessEnv = process.env): Set<string> {
  return new Set(splitCsvEnv(env[DENY_TOOLS_ENV]));
}

/**
 * Env var holding extra RESERVED tool-name prefixes for the registration gate.
 * PARITY (additive): lets an operator reserve org-specific built-in namespaces so a
 * plugin/MCP tool cannot shadow them. Comma-separated; canonicalized + boundary-matched
 * like {@link import('./tool-registry-guard').RESERVED_TOOL_PREFIXES}. Unset → no extras.
 */
export const RESERVED_PREFIXES_ENV = 'AMI_RESERVED_TOOL_PREFIXES';

/**
 * Env var holding extra TRUSTED tool sources for the registration gate.
 * PARITY (additive): a source listed here may claim a reserved prefix exactly like
 * the always-trusted `core`/`builtin` sources (e.g. a verified first-party plugin).
 * Comma-separated. Unset → only `core`/`builtin` are trusted.
 */
export const TRUSTED_SOURCES_ENV = 'AMI_TRUSTED_TOOL_SOURCES';

/**
 * Parse {@link RESERVED_PREFIXES_ENV} + {@link TRUSTED_SOURCES_ENV} into the
 * registration-gate options consumed by `ToolRegistryGuard` / `detectToolConflict`.
 * Omits empty knobs so an all-default call yields `{}` (behavior unchanged).
 */
export function parseToolRegistryGuardOptions(
  env: NodeJS.ProcessEnv = process.env,
): ToolRegistryGuardOptions {
  const extraReservedPrefixes = splitCsvEnv(env[RESERVED_PREFIXES_ENV]);
  const trustedSources = splitCsvEnv(env[TRUSTED_SOURCES_ENV]);
  const options: ToolRegistryGuardOptions = {};
  if (extraReservedPrefixes.length > 0) options.extraReservedPrefixes = extraReservedPrefixes;
  if (trustedSources.length > 0) options.trustedSources = new Set(trustedSources);
  return options;
}

/**
 * True when `name` is blocked by any rule in `denied` — an exact match, a `prefix*`
 * wildcard, or an `mcp__<server>` server rule that covers every tool namespaced to
 * that server (`mcp__<server>__<tool>`). Shared matcher so the registry filter and
 * any future caller apply identical deny semantics.
 */
export function isToolDenied(name: string, denied: ReadonlySet<string>): boolean {
  if (denied.size === 0) return false;
  if (denied.has(name)) return true;
  for (const rule of denied) {
    if (rule.endsWith('*') && name.startsWith(rule.slice(0, -1))) return true;
    if (rule.startsWith('mcp__') && !rule.includes('*') && name.startsWith(`${rule}__`)) {
      return true;
    }
  }
  return false;
}

/**
 * Default budget (ms) for a dynamic tool-list / tool-description enumeration.
 * PARITY (additive): mirrors the reference's `APP_ENUM_TIMEOUT_MS = 1000`
 * (utils/computerUse/mcpServer.ts), where the installed-app enumeration that
 * enriches a tool's description is raced against a fixed timeout and "fails
 * soft" — on timeout the description just omits the dynamic list, the model
 * still works. AMI has no computer-use subsystem, so the reusable *mechanism*
 * lands here and gates AMI's own dynamic enumeration (a server's advertised
 * tool list). The default is larger than the reference's app-enum 1s because a remote
 * MCP `tools/list` legitimately takes longer than a local Spotlight query; an
 * operator can tighten it via {@link TOOL_ENUM_TIMEOUT_ENV}.
 */
export const DEFAULT_TOOL_ENUM_TIMEOUT_MS = 15_000;

/** Env var that overrides {@link DEFAULT_TOOL_ENUM_TIMEOUT_MS} (milliseconds). */
export const TOOL_ENUM_TIMEOUT_ENV = 'AMI_TOOL_ENUM_TIMEOUT_MS';

/**
 * Resolve the dynamic-enumeration timeout budget (ms). Reads
 * {@link TOOL_ENUM_TIMEOUT_ENV}; unset/empty/whitespace, non-numeric, or a
 * non-positive value falls back to {@link DEFAULT_TOOL_ENUM_TIMEOUT_MS} —
 * matching the invalid-value handling of the other AMI timeout knobs
 * (`getMcpToolTimeout`).
 */
export function getToolEnumerationTimeoutMs(env: NodeJS.ProcessEnv = process.env): number {
  const raw = env[TOOL_ENUM_TIMEOUT_ENV];
  if (raw === undefined || raw.trim() === '') return DEFAULT_TOOL_ENUM_TIMEOUT_MS;
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) return DEFAULT_TOOL_ENUM_TIMEOUT_MS;
  return n;
}

/**
 * Run `producer()` with a soft-fail timeout budget. PARITY (additive): the
 * reusable shape of the reference's `tryGetInstalledAppNames` — race the async
 * enumeration against a timer and, when it exceeds `timeoutMs` OR rejects OR
 * throws synchronously, return `fallback` instead of propagating. A late
 * resolution/rejection from the still-running producer is swallowed (no unhandled
 * rejection, no leaked timer), so a slow/hung enumeration can never block the
 * caller. `onTimeout` fires only on the timeout branch (for a debug log),
 * mirroring the reference's "exceeded Nms or failed" note.
 *
 * This is the single canonical timed-soft-fail primitive for dynamic tool
 * enumeration; callers must not re-implement the race/clear/swallow dance.
 */
export async function softFailTimedEnumeration<T>(
  producer: () => Promise<T>,
  fallback: T,
  timeoutMs: number = getToolEnumerationTimeoutMs(),
  onTimeout?: () => void,
): Promise<T> {
  let work: Promise<T>;
  try {
    work = Promise.resolve(producer());
  } catch {
    // Synchronous throw from the producer — soft-fail immediately.
    return fallback;
  }

  const TIMED_OUT = Symbol('tool-enum-timeout');
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeoutP = new Promise<typeof TIMED_OUT>((resolve) => {
    timer = setTimeout(resolve, Math.max(0, timeoutMs), TIMED_OUT);
  });

  try {
    const result = await Promise.race([work, timeoutP]);
    if (result === TIMED_OUT) {
      // Enumeration still running — swallow its eventual settle so a late
      // rejection does not surface as an unhandled rejection.
      void work.catch(() => {});
      onTimeout?.();
      return fallback;
    }
    return result as T;
  } catch {
    // Producer rejected before the timeout fired — soft-fail to the fallback.
    return fallback;
  } finally {
    if (timer !== undefined) clearTimeout(timer);
  }
}
