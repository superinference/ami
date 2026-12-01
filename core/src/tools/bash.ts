import * as fs from 'fs';

import * as path from 'path';
import { ToolDefinition, ToolContext, ToolResult, ToolInputSchema } from '../types';
import type { ToolValidationResult } from '../types';
import { detectCommandChaining } from '../permissions';
import { getSessionEnvironmentScript } from '../session-environment';
import { execCommand, SPAWN_FAILURE_EXIT_CODE } from '../utils/shell';
import '../utils/windows-paths';
import { coerceBool, parseOptionalBool } from '../utils/coerce';
import { validateBashSecurity, detectCredentialPathWrite, detectSessionTranscriptWrite, detectDataExfiltration, detectCodeLoadingEnvSet, detectNuclearCommand, detectBashArgv0Assignment, detectBashpidAssignment, sanitizeToolOutput, joinLineContinuations, commandInvokesGit } from './bash-security';
import { shouldUseSandbox, wrapWithSandbox, hostSandboxConfigFromPolicy, isSandboxPlatformEnabled, validateSandboxEnabled, describeSandboxFallbackWarning, sandboxBashDisplayName, commandWillBeHostSandboxed } from './bash-sandbox';
import {
  getDockerAvailability,
  describeDockerUnavailable,
  annotateStderrWithSandboxFailures,
  wrapWithDocker,
  DEFAULT_DOCKER_IMAGE,
} from './docker-sandbox';
import { spillToolTextWithMeta } from './spill-output';
import './test-log';
import { isReadOnlyBashCommand as isCacheableReadOnly, BashResultCache } from './bash-cache';
import { classifyBashAccess, describeToolActivity } from './tool-activity-class';
import { isBackgroundTasksDisabled, isSandboxEscapeDisabled } from './tool-gates';
import { parsePluginHintTags, stripPluginHintTags, evaluatePluginHint, formatPluginHintNote, type PluginRecommendationHint } from '../plugins';
import { applySimulatedSedEdit } from './bash-sed-parser';
import '../utils/which';
import './bash/headless-output';
import { FORK_RETRY_BASE_MS, FORK_RETRY_MAX, buildSearchShadowPreamble, extractBashCommentLabel, extractBashReadPaths, injectFindMaxdepth, isBashForkExhaustion, isBashOutputFileModeEnabled, isPluginHintsEnabled, isSearchShadowEnabled, looksLikeHungPrompt, normalizeBashInput, resolveAssistantBlockingBudget, resolveBashTimeout, resolveOfficialMarketplaces, rewritePwshInvocation } from './bash-strip-redundant-cd-prefix';
import type { GitCommitKind } from './bash-strip-redundant-cd-prefix';
import { DETACHED_GIT_DISCARD_MSG, buildBashInputSchema, detectBlockedSleep, detectCompoundCdGit, detectForcePushAdvisory, detectForcePushToProtected, detectSelfKill, isShellMeta, presentCommandOutput, tokenizeShell } from './bash-build-bash-input-schema';
import { buildSubprocessEnv, resolveBackgroundTimeoutMs, resolveBashMaxOutput } from './bash-subprocess-env';
import { defaultBashToolDescription } from './bash-description';
import { formatOutput, formatTimeoutBackgroundOutput, maybeBuildShellImageOutput } from './bash-format-output';
import type { GitInvocation } from './bash-build-bash-input-schema';
import { diagnoseError, formatDuration, interpretExitCode, normalizeBaseCommand } from './bash-interpret-exit-code';
import type { ExitCodeInfo } from './bash-interpret-exit-code';
export { BASH_OUTPUT_FILE_MODE_ENV, FORK_RETRY_BASE_MS, FORK_RETRY_MAX, GIT_COMMIT_KINDS, HARDENED_PWSH_FLAGS, PLUGIN_HINTS_ENV, PLUGIN_HINT_MARKETPLACES_ENV, SEARCH_SHADOW_ENV, buildSearchShadowPreamble, collapseFindExecEscape, encodeUtf16LeBase64, extractBashCommentLabel, extractBashReadPathRefs, extractBashReadPaths, injectFindMaxdepth, isBashForkExhaustion, isBashOutputFileModeEnabled, isPluginHintsEnabled, isSearchShadowEnabled, normalizeBashInput, resolveAssistantBlockingBudget, resolveBashTimeout, resolveOfficialMarketplaces, rewritePwshInvocation, rewriteWindowsNullRedirect, stripEmptyLines, stripRedundantCdPrefix } from './bash-strip-redundant-cd-prefix';
export type { BashReadPathRef, GitCommitKind } from './bash-strip-redundant-cd-prefix';
export { applyCaBundleFanout, applyProxyFanout, buildBashInputSchema, detectBlockedSleep, detectCompoundCdGit, detectForcePushAdvisory, detectForcePushToProtected, detectSelfKill, parseSleepSeconds } from './bash-build-bash-input-schema';
export { diagnoseError, formatDuration, interpretExitCode, normalizeBaseCommand, truncateBashText } from './bash-interpret-exit-code';
export {
  BASH_MAX_OUTPUT_UPPER_LIMIT,
  _resetPythonShimCache,
  buildSubprocessEnv,
  describeSubprocessEnvIsolation,
  ensurePythonShimDir,
  resolveBackgroundTimeoutMs,
  resolveBashMaxOutput,
  sanitizeEnvForSubprocess,
} from './bash-subprocess-env';
export { buildBashDescription } from './bash-description';
export { formatTimeoutBackgroundOutput, maybeBuildShellImageOutput } from './bash-format-output';
const _bashCache = new BashResultCache();

/**
 * Per-session dedup of surfaced plugin-install hints. A CLI/SDK that emits the
 * SAME `<ami-hint type="plugin" .../>` tag on stderr for EVERY invocation would
 * otherwise re-surface (and, once wired, re-resolve) the identical suggestion on
 * every bash call. This module-level `name@marketplace` set — mutated through the
 * {@link evaluatePluginHint} `seen` gate — bounds a repeated trigger to a single
 * surfaced recommendation for the life of the process, so a thrashing source can't
 * spam the output. Parity: the reference's `triedThisSession` set in
 * `utils/plugins/hintRecommendation.ts` (L83-L96), including its test-only reset.
 */
const _pluginHintSession = new Set<string>();

/**
 * Test-only reset of the per-session plugin-hint dedup set (parity: the reference's
 * `resetHintSessionForTest`, hintRecommendation.ts L94-96), so a test can exercise
 * the first-surface path again without a fresh process.
 */
export function _resetPluginHintSessionForTest(): void {
  _pluginHintSession.clear();
}

let _cachedPermissionManager: InstanceType<typeof import('../permissions').PermissionManager> | null = null;

/**
 * Dependency seams for tests (mirrors the _enterWorktreeHooks pattern). Each
 * default is the real implementation, so production behaviour is unchanged.
 * Tests use node:test `mock.method` on this object to drive otherwise
 * unreachable arms: a fork-storm that never recovers (execCommand + sleep),
 * a command classifier that throws, and a statSync race during a git-checkout
 * discard check.
 */
export const _bashHooks = {
  execCommand: execCommand as typeof execCommand,
  sleep: (ms: number): Promise<void> => new Promise(r => setTimeout(r, ms)),
  classify: (command: string): string => {
    if (!_cachedPermissionManager) {
      const { PermissionManager } = require('../permissions');
      _cachedPermissionManager = new PermissionManager();
    }
    return _cachedPermissionManager!.classifyBashCommand(command);
  },
  existsSync: fs.existsSync as typeof fs.existsSync,
  statSync: fs.statSync as typeof fs.statSync,
  // Read back / clean up the shell layer's persisted full-stdout temp file so a
  // large command's complete output is spilled (not just the in-memory head+tail).
  readFileSync: fs.readFileSync as typeof fs.readFileSync,
  unlinkSync: fs.unlinkSync as typeof fs.unlinkSync,
  // realpath seam for the working-directory resolver (TOCTOU-safe resolve +
  // delete-recovery). Default is the real fs.realpathSync; tests drive the
  // not-found / recovery-exhausted branches through this seam.
  realpathSync: ((p: fs.PathLike): string => fs.realpathSync(p, 'utf8')) as (p: fs.PathLike) => string,
  // Defense-in-depth exfiltration re-check. validateBashSecurity already runs
  // detectDataExfiltration, so this standalone guard only fires if that upstream
  // check is ever narrowed; the seam lets tests exercise this safety net.
  detectDataExfiltration: detectDataExfiltration as typeof detectDataExfiltration,
  // Sandbox-decision seams: let tests drive the non-container sandbox path
  // (force shouldUseSandbox true, assert wrapWithSandbox is/ISN'T invoked) so the
  // dangerouslyDisableSandbox coercion is red-green verifiable without a real
  // namespace. Defaults are the real implementations — production is unchanged.
  shouldUseSandbox: shouldUseSandbox as typeof shouldUseSandbox,
  wrapWithSandbox: wrapWithSandbox as typeof wrapWithSandbox,
  // Weaker-fallback warning seam: lets tests drive the degraded-isolation advisory
  // (host sandbox fell back to ulimits-only while a carve-out was requested)
  // deterministically without a host that actually lacks `unshare`. Default is the
  // real pure helper — production surfaces the live backend decision.
  describeSandboxFallbackWarning: describeSandboxFallbackWarning as typeof describeSandboxFallbackWarning,
};

function isReadOnlyBashCommand(command: string): boolean {
  try {
    return _bashHooks.classify(command) === 'safe';
  } catch {
    return false;
  }
}

/**
 * Bare-repository attack probe (parity with the reference's
 * `isCurrentDirectoryBareGitRepo`). When `cwd` contains bare-repo indicators —
 * a root-level `HEAD` file, an `objects/` directory, or a `refs/` directory —
 * WITHOUT a valid `.git/HEAD`, git's `setup_git_directory()` treats `cwd`
 * itself as a (bare) repository and will execute hook scripts planted in `cwd`.
 * An attacker seeds `hooks/pre-commit` + `objects/` + `HEAD` and deletes
 * `.git/HEAD`, so the next allowed `git` command runs arbitrary code.
 *
 * This is a runtime filesystem probe (not a string check), complementary to
 * {@link detectGitInternalWrite} (which blocks WRITING those paths) and to the
 * sandbox-level `buildBareGitRepoGuard` (which ro-binds markers inside the
 * sandbox): this probe fires before an UNsandboxed git invocation even when the
 * markers already exist. fs access goes through `_bashHooks` so tests can drive
 * it without a real on-disk repo.
 */
export function isCurrentDirectoryBareGitRepo(cwd: string | undefined): boolean {
  if (!cwd) return false;
  const statSync = _bashHooks.statSync;

  // A valid .git (dir with a regular HEAD file, or a gitfile for worktrees/
  // submodules) means git will NOT fall back to treating cwd as a bare repo.
  try {
    const gitStats = statSync(path.join(cwd, '.git'));
    if (gitStats.isFile()) return false; // worktree/submodule gitfile
    if (gitStats.isDirectory()) {
      try {
        if (statSync(path.join(cwd, '.git', 'HEAD')).isFile()) return false;
      } catch {
        // .git/ exists but has no HEAD — fall through to indicator check
      }
    }
  } catch {
    // no .git at all — fall through to indicator check
  }

  // No valid .git/HEAD. Flag if ANY bare-repo indicator exists in cwd.
  try {
    if (statSync(path.join(cwd, 'HEAD')).isFile()) return true;
  } catch { /* no HEAD */ }
  try {
    if (statSync(path.join(cwd, 'objects')).isDirectory()) return true;
  } catch { /* no objects/ */ }
  try {
    if (statSync(path.join(cwd, 'refs')).isDirectory()) return true;
  } catch { /* no refs/ */ }
  return false;
}

async function execCommandWithForkRetry(
  command: string,
  options: Parameters<typeof execCommand>[1],
): Promise<Awaited<ReturnType<typeof execCommand>>> {
  let last = await _bashHooks.execCommand(command, options);
  for (let attempt = 0; attempt < FORK_RETRY_MAX && isBashForkExhaustion(last.stdout, last.stderr); attempt++) {
    const base = FORK_RETRY_BASE_MS * Math.pow(2, attempt);
    const jitter = Math.floor(Math.random() * base);
    await _bashHooks.sleep(base + jitter);
    last = await _bashHooks.execCommand(command, options);
  }
  if (isBashForkExhaustion(last.stdout, last.stderr)) {
    last.stderr += '\n[fork exhaustion: all retries failed — too many concurrent processes. Try closing other sessions.]';
  }
  return last;
}

/**
 * Process the plugin-hint tags a command emitted on stderr (parity: the reference's
 * Bash tool `<claude-code-hint>` handling): ALWAYS strip the internal tags from the
 * model-visible stderr, and — when `AMI_PLUGIN_HINTS` is enabled — run each hint
 * through the synchronous {@link evaluatePluginHint} gate to produce the resolved
 * recommendations and a one-line suggestion note appended to the output. Returns
 * the cleaned stderr plus the surfaced recommendations/note. No network/marketplace
 * lookup is performed here (the expensive resolve is deferred to the async layer).
 */
export function processPluginHints(stderr: string): {
  stderr: string;
  recommendations: PluginRecommendationHint[];
  note: string;
} {
  if (!stderr.includes('<ami-hint')) return { stderr, recommendations: [], note: '' };
  const hints = parsePluginHintTags(stderr);
  const cleaned = stripPluginHintTags(stderr);
  if (!isPluginHintsEnabled()) return { stderr: cleaned, recommendations: [], note: '' };
  const official = resolveOfficialMarketplaces();
  const recommendations: PluginRecommendationHint[] = [];
  let note = '';
  for (const h of hints) {
    const rec = evaluatePluginHint(h, {
      ...(official ? { officialMarketplaces: official } : {}),
      // Session-scoped dedup: a hint already surfaced this process is dropped so a
      // CLI re-emitting the same tag every call cannot re-surface it (anti-thrash).
      seen: _pluginHintSession,
    });
    if (!rec) continue;
    recommendations.push(rec);
    note += `\n\n[Plugin suggestion: ${formatPluginHintNote(rec)}]`;
  }
  return { stderr: cleaned, recommendations, note };
}

/**
 * Resolve the working directory for a bash invocation without a check-then-use
 * (TOCTOU) race, and recover when the directory was deleted out from under the
 * session. Rather than a separate `existsSync` pre-check, it `realpath`s the cwd
 * (canonicalizing symlinks) and acts on the result; if the cwd no longer exists
 * (`ENOENT`/`ENOTDIR`) it falls back to the session's original launch directory
 * (`fallback`, default `process.cwd()`), returning `{ recovered: true }` so the
 * caller can surface the reset. Returns `null` only when neither the cwd nor the
 * fallback can be resolved. Parity: the reference Shell.ts `setCwd` (realpath-and-
 * act, no existsSync pre-check) + the delete-recovery fallback to the original
 * cwd.
 */
export function resolveWorkingDirectory(
  cwd: string,
  fallback: string = process.cwd(),
): { dir: string; recovered: boolean } | null {
  try {
    return { dir: _bashHooks.realpathSync(cwd), recovered: false };
  } catch (err) {
    const code = (err as NodeJS.ErrnoException)?.code;
    // A non-existence error is recoverable; any other failure (e.g. EACCES) is
    // surfaced as an unresolved cwd so the caller errors rather than silently
    // relocating the command.
    if (code !== 'ENOENT' && code !== 'ENOTDIR') return null;
  }
  // The cwd is gone — recover to the launch directory if it is a different,
  // still-existing path.
  if (path.resolve(fallback) === path.resolve(cwd)) return null;
  try {
    return { dir: _bashHooks.realpathSync(fallback), recovered: true };
  } catch {
    return null;
  }
}

/**
 * Base commands that normally produce NO stdout on success (`mkdir`, `mv`, …).
 * When a command is composed entirely of these, an empty stdout is expected, so
 * the UI shows a success affordance instead of a misleading "(no output)".
 * Parity: the reference BashTool BASH_SILENT_COMMANDS.
 */
const BASH_SILENT_COMMANDS = new Set([
  'mv', 'cp', 'rm', 'mkdir', 'rmdir', 'chmod', 'chown', 'chgrp', 'touch', 'ln',
  'cd', 'export', 'unset', 'wait',
]);

/**
 * Commands that carry no semantic weight; after a `||` they are pure fallbacks
 * (e.g. `rm x || echo "failed"`), so they do not make a silent command noisy.
 * Parity: the reference BashTool BASH_SEMANTIC_NEUTRAL_COMMANDS.
 */
const BASH_SEMANTIC_NEUTRAL_COMMANDS = new Set(['echo', 'printf', 'true', 'false', ':']);

/**
 * True if a bash command is expected to produce no stdout on success — used to
 * show a "no output expected" affordance instead of a misleading empty result.
 *
 * Unlike the old leading-command regex (which only inspected the FIRST command
 * and a narrow set), this is compound/pipeline-aware: the command is split on
 * the sequencing operators `&&`, `||`, `;`, `|`, and EVERY non-fallback segment's
 * base command must be in {@link BASH_SILENT_COMMANDS}. A semantic-neutral
 * command following `||` (an error-path fallback like `… || echo failed`) is
 * skipped rather than counted as noisy output. Returns false when any segment is
 * not silent (e.g. `cp a b && ls`, `rm x | tee log`) or when there is no real
 * command at all. Parity: the reference BashTool isSilentBashCommand.
 */
export function isSilentBashCommand(command: string): boolean {
  // Split while capturing the sequencing operator before each segment so the
  // `||`-fallback rule can look back at the operator that introduced a segment.
  const parts = command.split(/\s*(&&|\|\||;|\|)\s*/).map(s => s.trim()).filter(Boolean);
  if (parts.length === 0) return false;
  let hasNonFallbackCommand = false;
  let lastOperator: string | null = null;
  for (const part of parts) {
    if (part === '&&' || part === '||' || part === ';' || part === '|') {
      lastOperator = part;
      continue;
    }
    // The base command is the first whitespace-delimited token; a redirect
    // target can never be a base command because it is never segment-leading.
    const baseCommand = part.split(/\s+/)[0];
    if (!baseCommand) continue;
    // A neutral command used as a `||` fallback does not make the command noisy.
    if (lastOperator === '||' && BASH_SEMANTIC_NEUTRAL_COMMANDS.has(baseCommand)) continue;
    hasNonFallbackCommand = true;
    if (!BASH_SILENT_COMMANDS.has(baseCommand)) return false;
  }
  return hasNonFallbackCommand;
}

/** Global git options that take a separate value token (so the token after them
 *  is a value, not the subcommand). */
export const GIT_VALUE_OPTS = new Set([
  '-C', '-c', '--git-dir', '--work-tree', '--namespace', '--exec-path',
  '--super-prefix', '--config-env',
]);

/**
 * Classify a bash command that runs `git commit`, or `null` when it does not.
 * Returns `'amended'` when the commit carries `--amend` (or a fused
 * `--amend=…`), else `'committed'`. Shares one linear, ReDoS-free tokenizer
 * with {@link detectGitCommit}: it catches `git -C /x commit`, `git -c k=v
 * commit`, `git --git-dir /x commit`, path-qualified `/usr/bin/git commit`,
 * etc., and the final subcommand must be exactly `commit` (not
 * `commit-graph`/`commit-tree`). The `--amend` scan stops at the next `git`
 * token so a later chained invocation's flags cannot bleed into this one.
 */
export function detectGitCommitKind(command: string): GitCommitKind | null {
  const stripped = command.replace(/"[^"]*"|'[^']*'/g, '');
  const tokens = stripped.replace(/[;&|()]/g, ' ').split(/\s+/).filter(Boolean);
  for (let i = 0; i < tokens.length; i++) {
    // Strip any path prefix so `/usr/bin/git` and `./git` are still recognized
    // (the old \bgit regex matched these because `/` is a word boundary).
    if (tokens[i].replace(/^.*\//, '') !== 'git') continue;
    let j = i + 1;
    while (j < tokens.length) {
      const t = tokens[j];
      if (GIT_VALUE_OPTS.has(t)) { j += 2; continue; }        // option + value token
      if (t.startsWith('-')) { j += 1; continue; }            // --opt=val / boolean / short flags
      break;                                                  // first positional = subcommand
    }
    if (j < tokens.length && tokens[j] === 'commit') {
      // Inspect only THIS commit's own flags for --amend; stop at the next git
      // invocation so `git commit && git log --amend-ish` is not misclassified.
      for (let k = j + 1; k < tokens.length; k++) {
        const t = tokens[k];
        if (t.replace(/^.*\//, '') === 'git') break;
        if (t === '--amend' || t.startsWith('--amend=')) return 'amended';
      }
      return 'committed';
    }
  }
  return null;
}

/**
 * Whether a bash command runs `git commit` (any kind). Thin predicate over
 * {@link detectGitCommitKind} — one canonical tokenizer, no duplication.
 */
export function detectGitCommit(command: string): boolean {
  return detectGitCommitKind(command) !== null;
}

const STASH_POP_APPLY = new Set(['pop', 'apply']);
const STASH_PUSH_SAVE = new Set(['push', 'save', '']);
const STASH_DROP_CLEAR = new Set(['drop', 'clear']);
const STASH_SUBCOMMANDS = new Set([
  'push', 'save', 'pop', 'apply', 'list', 'show', 'drop', 'clear',
  'branch', 'create', 'store', 'export', 'import',
]);

function parseStashSubcommand(rest: string[]): string {
  for (let i = 0; i < rest.length; i++) {
    const t = rest[i];
    if (t === '--') break;
    if (t.startsWith('-')) {
      if (t === '-m' || t === '--message' || t === '--pathspec-from-file') i += 1;
      continue;
    }
    const name = t.replace(/[;&]+$/, '');
    return STASH_SUBCOMMANDS.has(name) ? name : '';
  }
  return '';
}

function parseGitInvocations(command: string): GitInvocation[] {
  const tokens = tokenizeShell(command);
  const invocations: GitInvocation[] = [];
  for (let i = 0; i < tokens.length; i++) {
    const tok = tokens[i].replace(/^.*\//, '').replace(/[;&]+$/, '');
    if (tok !== 'git') continue;
    let j = i + 1;
    while (j < tokens.length) {
      const t = tokens[j];
      if (isShellMeta(t)) break;
      if (t === '-C' || t === '-c') { j += 2; continue; }
      if (t.startsWith('--git-dir') || t.startsWith('--work-tree')) {
        j += t.includes('=') ? 1 : 2;
        continue;
      }
      if (t.startsWith('-') && t !== '--') { j += 1; continue; }
      break;
    }
    const sub = (tokens[j] || '').replace(/[;&]+$/, '');
    const rest: string[] = [];
    for (let k = j + 1; k < tokens.length; k++) {
      if (isShellMeta(tokens[k])) break;
      rest.push(tokens[k]);
    }
    invocations.push({
      sub,
      rest,
      stashSub: sub === 'stash' ? parseStashSubcommand(rest) : '',
    });
  }
  return invocations;
}

/**
 * Detect git commands that discard the working tree. Used in detached
 * sessions where the final `git diff` is the session artifact — stash push /
 * reset / restore would wipe successful edits before that capture.
 *
 * Allowed: `git stash list|show|pop|apply`, and compound
 * `git stash && tests && git stash pop` (stash without a later pop/apply is
 * still blocked).
 */
function checkoutPathExists(token: string, cwd?: string): boolean {
  // `git checkout .`/`..` (and their `./`,`../` forms) are worktree pathspecs,
  // not branches: they restore every tracked file from the index — the
  // canonical "discard ALL working-tree changes" command. Always treat them as
  // paths so a single-positional `git checkout .` is blocked.
  if (token === '.' || token === '..' || token === './' || token === '../') return true;
  if (!cwd) return false;
  try {
    const abs = path.resolve(cwd, token);
    return _bashHooks.existsSync(abs) && _bashHooks.statSync(abs).isFile();
  } catch {
    return false;
  }
}

export function detectDetachedGitDiscard(command: string, cwd?: string): string | null {
  const invocations = parseGitInvocations(command);
  const hasLaterPopOrApply = (from: number): boolean =>
    invocations.slice(from + 1).some(inv => inv.sub === 'stash' && STASH_POP_APPLY.has(inv.stashSub));

  for (let i = 0; i < invocations.length; i++) {
    const { sub, rest, stashSub } = invocations[i];
    if (sub === 'stash') {
      if (STASH_DROP_CLEAR.has(stashSub) || stashSub === 'branch') return DETACHED_GIT_DISCARD_MSG;
      if (STASH_PUSH_SAVE.has(stashSub) && !hasLaterPopOrApply(i)) return DETACHED_GIT_DISCARD_MSG;
      continue;
    }
    if (sub === 'restore') return DETACHED_GIT_DISCARD_MSG;
    if (sub === 'reset' && rest.some(t => t === '--hard' || t === '--merge' || t === '--keep')) {
      return DETACHED_GIT_DISCARD_MSG;
    }
    if (sub === 'checkout') {
      if (rest.includes('--')) return DETACHED_GIT_DISCARD_MSG;
      // `git checkout <tree-ish> <path>` discards the worktree. A single
      // positional is a branch switch unless it names a file in cwd
      // (`git checkout file.ts`). `git checkout -b feature` stays allowed.
      const positional = rest.filter(t => t !== '--' && !t.startsWith('-'));
      if (positional.length >= 2) return DETACHED_GIT_DISCARD_MSG;
      if (positional.length === 1 && checkoutPathExists(positional[0], cwd)) {
        return DETACHED_GIT_DISCARD_MSG;
      }
    }
    if (sub === 'clean' && rest.some(t => t === '--force' || /^-[a-zA-Z]*f[a-zA-Z]*$/.test(t))) {
      return DETACHED_GIT_DISCARD_MSG;
    }
  }
  return null;
}

/**
 * Leading tokens that must NOT be auto-moved to the background when a foreground
 * command overruns its timeout. A `sleep` that times out is a pointless process
 * to keep alive as a background task — the model wanted a delay, not a
 * long-running job — so it stays in the foreground and surfaces a plain timeout
 * error instead of lingering as a zombie background task. Parity: the reference
 * BashTool `DISALLOWED_AUTO_BACKGROUND_COMMANDS` (bashCommandHelpers.ts:219-220).
 */
const DISALLOWED_AUTO_BACKGROUND_COMMANDS = new Set(['sleep']);

/**
 * Whether a timed-out foreground command may be AUTOMATICALLY moved to the
 * background. False when the command's leading token is in
 * {@link DISALLOWED_AUTO_BACKGROUND_COMMANDS} (e.g. `sleep`, `/bin/sleep`,
 * `sleep.exe`), which must surface a timeout error rather than linger as a
 * background task. This gate applies ONLY to automatic backgrounding on timeout;
 * an explicit `run_in_background: true` still honours the request regardless of
 * the command. Parity: the reference BashTool `isAutobackgroundingAllowed`
 * (bashCommandHelpers.ts:307-315) gating `shouldAutoBackground`.
 */
export function isAutobackgroundingAllowed(command: string): boolean {
  const leading = command.trim().split(/[\s;&|]+/).filter(Boolean)[0];
  if (!leading) return true;
  return !DISALLOWED_AUTO_BACKGROUND_COMMANDS.has(normalizeBaseCommand(leading));
}

/** The model-facing refusal for a nuclear-blocklist command (shared by execute + validateInput). */
function nuclearBlockOutput(nuclear: { reason?: string; suggestion?: string }, command: string): string {
  const lines = [
    `Error: BLOCKED — ${nuclear.reason}.`,
    `Command: ${command.length > 200 ? command.slice(0, 200) + '...' : command}`,
    '',
    'This command is on the nuclear blocklist and is NEVER allowed, regardless of',
    'permission mode (including --yolo). These are commands that can cause',
    'unrecoverable system-wide damage (filesystem destruction, disk wipe, fork bomb).',
    '',
  ];
  if (nuclear.suggestion) {
    lines.push(`Suggestion: ${nuclear.suggestion}`);
  } else {
    lines.push('If you need to delete files, target a specific directory instead of root paths.');
  }
  return lines.join('\n');
}

/** The model-facing refusal for `git commit` via bash (shared by execute + validateInput). */
function gitCommitBlockOutput(commitKind: string): string {
  // Parity: distinguish an amend (history rewrite) from a plain commit so the
  // guidance can call it out specifically (the reference gitOperationTracking CommitKind).
  const amendNote =
    commitKind === 'amended'
      ? '\n\nNote: `git commit --amend` rewrites the last commit; amending via bash is especially not allowed. ' +
        'Make a fresh commit with the git_commit tool instead, and never amend unless the user explicitly asks.'
      : '';
  return (
    'Error: Use the git_commit tool instead of running git commit via bash. ' +
    'The git_commit tool ensures proper Co-Authored-By attribution is always included.\n\n' +
    'Example: git_commit({ message: "your commit message", files: ["file1.ts", "file2.ts"] })' +
    amendNote
  );
}

/**
 * The refusal execute() would return for this command from its COMMAND-ONLY hard blocks
 * (nuclear list, git commit via bash, self-kill, code-loading env, argv0/BASHPID, force
 * push to a protected branch, the bash security validators, credential / transcript
 * writes, data exfiltration), or null. Pure: no cwd recovery, no filesystem probes —
 * those environment checks stay in execute(). Run from validateInput so a command that
 * will be refused is refused BEFORE the permission prompt, never after the user
 * approved it. Same normalization, same order and same messages as execute().
 */
export function bashPreflightBlock(rawCommand: unknown, context: ToolContext): string | null {
  if (typeof rawCommand !== 'string' || rawCommand.trim().length === 0) return null;
  const command = normalizeBashInput(joinLineContinuations(rawCommand), context.cwd);
  const nuclear = detectNuclearCommand(command);
  if (nuclear.blocked) return nuclearBlockOutput(nuclear, command);
  const commitKind = detectGitCommitKind(command);
  if (commitKind) return gitCommitBlockOutput(commitKind);
  const selfKill = detectSelfKill(command);
  if (selfKill) return `Error: ${selfKill} Use kill <pid> with the specific child process PID instead.`;
  const codeLoadCheck = detectCodeLoadingEnvSet(command);
  if (codeLoadCheck.blocked) return `Error: Setting ${codeLoadCheck.variable} is blocked — it can load arbitrary code into child processes.`;
  const argv0Check = detectBashArgv0Assignment(command);
  if (argv0Check.blocked) return `Error: ${argv0Check.reason}`;
  const bashpidCheck = detectBashpidAssignment(command);
  if (bashpidCheck.blocked) return `Error: ${bashpidCheck.reason}`;
  const forcePush = detectForcePushToProtected(command);
  if (forcePush) return `Error: ${forcePush}`;
  const secCheck = validateBashSecurity(command, { detachedMode: context.detachedMode, cwd: context.cwd });
  if (!secCheck.safe) return `Error: ${secCheck.message}`;
  const credWrite = detectCredentialPathWrite(command);
  if (credWrite.blocked) return `Error: blocked — ${credWrite.description} (credential path, not allowed)`;
  const sessionWrite = detectSessionTranscriptWrite(command);
  if (sessionWrite.blocked) return `Error: blocked — ${sessionWrite.description} (session transcript is protected)`;
  const exfil = _bashHooks.detectDataExfiltration(command);
  if (exfil.blocked) return `Error: blocked — ${exfil.reason} (data exfiltration risk)`;
  return null;
}

export const bashTool: ToolDefinition = {
  name: 'bash',
  // Getters so the env knob is read at advertise-time (every access), keeping the
  // schema/description in sync with AMI_DISABLE_BACKGROUND_TASKS without a restart.
  get description(): string {
    return defaultBashToolDescription();
  },
  get inputSchema(): ToolInputSchema {
    return buildBashInputSchema(isBackgroundTasksDisabled(), isSandboxEscapeDisabled());
  },
  isReadOnly: false,
  isConcurrencySafe: false,

  // Human-readable live-progress phrase (parity: the reference's getActivityDescription):
  // "Running <description|command>". Shown in a sub-agent's task_list progressSummary.
  getActivityDescription(input: Record<string, unknown>): string {
    return describeToolActivity('bash', input) ?? 'Running command';
  },
  // Per-invocation read/search/list classification from the actual command (parity:
  // the reference's isSearchOrReadCommand → isSearchOrReadBashCommand), so a read-only
  // shell command (`cat`, `grep`, `ls`) collapses in live progress while a mutation
  // stays visible.
  isSearchOrReadCommand(input: Record<string, unknown>) {
    return classifyBashAccess(typeof input?.command === 'string' ? input.command : '');
  },
  // The resolved timeout this foreground command will be killed at (parity: the reference's
  // timeoutMs threaded into shell progress/result UI). Surfaced by the executor on a
  // long-running call's live progress so the user can see how close the command is to
  // its timeout boundary. Honors the per-call `timeout` plus BASH_DEFAULT_TIMEOUT_MS /
  // BASH_MAX_TIMEOUT_MS exactly as execute() does, via the shared resolveBashTimeout.
  getProgressBudgetMs(input: Record<string, unknown>): number | undefined {
    return resolveBashTimeout(input?.timeout);
  },

  // Refuse a command that execute() would hard-block BEFORE the permission prompt, so the
  // user is never asked to approve something that will be refused anyway (the card used
  // to show, the user said yes, and only then was the command blocked).
  async validateInput(input: Record<string, unknown>, context: ToolContext): Promise<ToolValidationResult> {
    const blocked = bashPreflightBlock(input.command, context);
    return blocked === null
      ? { result: true }
      : { result: false, message: blocked.replace(/^Error: /, ''), errorCode: 1 };
  },

  async execute(
    input: Record<string, unknown>,
    context: ToolContext,
  ): Promise<ToolResult> {
    let command = input.command as string;
    // Accept `command_description` as alias for `description` — models sometimes use the wrong name
    if (input.command_description && !input.description) {
      input.description = input.command_description;
    }
    const timeout = resolveBashTimeout(input.timeout);

    if (!command || command.trim().length === 0) {
      return { output: 'Error: command must not be empty.', isError: true };
    }

    // Join backslash-newline continuations before all checks so split
    // commands like r\<NL>m can't evade detection.
    command = joinLineContinuations(command);

    // Pre-execution normalization (runs BEFORE every security check so the checks
    // see exactly what will execute): drop a redundant `cd <cwd> && ` prefix,
    // collapse the double-escaped `find -exec \;` terminator, and rewrite
    // Windows `>nul` redirects to `/dev/null`.
    command = normalizeBashInput(command, context.cwd);

    // Nuclear command blocklist — un-bypassable, runs before ALL other checks.
    // No flag, mode, or env var can disable this. Even --yolo cannot override it.
    const nuclear = detectNuclearCommand(command);
    if (nuclear.blocked) {
      return { output: nuclearBlockOutput(nuclear, command), isError: true };
    }

    // TOCTOU-safe working-directory resolution with delete-recovery: realpath the
    // cwd (no separate existsSync pre-check) and, if it was deleted out from under
    // the session, recover to the launch directory rather than failing closed.
    const resolvedCwd = resolveWorkingDirectory(context.cwd);
    if (!resolvedCwd) {
      return {
        output: `Error: working directory "${context.cwd}" does not exist. It may have been deleted or moved. Use /add-dir to set a new working directory.`,
        isError: true,
        // Discriminate a pre-spawn setup failure (the shell never ran) from a
        // command that ran and exited non-zero/timed out, so callers can treat it
        // as a tooling fault rather than a command result. Parity: the reference's
        // dedicated preSpawnError result field (ShellCommand.createFailedCommand).
        metadata: { preSpawnError: 'cwd-missing' },
      };
    }
    let cwdResetNote: string | null = null;
    if (resolvedCwd.dir !== context.cwd) {
      if (resolvedCwd.recovered) {
        cwdResetNote =
          `Shell cwd was reset to ${resolvedCwd.dir} — the previous working directory ` +
          `"${context.cwd}" no longer exists (it may have been deleted or moved).`;
      }
      // Persist the resolved/recovered directory for the rest of this call so
      // path resolution, sandbox config, and the spawn all use it consistently.
      context.cwd = resolvedCwd.dir;
    }

    const commitKind = detectGitCommitKind(command);
    if (commitKind) {
      return { output: gitCommitBlockOutput(commitKind), isError: true };
    }

    if (context.detachedMode) {
      const discard = detectDetachedGitDiscard(command, context.cwd);
      if (discard) {
        return { output: `Error: ${discard}`, isError: true };
      }
    }

    // Bare-repository attack guard: a git invocation in a cwd that carries
    // bare-repo indicators (HEAD/objects/refs without a valid .git/HEAD) would
    // let git execute attacker-planted hooks from cwd. Block it before running.
    if (commandInvokesGit(command) && isCurrentDirectoryBareGitRepo(context.cwd)) {
      return {
        output:
          'Error: refusing to run git — the working directory has bare-repository indicators ' +
          '(HEAD, objects/, or refs/ present without a valid .git/HEAD). Git would treat this ' +
          'directory as a bare repo and may execute hook scripts planted here. Remove the stray ' +
          'bare-repo files or run git from a legitimate repository.',
        isError: true,
      };
    }

    const selfKill = detectSelfKill(command);
    if (selfKill) {
      return {
        output: `Error: ${selfKill} Use kill <pid> with the specific child process PID instead.`,
        isError: true,
      };
    }

    const codeLoadCheck = detectCodeLoadingEnvSet(command);
    if (codeLoadCheck.blocked) {
      return { output: `Error: Setting ${codeLoadCheck.variable} is blocked — it can load arbitrary code into child processes.`, isError: true };
    }

    const argv0Check = detectBashArgv0Assignment(command);
    if (argv0Check.blocked) {
      return { output: `Error: ${argv0Check.reason}`, isError: true };
    }

    const bashpidCheck = detectBashpidAssignment(command);
    if (bashpidCheck.blocked) {
      return { output: `Error: ${bashpidCheck.reason}`, isError: true };
    }

    const forcePush = detectForcePushToProtected(command);
    if (forcePush) {
      return { output: `Error: ${forcePush}`, isError: true };
    }

    const secCheck = validateBashSecurity(command, { detachedMode: context.detachedMode, cwd: context.cwd });
    if (!secCheck.safe) {
      return {
        output: `Error: ${secCheck.message}`,
        isError: true,
      };
    }

    const credWrite = detectCredentialPathWrite(command);
    if (credWrite.blocked) {
      return { output: `Error: blocked — ${credWrite.description} (credential path, not allowed)`, isError: true };
    }

    const sessionWrite = detectSessionTranscriptWrite(command);
    if (sessionWrite.blocked) {
      return { output: `Error: blocked — ${sessionWrite.description} (session transcript is protected)`, isError: true };
    }

    const exfil = _bashHooks.detectDataExfiltration(command);
    if (exfil.blocked) {
      return { output: `Error: blocked — ${exfil.reason} (data exfiltration risk)`, isError: true };
    }

    // parseOptionalBool: providers serialize booleans as strings; a naive truthy
    // check would background on the STRING "false". Strict parse also REJECTS a
    // malformed flag (e.g. "yes"/1) instead of silently treating it as false, so
    // the model learns its arg was wrong (parity: semanticBoolean leaves non-
    // boolean-ish input for schema rejection). Shared with task.ts.
    const ribParsed = parseOptionalBool(input.run_in_background, 'run_in_background');
    if ('error' in ribParsed) {
      return { output: `Error: ${ribParsed.error}`, isError: true };
    }
    // When background tasks are disabled (AMI_DISABLE_BACKGROUND_TASKS), force the
    // command to run in the foreground even if the model still requested a
    // background run — the capability is fully off (parity: the reference runs such
    // commands in the foreground when CLAUDE_CODE_DISABLE_BACKGROUND_TASKS is set).
    const runInBackground = ribParsed.value && !isBackgroundTasksDisabled();
    const sleepBlock = detectBlockedSleep(command, runInBackground, !!input.timeout);
    if (sleepBlock) return { output: `Error: ${sleepBlock}`, isError: true };

    // [FUNCTIONAL CHANGE] Simulated sed in-place edit (_simulatedSedEdit parity).
    // A lone `sed -i 's/…/…/' file` is semantically a FILE EDIT: the permission
    // prompt already renders a before → after diff computed in-memory via
    // applySedSubstitution (common/src/permission-preview.ts). Running the real
    // `sed` binary afterwards could write bytes that differ from that previewed
    // diff (sed-vs-JS-regex divergence). To GUARANTEE the write equals what the
    // user approved, perform the SAME in-memory substitution and write it directly
    // — the identical exactness guarantee as the reference's SedEditPermissionRequest
    // `_simulatedSedEdit` (the approved write uses the JS-computed newContent, not a
    // re-run of sed). Only faithful, single-file, foreground substitutions take this
    // path (applySimulatedSedEdit returns null otherwise → the real binary runs).
    // Container mode is excluded so file writes stay inside the container's isolated
    // mount rather than touching the host directly.
    if (!runInBackground && context.sandbox?.mode !== 'container') {
      const simulated = applySimulatedSedEdit(command, context.cwd);
      if (simulated) {
        // Real `sed -i` prints nothing on success, so the output is empty; the
        // metadata flag makes the simulated path observable (introspection) and
        // mirrors file_edit's `filePath` result key.
        return {
          output: '',
          metadata: { sedSimulatedEdit: true, filePath: simulated.filePath },
        };
      }
    }

    // Non-blocking advisories derived from the original command string. Computed
    // before injectFindMaxdepth rewrites `command`, appended to the final output
    // so the model sees them (force push → remote-history warning; cd+git → bare
    // repository attack warning). Protected-branch force pushes are already
    // hard-blocked above, so detectForcePushAdvisory only fires for the rest.
    const forcePushAdvisory = detectForcePushAdvisory(command);
    const compoundCdGitAdvisory = detectCompoundCdGit(command);

    command = injectFindMaxdepth(command);

    const readOnly = isReadOnlyBashCommand(command);

    const effectiveCwd = context.cwd;
    if (isCacheableReadOnly(command)) {
      const cached = _bashCache.get(command, effectiveCwd);
      if (cached !== null) return { output: cached, metadata: { readOnly: true, cached: true } };
    }

    // Resolve the isolation backend BEFORE any execution path (foreground or
    // background) so container mode cannot be escaped. In container mode EVERY
    // command runs inside a container whose only writable mount is the project
    // dir; if Docker is unavailable we fail closed and never touch the host.
    // dangerouslyDisableSandbox cannot override enforced container mode.
    //
    // Session environment: prepend the persisted env script (parent-supplied
    // CLAUDE_ENV_FILE/AMI_ENV_FILE + per-hook env fragments) so venv/conda
    // activation and exported vars survive across separate, stateless bash
    // invocations (the reference `sessionEnvironment` parity). [FUNCTIONAL CHANGE]
    // The script is folded into the EXECUTED command only; the display `command`
    // is left untouched so transcripts/output stay clean.
    const sessionEnvScript = await getSessionEnvironmentScript(context.sessionId);
    // Harden a simple PowerShell invocation to the `-NoProfile -NonInteractive
    // -NoLogo -EncodedCommand` form at EXECUTION time only (display `command` stays
    // the readable original). [FUNCTIONAL CHANGE] Parity: the reference pwsh parser.
    const hardenedCommand = rewritePwshInvocation(command);
    // Opt-in (AMI_SEARCH_SHADOW): prepend a preamble that shadows bare grep/find
    // with GrepTool-matching defaults. Folded into the EXECUTED command only, like
    // the session env script, so transcripts/output stay clean. [FUNCTIONAL CHANGE]
    const searchShadow = isSearchShadowEnabled() ? buildSearchShadowPreamble() : '';
    const preamble = [sessionEnvScript, searchShadow].filter(Boolean).join('\n');
    const commandToRun = preamble ? `${preamble}\n${hardenedCommand}` : hardenedCommand;
    let effectiveCommand: string;
    // Surfaced when the host sandbox degraded to resource-limits-only while a
    // network/filesystem carve-out was explicitly requested (see
    // describeSandboxFallbackWarning) — appended to the command output below so the
    // lost protection is not silent.
    let sandboxFallbackAdvisory: string | null = null;
    // PARITY (CLAUDE_CODE_BASH_SANDBOX_SHOW_INDICATOR → SandboxedBash): when the
    // indicator knob is on and the command is actually sandboxed, the user-facing
    // name becomes `SandboxedBash` and a visible `[SandboxedBash]` marker is
    // prefixed to the output. Default OFF → stays `Bash` and output is unchanged.
    let sandboxDisplayName = 'Bash';
    // PARITY (sandbox.enabledPlatforms): when the current platform is excluded,
    // the sandbox (container OR host) is disabled entirely and the command runs
    // on the host — undefined=all, []=none, else a membership test. Gates both
    // backends so container mode does not hard-fail on an unsupported platform.
    const platformSandboxEnabled = isSandboxPlatformEnabled(context.sandbox?.enabledPlatforms);
    if (context.sandbox?.mode === 'container' && platformSandboxEnabled) {
      // Pass the abort signal so a user Ctrl-C during a hung daemon probe is
      // honored instead of blocking for the full probe timeout.
      const availability = getDockerAvailability({ signal: context.abortSignal });
      if (!availability.available) {
        return {
          output:
            'Error: SANDBOX REQUIRED — bash is configured to run only inside a container '
            + '(sandbox mode=container) but ' + describeDockerUnavailable(availability) + '. '
            + 'Refusing to run on the host. Change the sandbox policy to run without a container.',
          isError: true,
        };
      }
      effectiveCommand = wrapWithDocker(commandToRun, context.cwd, {
        image: context.sandbox.image || DEFAULT_DOCKER_IMAGE,
        projectDir: context.sandbox.projectDir || context.cwd,
        allowNetwork: context.sandbox.allowNetwork !== false,
        // PARITY: thread the granular filesystem/network carve-outs into the
        // container backend (previously honored only by the unshare backend), so
        // deny-write (config/skill escape guard), deny-read, extra writable mounts
        // (/add-dir, worktree main .git) and the Unix-socket allowlist apply in
        // container mode too.
        denyWritePaths: context.sandbox.filesystem?.denyWrite,
        denyReadPaths: context.sandbox.filesystem?.denyRead,
        allowWritePaths: context.sandbox.filesystem?.allowWrite,
        allowUnixSockets: context.sandbox.network?.allowUnixSockets,
        // PARITY (per-host container egress): blackhole denied hosts + route through
        // the configured host egress proxy (previously honored only by the unshare
        // backend), so container-mode network control is no longer all-or-nothing.
        deniedHosts: context.sandbox.network?.deniedHosts,
        // PARITY (per-domain network allowlist): "network on, but only these
        // domains" — realized by an in-container iptables allowlist in the backend.
        allowedHosts: context.sandbox.network?.allowedHosts,
        httpProxyPort: context.sandbox.network?.httpProxyPort,
        socksProxyPort: context.sandbox.network?.socksProxyPort,
        // PARITY (custom seccomp profile): thread the operator-supplied Docker
        // seccomp JSON profile into the container backend.
        seccompProfilePath: context.sandbox.seccomp?.profilePath,
      });
    } else {
      // coerceBool: providers serialize booleans as strings; a strict `=== true`
      // would silently keep the sandbox on for `dangerouslyDisableSandbox: "true"`.
      // Use the SAME coercion as run_in_background so both boolean flags behave
      // identically for string-serialized input.
      // PARITY (allowUnsandboxedCommands): when the policy sets it to exactly
      // false, the `dangerouslyDisableSandbox` escape hatch is COMPLETELY ignored
      // — every command must run sandboxed (a managed-deployment lockout).
      // The escape hatch is locked out by EITHER the per-config policy
      // (allowUnsandboxedCommands === false) OR the global env knob
      // (AMI_DISABLE_SANDBOX_ESCAPE) — both mirror the reference's
      // areUnsandboxedCommandsAllowed() policy boundary.
      const sandboxEscapeLocked = context.sandbox?.allowUnsandboxedCommands === false || isSandboxEscapeDisabled();
      const disableSandbox = sandboxEscapeLocked ? false : coerceBool(input.dangerouslyDisableSandbox);
      // Global host-sandbox off-switch (parity: isSandboxingEnabled): the env knob
      // or `sandbox.enabled === false` disables the lightweight auto-wrap entirely,
      // so a trigger-pattern match no longer forces the unshare backend on. The
      // platform/off-switch/default-deny/exemption gating lives in the SINGLE
      // canonical `commandWillBeHostSandboxed` (shared with the permission layer's
      // autoAllowBashIfSandboxed host-mode path), so the "will this be sandboxed"
      // decision has one home. `disableSandbox` (a per-call input) is handled here.
      const useSandbox = !disableSandbox && commandWillBeHostSandboxed(command, {
        excludedCommands: context.sandboxExcludedCommands,
        enabledPlatforms: context.sandbox?.enabledPlatforms,
        enabled: context.sandbox?.enabled,
        shouldUseSandboxImpl: _bashHooks.shouldUseSandbox,
      });
      // PARITY (failIfUnavailable / allowUnsandboxedFallback): if the command must
      // be sandboxed but the host backend cannot actually start, a hard gate
      // (`failIfUnavailable`, or `allowUnsandboxedFallback === false`) REFUSES the
      // run instead of silently degrading to the weaker ulimits-only path.
      if (
        useSandbox
        && (context.sandbox?.failIfUnavailable === true || context.sandbox?.allowUnsandboxedFallback === false)
      ) {
        const validation = validateSandboxEnabled({ failIfUnavailable: true });
        if (!validation.valid) {
          return {
            output:
              'Error: SANDBOX REQUIRED — bash is configured to refuse unsandboxed commands '
              + '(sandbox.failIfUnavailable / allowUnsandboxedFallback=false) but the host sandbox '
              + 'cannot start: ' + (validation.error ?? 'unavailable') + '. '
              + 'Refusing to run unsandboxed.',
            isError: true,
          };
        }
      }
      // Thread the policy's network/filesystem carve-outs (deny/allow hosts, unix
      // sockets, proxy ports, deny-read/deny-write with allow-read/allow-write
      // re-opens, CC `~`/`//`/relative path normalization) into
      // the HOST unshare backend too — previously honored only by the container
      // backend (see wrapWithDocker above), so the host sandbox silently ignored
      // every configured restriction. hostSandboxConfigFromPolicy yields {} when
      // no carve-outs are set, preserving the prior defaults.
      const hostCfg = hostSandboxConfigFromPolicy(context.sandbox, context.cwd);
      effectiveCommand = useSandbox
        ? _bashHooks.wrapWithSandbox(commandToRun, context.cwd, hostCfg)
        : commandToRun;
      // When the command IS sandboxed but the host backend silently degraded to
      // the weaker ulimits-only path, surface which REQUESTED carve-outs are now
      // unenforced (null when the full namespace sandbox is in use or no carve-out
      // was requested).
      if (useSandbox) sandboxFallbackAdvisory = _bashHooks.describeSandboxFallbackWarning(hostCfg);
      // PARITY (sandbox indicator): resolve the user-facing name for this run —
      // `SandboxedBash` only when the knob is on AND the command is sandboxed.
      sandboxDisplayName = sandboxBashDisplayName(useSandbox);
    }

    if (runInBackground && context.processManager) {
      const desc = (input.description as string) || extractBashCommentLabel(command) || command.slice(0, 80);
      // [functional parity] coerce a numeric-string timeout, honor the env knob,
      // and reject NaN/non-positive env values (see resolveBackgroundTimeoutMs).
      const bgTimeoutMs = resolveBackgroundTimeoutMs(input.timeout);
      // A model-requested 'monitor' kind opts a streaming command out of the stall
      // watchdog and gives it stream-ended completion wording. Any other value
      // (incl. the default/absent) is a plain 'bash' task. Parity: the reference's
      // BashTaskKind threaded through the spawn input.
      const backgroundKind = input.background_kind === 'monitor' ? 'monitor' as const : undefined;
      const taskId = context.processManager.spawn(effectiveCommand, {
        cwd: context.cwd,
        description: desc,
        env: buildSubprocessEnv(context),
        timeoutMs: bgTimeoutMs,
        ...(backgroundKind ? { kind: backgroundKind } : {}),
        // Record the owning agent so the shell is reaped if that agent exits first
        // (zombie prevention — see ProcessManager.killTasksForAgent).
        agentId: context.agentId,
        // Cooperative cancellation (parity: the reference Shell.ts abortSignal): a
        // turn abort kills the background shell; an abort whose reason is 'interrupt'
        // is a soft interrupt that leaves the shell running to be backgrounded.
        ...(context.abortSignal ? { signal: context.abortSignal } : {}),
        // File mode (AMI_BASH_OUTPUT_FILE_MODE): route stdout+stderr straight to the
        // output fd so the firehose bypasses the JS heap (parity: the reference TaskOutput
        // stdoutToFile). Opt-in; default pipe mode keeps the separable stderr tail.
        ...(isBashOutputFileModeEnabled() ? { fileMode: true } : {}),
      });
      const task = context.processManager.get(taskId);
      return {
        output: `[background: true]\nBackground task started.\n  Task ID: ${taskId}\n  PID: ${task?.pid ?? 'unknown'}\n  Command: ${command}\n  Timeout: ${Math.round(bgTimeoutMs / 1000)}s\n\nUse task_output({ task_id: "${taskId}" }) to check status and output.\nUse task_kill({ task_id: "${taskId}" }) to stop it.\nUse task_list() to see all background tasks.`,
        isError: false,
        // The model EXPLICITLY requested run_in_background — tag it so callers can
        // distinguish a user/model-intended background task from an auto-moved one
        // (the timeout path sets `assistantAutoBackgrounded`). Parity: the reference's
        // ExecResult `backgroundedByUser` vs assistant auto-background discriminator.
        metadata: { backgrounded: true, backgroundedByUser: true, taskId },
      };
    }

    // Assistant/detached blocking budget: in detached mode an operator-set
    // BASH_ASSISTANT_BLOCKING_BUDGET_MS caps how long a foreground command may
    // block the main agent before it is auto-moved to the background (the command
    // keeps running). Only lowers the foreground ceiling; the normal per-call/
    // default timeout still applies when the knob is unset or already smaller.
    const assistantBudget = context.detachedMode ? resolveAssistantBlockingBudget() : undefined;
    const foregroundTimeout = assistantBudget !== undefined ? Math.min(timeout, assistantBudget) : timeout;

    const result = await execCommandWithForkRetry(effectiveCommand, {
      cwd: context.cwd,
      timeout: foregroundTimeout,
      abortSignal: context.abortSignal,
      env: buildSubprocessEnv(context),
      onData: context.onProgress ? (chunk) => context.onProgress!(chunk) : undefined,
      // Persist the COMPLETE stdout to disk so a large build/test log can be
      // read back in full (including the middle the in-memory head+tail window
      // drops) — see the fullOutputPath handling at the spill site below.
      persistFullOutput: true,
    });

    // Fold before any return. A failing suite is an error result, and the
    // engine stores error output without the normal length cap.
    const presented = presentCommandOutput(command, result.stdout, result.stderr);

    if (result.exitCode === null && !presented.stdout && presented.stderr === 'Aborted') {
      return { output: 'Command aborted.', isError: true };
    }

    if (result.exitCode === null) {
      if (context.abortSignal?.aborted) {
        return {
          output: formatOutput(presented.stdout, presented.stderr, null, 'Command aborted.'),
          isError: true,
        };
      }
      const combinedOutput = presented.stdout + presented.stderr;
      if (looksLikeHungPrompt(combinedOutput)) {
        const lastLine = combinedOutput.trim().split('\n').pop();
        return {
          output: `Command appears to be waiting for interactive input. Last line: "${lastLine}"\nSuggestion: Use 'echo y | ${command}' or 'yes | ${command}' to auto-respond, or run with run_in_background: true.`,
          isError: true,
        };
      }
      // Auto-move a long-running foreground command to the background so the
      // session stays responsive — but NOT for commands that must never be
      // auto-backgrounded (a bare `sleep` that times out is a pointless process
      // to keep alive; it falls through to a plain timeout error below). Parity:
      // the reference gates this behind isAutobackgroundingAllowed / shouldAutoBackground.
      if (context.processManager && isAutobackgroundingAllowed(command)) {
        const taskId = context.processManager.spawn(effectiveCommand, {
          cwd: context.cwd,
          description: `[auto-bg] ${extractBashCommentLabel(command)?.slice(0, 60) ?? command.slice(0, 60)}`,
          env: buildSubprocessEnv(context),
          agentId: context.agentId,
          // Honor file mode for auto-backgrounded foreground commands too, so the
          // routing is consistent regardless of how a task entered the background.
          ...(isBashOutputFileModeEnabled() ? { fileMode: true } : {}),
        });
        const bgTask = context.processManager.get(taskId);
        return {
          output: sanitizeToolOutput(
            formatTimeoutBackgroundOutput(presented.stdout, presented.stderr, foregroundTimeout, taskId, {
              detachedMode: context.detachedMode === true,
              outputPath: bgTask?.outputPath,
            }),
          ),
          // Surface that a long foreground command was auto-backgrounded so the
          // agent loop / introspection can see it happened. In detached/assistant
          // mode this is the "assistant blocking budget" auto-background.
          metadata: {
            backgrounded: true,
            taskId,
            ...(context.detachedMode ? { assistantAutoBackgrounded: true } : {}),
          },
        };
      }
      return {
        output: sanitizeToolOutput(formatOutput(presented.stdout, presented.stderr, null, `Command timed out after ${formatDuration(foregroundTimeout)}.`)),
        isError: true,
      };
    }

    // If a successful command printed a base64 image data URI (a screenshot,
    // chart/plot generator, or `… | base64 --to-data-uri`), surface it as a real
    // image block instead of letting spillToolText truncate the base64 into a
    // corrupt text blob. Emits the same JSON the engine already parses
    // (parseImageToolOutput), so no extra engine wiring is required.
    if (result.exitCode === 0) {
      const imageOutput = await maybeBuildShellImageOutput(presented.stdout);
      if (imageOutput !== null) {
        // NOT run through sanitizeToolOutput: the output is machine-parsed JSON
        // whose base64 payload must stay byte-exact (credential/ANSI redaction
        // would corrupt it). The payload is restricted to base64 chars by the
        // data-URI matcher, so it carries no secrets or escape sequences.
        return { output: imageOutput, isError: false, metadata: { readOnly } };
      }
    }

    // Already folded. Spill only non-suite output that is still over the cap.
    const bashMaxChars = context.outputBudget?.bashMaxChars ?? resolveBashMaxOutput();
    // When the shell layer persisted the COMPLETE stdout to disk (output
    // overflowed the in-memory head+tail window), spill the FULL stdout — not the
    // middle-dropped in-memory copy — so the model can file_read every byte of a
    // large build/test log. Re-fold the raw stdout the same way presentCommandOutput
    // did so the spilled file is consistently formatted. Best-effort: fall back to
    // the in-memory preview if the temp file can't be read, and always remove it.
    let spillStdout = presented.stdout;
    if (result.fullOutputPath) {
      try {
        const rawFull = _bashHooks.readFileSync(result.fullOutputPath, 'utf8');
        spillStdout = presentCommandOutput(command, rawFull, '').stdout;
      } catch { /* fall back to the in-memory preview */ }
      try { _bashHooks.unlinkSync(result.fullOutputPath); } catch { /* already gone */ }
    }
    const spilled = spillToolTextWithMeta(context.cwd, 'bash', spillStdout, bashMaxChars);
    let stdout = spilled.text;
    // In container mode, explain a failure that was likely caused by sandbox
    // isolation (network off, or a host path not mounted inside the container) so
    // the model does not misdiagnose a blocked op as a real error.
    const rawStderr =
      context.sandbox?.mode === 'container'
        ? annotateStderrWithSandboxFailures(command, presented.stderr, {
            allowNetwork: context.sandbox.allowNetwork !== false,
            projectDir: context.sandbox.projectDir || context.cwd,
            ignoreViolations: context.sandbox.ignoreViolations,
          })
        : presented.stderr;
    // Plugin-install hints: a CLI/SDK may emit an `<ami-hint type="plugin" .../>`
    // tag on stderr. The tag is ALWAYS stripped so it never leaks to the model; when
    // AMI_PLUGIN_HINTS is enabled, surface a non-blocking install suggestion + record
    // it in metadata for introspection. Parity: the reference's stderr-hint recommendation.
    const pluginHintResult = processPluginHints(rawStderr);
    const stderr = pluginHintResult.stderr;

    // Compound/pipeline-aware silent-command detection (parity): every segment
    // must be a known no-output command, so a noisy later segment (`cp a b && ls`)
    // no longer gets a misleading affordance, while a broader silent set
    // (rmdir/chgrp/ln/…) now does.
    const noOutputExpected = isSilentBashCommand(command);
    if (noOutputExpected && !stdout.trim() && result.exitCode === 0) {
      stdout = '[Command completed successfully (no output expected)]';
    }

    let output = formatOutput(stdout, stderr, result.exitCode === 0 ? 0 : null);
    const chaining = detectCommandChaining(command);
    if (chaining.chained && chaining.count > 2) {
      output += '\n\n[Note: This command chains ' + chaining.count +
        ' commands via ' + chaining.operators.join(', ') +
        '. Consider using separate tool calls for better error handling and readability.]';
    }
    if (forcePushAdvisory) output += `\n\n[Warning: ${forcePushAdvisory}]`;
    if (compoundCdGitAdvisory) output += `\n\n[Warning: ${compoundCdGitAdvisory}]`;
    if (cwdResetNote) output += `\n\n[Warning: ${cwdResetNote}]`;
    if (sandboxFallbackAdvisory) output += `\n\n[Warning: ${sandboxFallbackAdvisory}]`;
    if (pluginHintResult.note) output += pluginHintResult.note;
    // PARITY (sandbox indicator): prefix the visible marker when the resolved
    // user-facing name is `SandboxedBash` (the reference's indicator-knob name switch).
    if (sandboxDisplayName !== 'Bash') output = `[${sandboxDisplayName}]\n${output}`;

    let exitCodeInfo: ExitCodeInfo | null = null;
    if (result.exitCode !== 0) {
      exitCodeInfo = interpretExitCode(command, result.exitCode);
      if (exitCodeInfo) output += `\n${exitCodeInfo.message}`;
      if (!exitCodeInfo?.isNonError) {
        const hint = diagnoseError(output);
        if (hint) output += `\n\n[Hint: ${hint}]`;
      }
    }

    const isRealError = result.exitCode !== 0 && !exitCodeInfo?.isNonError;
    const exitInfo = result.exitCode !== 0 ? `\n[exit code: ${result.exitCode}${exitCodeInfo ? ' ' + exitCodeInfo.message : ''}]` : '';
    output = sanitizeToolOutput(`${output}${exitInfo}`.trim());

    if (!isRealError && isCacheableReadOnly(command)) {
      _bashCache.set(command, effectiveCwd, output);
    } else if (!readOnly && !isRealError) {
      _bashCache.invalidateForCwd(effectiveCwd);
    }

    if (!isRealError && context.filesRead) {
      for (const fp of extractBashReadPaths(command, effectiveCwd)) {
        context.filesRead.add(fp);
      }
    }

    return {
      output,
      isError: isRealError,
      // A SPAWN_FAILURE_EXIT_CODE (126) from the shell layer means the child
      // process could not be started (pre-exec spawn 'error' event), not that a
      // command ran and failed — tag it so callers can distinguish a tooling
      // fault from a genuine non-zero exit. Parity: the reference's preSpawnError field.
      metadata: {
        ...(result.exitCode === SPAWN_FAILURE_EXIT_CODE
          ? { readOnly, preSpawnError: 'spawn-failure' }
          : { readOnly }),
        ...(pluginHintResult.recommendations.length ? { pluginHints: pluginHintResult.recommendations } : {}),
        // When stdout overflowed the inline cap, the full output was persisted to
        // disk; surface the path + byte size structurally so a programmatic caller
        // need not re-parse the banner. Parity: the reference's ExecResult
        // outputFilePath/outputFileSize (ShellCommand.ts #handleExit).
        ...(spilled.outputFilePath
          ? { outputFilePath: spilled.outputFilePath, outputFileSize: spilled.outputFileSize }
          : {}),
        // Headless terminal fold side-band: present ONLY when the renderer
        // actually collapsed control-heavy output, so an ordinary plain-log
        // command's metadata shape is unchanged. Lets a programmatic caller see
        // that the screen was flattened (and any OSC 7 cwd / OSC title / curses
        // alt-screen a human would have seen). Parity: Orca HeadlessEmulator.
        ...(presented.headless.used
          ? {
              headlessRender: {
                used: true,
                alternateScreen: presented.headless.alternateScreen,
                ...(presented.headless.cwd ? { cwd: presented.headless.cwd } : {}),
                ...(presented.headless.title ? { title: presented.headless.title } : {}),
              },
            }
          : {}),
      },
    };
  },
};
