// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as path from 'path';
import type { ToolContext } from '../types';
import { execCommand } from '../utils/shell';
import {
  detectNuclearCommand,
  detectCredentialPathWrite,
  detectSessionTranscriptWrite,
  detectCodeLoadingEnvSet,
  detectBashArgv0Assignment,
  detectBashpidAssignment,
  joinLineContinuations,
} from './bash-security';
import { validateBashSecurity } from './bash-security';
import { hasCommandSubstitution, splitCommandSubstitutions } from './bash-command-substitution';
import { parsePluginHintTags, stripPluginHintTags, evaluatePluginHint, formatPluginHintNote, type PluginRecommendationHint } from '../plugins';
import {
  FORK_RETRY_BASE_MS,
  FORK_RETRY_MAX,
  isBashForkExhaustion,
  isPluginHintsEnabled,
  normalizeBashInput,
  resolveOfficialMarketplaces,
} from './bash-strip-redundant-cd-prefix';
import type { GitCommitKind } from './bash-strip-redundant-cd-prefix';
import {
  DETACHED_GIT_DISCARD_MSG,
  detectForcePushToProtected,
  detectSelfKill,
  isShellMeta,
  tokenizeShell,
} from './bash-build-bash-input-schema';
import type { GitInvocation } from './bash-build-bash-input-schema';
import { normalizeBaseCommand } from './bash-interpret-exit-code';
import { _bashHooks, _pluginHintSession } from './bash-hooks';

export function isReadOnlyBashCommand(command: string): boolean {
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

export async function execCommandWithForkRetry(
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
    // `part` is trimmed and non-empty, so that token is never empty.
    const baseCommand = part.split(/\s+/)[0];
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
export function nuclearBlockOutput(nuclear: { reason?: string; suggestion?: string }, command: string): string {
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
export function gitCommitBlockOutput(commitKind: string): string {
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
  const secCheck = validateBashSecurityForMode(command, context);
  if (!secCheck.safe) return `Error: ${secCheck.message}`;
  const credWrite = detectCredentialPathWrite(command);
  if (credWrite.blocked) return `Error: blocked — ${credWrite.description} (credential path, not allowed)`;
  const sessionWrite = detectSessionTranscriptWrite(command);
  if (sessionWrite.blocked) return `Error: blocked — ${sessionWrite.description} (session transcript is protected)`;
  const exfil = _bashHooks.detectDataExfiltration(command);
  if (exfil.blocked) return `Error: blocked — ${exfil.reason} (data exfiltration risk)`;
  return null;
}

/** Modes in which the user said not to be asked: there substitutions and static redirects run once checked. */
const AUTONOMOUS_SHELL_MODES: ReadonlySet<string> = new Set(['auto-allow', 'bypassPermissions']);

/**
 * The bash security validators, with command substitution allowed in the autonomous modes. The validators refuse
 * every `$(…)` and backtick, since no rule can see what they run, which cost a yolo session a turn for each
 * `cd "$(git rev-parse --show-toplevel)"`. In auto-allow and bypassPermissions a substitution now runs when the
 * command around it passes the validators and every command inside it passes the whole preflight
 * ({@link bashPreflightBlock}: destructive commands, credential and transcript writes, exfiltration, nested
 * substitutions) as if it were run on its own. A command that cannot be split with certainty keeps the refusal, and
 * every other mode keeps it as before.
 *
 * The same modes also allow output and input redirection to a static path (`ls > files.txt`, `wc -l < data.csv`),
 * which the validators otherwise refuse in every mode: the permission layer judges each target (credential reads,
 * system-directory and config writes ask), and a target that is not a static path (`> $DEST`, `> ~/x`, `> *.conf`)
 * is still refused.
 */
export function validateBashSecurityForMode(command: string, context: ToolContext): { safe: boolean; message?: string } {
  const autonomous = AUTONOMOUS_SHELL_MODES.has(context._parentPermissionMode ?? '');
  const options = { detachedMode: context.detachedMode, cwd: context.cwd, allowStaticRedirects: autonomous };
  const result = validateBashSecurity(command, options);
  if (result.safe || !autonomous || !hasCommandSubstitution(command)) {
    return result;
  }
  const split = splitCommandSubstitutions(command);
  if (!split || split.inner.length === 0) return result;
  const outer = validateBashSecurity(split.outer, options);
  if (!outer.safe) return outer;
  for (const inner of split.inner) {
    const block = bashPreflightBlock(inner, context);
    if (block) return { safe: false, message: `inside a command substitution: ${block.replace(/^Error:\s*/, '')}` };
  }
  return { safe: true };
}

