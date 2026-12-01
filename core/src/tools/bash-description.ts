// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { isBackgroundTasksDisabled, isGitInstructionsDisabled } from './tool-gates';
import { BASH_DESCRIPTION_TAIL } from './bash-build-bash-input-schema';
import { resolveBashMaxOutput } from './bash-subprocess-env';

// Base description shared by every mode, up to (but not including) the git
// guidance. The git sentence and the background sentence are appended
// conditionally (see buildBashDescription) so an operator can suppress either.
const BASH_DESCRIPTION_BASE =
  'Execute a bash command. Use for running scripts, installing packages, compiling, git operations, and any shell task. '
  + 'IMPORTANT — prefer the dedicated tools over shell equivalents: read files with file_read (NOT cat/head/tail), '
  + 'edit files with file_edit (NOT sed/awk), search with grep/glob (NOT grep/rg/find), and write files with file_write '
  + '(NOT echo >/cat <<EOF). Communicate by writing text directly (NOT echo/printf to the shell). '
  + 'Use absolute paths. Quote paths with spaces. '
  // [functional parity] Affordance hint (the reference prompt.ts:L332): verify the
  // parent directory before creating files/dirs so a typo'd path fails loudly
  // instead of silently writing to the wrong place.
  + 'If a command will create new files or directories, first run `ls` to verify the parent directory exists and is the '
  + 'correct location. '
  + 'The working directory persists between commands, but shell state does NOT: each call runs in a fresh non-interactive '
  + 'shell that is not initialized from your profile (~/.bashrc/.zshrc), so a prior `cd`, exported variables, and your '
  + 'user-defined aliases/functions are unavailable in the next call — use absolute paths and chain dependent commands with &&. '
  // [functional parity] Working-directory stability guidance (the reference prompt.ts:L334):
  // keep the cwd stable across the session — prefer absolute paths and avoid `cd`,
  // using it only when the user explicitly asks.
  + 'Keep your working directory stable: prefer absolute paths and avoid `cd` — only `cd` when the user explicitly asks you to. '
  // [functional parity] Multiple-command guidance (the reference prompt.ts:L297-L302):
  // separate commands with `&&`/`;`, never newlines (newlines are fine only
  // inside quoted strings); run INDEPENDENT commands as parallel tool calls
  // rather than chaining them.
  + 'When issuing multiple commands, separate them with `&&` (stop on failure) or `;` (run regardless); do NOT use newlines '
  + 'to separate commands (newlines are OK inside quoted strings). '
  + 'If several commands are independent, prefer issuing them as parallel bash tool calls in a single message (e.g. run '
  + '`git status` and `git diff` as two parallel calls) instead of chaining with `&&`; chain only commands that genuinely '
  + 'depend on each other. '
  + 'Do not run interactive/blocking commands that wait for input (e.g. `git rebase -i`, `git add -i`, or anything that opens '
  + 'an editor or prompts for a password); they will hang. ';

// Git guidance, suppressed when git instructions are disabled (parity: the reference's
// prompt.ts shouldIncludeGitInstructions()/getCommitAndPRInstructions() gate,
// which drops the git/commit-PR section for deployments that don't want it).
const BASH_DESCRIPTION_GIT =
  'Git: `git commit` via bash is blocked — use the git_commit tool to commit. Never amend/--no-verify/force-push, and never '
  + 'commit unless explicitly asked. ';

// Background-task guidance, suppressed when background tasks are disabled so the
// model is never told about a capability that is turned off for this deployment.
const BASH_DESCRIPTION_BACKGROUND =
  ' For intentionally long tasks pass run_in_background: true; a command that overruns its timeout is automatically moved to '
  + 'the background so the session stays responsive. You will be notified when a background command finishes — do not poll it.';

/**
 * [functional parity] Output-truncation threshold surfaced to the model (the reference
 * PowerShellTool/prompt.ts:L121-L125 "If the output exceeds N characters, output
 * will be truncated"). AMI truncates bash output head+tail at the effective cap
 * ({@link resolveBashMaxOutput}, honoring BASH_MAX_OUTPUT_LENGTH), but never told
 * the model, so it could not plan around the limit. Computed at advertise-time so
 * the sentence always reflects the live knob.
 */
function describeOutputTruncation(): string {
  return ` Output longer than ${resolveBashMaxOutput()} characters (BASH_MAX_OUTPUT_LENGTH) is truncated (head + tail) `
    + 'before being returned to you; redirect very large output to a file and inspect it with file_read.';
}

/**
 * Model-facing bash description. When background tasks are disabled the
 * run_in_background guidance is dropped (parity: the reference's prompt.ts suppresses the
 * background usage note behind CLAUDE_CODE_DISABLE_BACKGROUND_TASKS). When git
 * instructions are disabled the git/commit sentence is dropped (parity: the reference's
 * shouldIncludeGitInstructions()/getCommitAndPRInstructions() gate).
 */
export function buildBashDescription(backgroundDisabled: boolean, gitDisabled = false): string {
  const head = BASH_DESCRIPTION_BASE + (gitDisabled ? '' : BASH_DESCRIPTION_GIT) + BASH_DESCRIPTION_TAIL;
  const withBg = backgroundDisabled ? head : head + BASH_DESCRIPTION_BACKGROUND;
  // Always surface the output-truncation threshold so the model can plan around it.
  return withBg + describeOutputTruncation();
}

/** Default getter wiring for the bash tool description (reads live env knobs). */
export function defaultBashToolDescription(): string {
  return buildBashDescription(isBackgroundTasksDisabled(), isGitInstructionsDisabled());
}