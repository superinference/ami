// Split from bash.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { ToolContext, ToolResult } from '../types';
import { chainingAdvisory, dedicatedToolAdvisory } from './bash-advice';
import { getSessionEnvironmentScript } from '../session-environment';
import { SPAWN_FAILURE_EXIT_CODE } from '../utils/shell';
import { coerceBool, parseOptionalBool } from '../utils/coerce';
import {
  detectCredentialPathWrite,
  detectSessionTranscriptWrite,
  detectDataExfiltration,
  detectCodeLoadingEnvSet,
  detectNuclearCommand,
  detectBashArgv0Assignment,
  detectBashpidAssignment,
  sanitizeToolOutput,
  joinLineContinuations,
  commandInvokesGit,
} from './bash-security';
import {
  wrapWithSandbox,
  hostSandboxConfigFromPolicy,
  isSandboxPlatformEnabled,
  validateSandboxEnabled,
  describeSandboxFallbackWarning,
  sandboxBashDisplayName,
  commandWillBeHostSandboxed,
} from './bash-sandbox';
import {
  probeDockerAvailability,
  describeDockerUnavailable,
  annotateStderrWithSandboxFailures,
  wrapWithDocker,
  DEFAULT_DOCKER_IMAGE,
} from './docker-sandbox';
import { spillToolTextWithMeta } from './spill-output';
import { isReadOnlyBashCommand as isCacheableReadOnly, BashResultCache } from './bash-cache';
import { isBackgroundTasksDisabled, isSandboxEscapeDisabled } from './tool-gates';
import { applySimulatedSedEdit } from './bash-sed-parser';
import {
  buildSearchShadowPreamble,
  extractBashCommentLabel,
  extractBashReadPaths,
  injectFindMaxdepth,
  isBashOutputFileModeEnabled,
  isSearchShadowEnabled,
  looksLikeHungPrompt,
  normalizeBashInput,
  resolveAssistantBlockingBudget,
  resolveBashTimeout,
  rewritePwshInvocation,
} from './bash-strip-redundant-cd-prefix';
import {
  detectBlockedSleep,
  detectCompoundCdGit,
  detectForcePushAdvisory,
  detectForcePushToProtected,
  detectSelfKill,
  presentCommandOutput,
} from './bash-build-bash-input-schema';
import { buildSubprocessEnv, resolveBackgroundTimeoutMs, resolveBashMaxOutput } from './bash-subprocess-env';
import { formatOutput, formatTimeoutBackgroundOutput, maybeBuildShellImageOutput } from './bash-format-output';
import { diagnoseError, formatDuration, interpretExitCode } from './bash-interpret-exit-code';
import type { ExitCodeInfo } from './bash-interpret-exit-code';
import { _bashHooks } from './bash-hooks';
import { pipesTestRunnerOutput } from './test-log';
import {
  detectGitCommitKind,
  detectDetachedGitDiscard,
  execCommandWithForkRetry,
  gitCommitBlockOutput,
  isAutobackgroundingAllowed,
  isCurrentDirectoryBareGitRepo,
  isReadOnlyBashCommand,
  isSilentBashCommand,
  nuclearBlockOutput,
  processPluginHints,
  resolveWorkingDirectory,
  validateBashSecurityForMode,
} from './bash-command-prelude';

const _bashCache = new BashResultCache();

export async function executeBashTool(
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

const secCheck = validateBashSecurityForMode(command, context);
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
// A test run piped into another command (`npm test | tee log`) must fail when
// the tests fail, so such a pipeline runs with pipefail. Other pipes keep the
// last stage's status, so `cmd | head` is not turned into a failure.
const pipefail = process.platform !== 'win32' && pipesTestRunnerOutput(command);
const hardenedCommand = pipefail ? `set -o pipefail\n${rewritePwshInvocation(command)}` : rewritePwshInvocation(command);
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
  const availability = await probeDockerAvailability({ signal: context.abortSignal });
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
          + 'cannot start: ' + validation.error + '. '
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
  onData: context.onProgress ? (chunk: string) => context.onProgress!(chunk) : undefined,
  // Persist the COMPLETE stdout to disk so a large build/test log can be
  // read back in full (including the middle the in-memory head+tail window
  // drops) — see the fullOutputPath handling at the spill site below.
  persistFullOutput: true,
});

// Fold before any return. A failing suite is an error result, and the
// engine stores error output without the normal length cap.
const presented = presentCommandOutput(command, result.stdout, result.stderr, context.cwd);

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
      // A leading `# label` line cannot reach here: the newline after it fails the
      // security check, so the command text itself is the description.
      description: `[auto-bg] ${command.slice(0, 60)}`,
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
    spillStdout = presentCommandOutput(command, rawFull, '', context.cwd).stdout;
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
output += chainingAdvisory(command);
if (result.exitCode === 0) output += dedicatedToolAdvisory(command);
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
}
