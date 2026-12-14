import { ToolDefinition, ToolContext, ToolInputSchema } from '../types';
import type { ToolValidationResult } from '../types';
import { classifyBashAccess, describeToolActivity } from './tool-activity-class';
import { isBackgroundTasksDisabled, isSandboxEscapeDisabled } from './tool-gates';
import { buildBashInputSchema } from './bash-build-bash-input-schema';
import { resolveBashTimeout } from './bash-strip-redundant-cd-prefix';
import { defaultBashToolDescription } from './bash-description';
import './test-log';
import '../utils/which';
import './bash/headless-output';
export { BASH_OUTPUT_FILE_MODE_ENV, FORK_RETRY_BASE_MS, FORK_RETRY_MAX, GIT_COMMIT_KINDS, HARDENED_PWSH_FLAGS, PLUGIN_HINTS_ENV, PLUGIN_HINT_MARKETPLACES_ENV, SEARCH_SHADOW_ENV, buildSearchShadowPreamble, collapseFindExecEscape, encodeUtf16LeBase64, extractBashCommentLabel, extractBashReadPathRefs, extractBashReadPaths, injectFindMaxdepth, isBashForkExhaustion, isBashOutputFileModeEnabled, isPluginHintsEnabled, isSearchShadowEnabled, normalizeBashInput, resolveAssistantBlockingBudget, resolveBashTimeout, resolveOfficialMarketplaces, rewritePwshInvocation, rewriteWindowsNullRedirect, stripEmptyLines, stripRedundantCdPrefix } from './bash-strip-redundant-cd-prefix';
export type { BashReadPathRef, GitCommitKind } from './bash-strip-redundant-cd-prefix';
export { applyCaBundleFanout, applyProxyFanout, buildBashInputSchema, detectBlockedSleep, detectCompoundCdGit, detectForcePushAdvisory, detectForcePushToProtected, detectSelfKill, parseSleepSeconds } from './bash-build-bash-input-schema';
export { diagnoseError, formatDuration, interpretExitCode, normalizeBaseCommand, truncateBashText } from './bash-interpret-exit-code';
export {
  BASH_MAX_OUTPUT_UPPER_LIMIT,
  SENSITIVE_ENV_SET,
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
export { _bashHooks, _resetPluginHintSessionForTest } from './bash-hooks';
export {
  isCurrentDirectoryBareGitRepo,
  processPluginHints,
  resolveWorkingDirectory,
  isSilentBashCommand,
  GIT_VALUE_OPTS,
  detectGitCommitKind,
  detectGitCommit,
  detectDetachedGitDiscard,
  isAutobackgroundingAllowed,
  bashPreflightBlock,
} from './bash-command-prelude';
import { bashPreflightBlock } from './bash-command-prelude';
import { executeBashTool } from './bash-execute';

export const bashTool: ToolDefinition = {
  name: 'bash',
  summary: 'Runs a shell command, in the sandbox when one is active.',
  get description(): string {
    return defaultBashToolDescription();
  },
  get inputSchema(): ToolInputSchema {
    return buildBashInputSchema(isBackgroundTasksDisabled(), isSandboxEscapeDisabled());
  },
  isReadOnly: false,
  isConcurrencySafe: false,
  getActivityDescription(input: Record<string, unknown>): string {
    return describeToolActivity('bash', input) ?? 'Running command';
  },
  isSearchOrReadCommand(input: Record<string, unknown>) {
    return classifyBashAccess(typeof input?.command === 'string' ? input.command : '');
  },
  getProgressBudgetMs(input: Record<string, unknown>): number | undefined {
    return resolveBashTimeout(input?.timeout);
  },
  async validateInput(input: Record<string, unknown>, context: ToolContext): Promise<ToolValidationResult> {
    const blocked = bashPreflightBlock(input.command, context);
    return blocked === null
      ? { result: true }
      : { result: false, message: blocked.replace(/^Error: /, ''), errorCode: 1 };
  },
  execute: executeBashTool,
};
