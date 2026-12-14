import 'node:path';
import { CHECK_IDS, fail } from './bash-security-strip-invisible-unicode';
import type { SecurityCheckResult } from './bash-security-strip-invisible-unicode';
import { evaluateBashSecurity } from './bash-security-evaluate-bash-security';

export { detectInvisibleUnicode, stripInvisibleUnicode } from './bash-security-strip-invisible-unicode';
export type { SecurityCheckResult } from './bash-security-strip-invisible-unicode';
export { stripHeredocBodies } from './bash-security-strip-heredoc-bodies';
export { containsVulnerableUncPath } from './bash-security-contains-vulnerable-unc-path';
export { MAX_SUBCOMMANDS_FOR_SECURITY_CHECK, getGlobBaseDirectory, isCredentialPath, validateMalformedTokenInjection } from './bash-security-get-glob-base-directory';
export type { NuclearCheckResult } from './bash-security-get-glob-base-directory';
export { POLICY_SOURCE_VARIABLES, detectBashArgv0Assignment, detectBashpidAssignment, detectDangerousRm, detectGitCredentialTheft, detectPs4TraceRce, extractInputRedirectionPaths } from './bash-security-extract-input-redirection-paths';
export { detectContainerEscape, detectDnsExfiltration, detectPersistenceCommands, detectPrivilegeEscalation } from './bash-security-detect-persistence-commands';
export { detectArchiveToolExecution, detectDestructiveTmux, detectNetworkManipulation, detectPackageManagerHijack, detectSourceExecution } from './bash-security-detect-source-execution';
export { detectArithmeticConditionalInjection, detectDangerousFindArgs, detectEvalLikeBuiltins, detectHomoglyphCommandName, detectTildeExpansionVariant, detectUnsafeHelpCommand, detectZshRegexConditional, escapeHarnessMarkerTags, sanitizeToolOutput, stripOsc8Hyperlinks } from './bash-security-detect-eval-like-builtins';
export { detectAssignmentTildeExpansion, detectGitWorktreeEscape, detectUnsafeFileCommand, expandHomeDirReferences } from './bash-security-detect-git-worktree-escape';
export { joinLineContinuations } from './bash-security-join-line-continuations';
export { SAFE_WRAPPERS, WRAPPER_VALUE_FLAGS, SRUN_VALUE_FLAGS, detectUnsafeWrapperFlags, stripSafeWrappers } from './bash-security-safe-wrappers';
export { isReadOnlySedCommand, validateUnicodeWhitespace, validateZshDangerousCommands, validateSedDangerous, validateASTCommands, segmentBaseCommand } from './bash-security-sed-ast-validation';
export { detectNuclearCommand } from './bash-security-detect-nuclear-command';
export { detectGhExfiltration, detectGitTransportExfiltration, detectDataExfiltration } from './bash-security-detect-data-exfiltration';
export { extractOptionValuePaths, commandTargetsCredentialPath, detectCredentialPathWrite, detectSessionTranscriptWrite, collectWriteTargets, collectCreateOrWriteTargets, commandTargetsSystemDir, extractCommandPaths } from './bash-security-extract-command-paths';
export { CODE_LOADING_VARIABLES, detectCodeLoadingEnvSet, detectDangerousDeclare } from './bash-security-code-loading-guards';
export { detectGitConfigRce, detectDangerousDd, detectBase64ShellPipe, detectEscapeObfuscation, detectAliasRedefinition } from './bash-security-detect-shell-guards';
export { detectShellStartupWrite, detectSelfProcessKill, detectGitInternalWrite, commandInvokesGit, detectArchiveExtractionWithGit, detectSymlinkCreateCompound, detectCdSensitiveDesync, detectPowerShellExecution } from './bash-security-detect-compound-guards';

export function validateBashSecurity(command: string, options?: { detachedMode?: boolean; worktreeIsolation?: boolean; relaxDetachedValidators?: boolean; platform?: NodeJS.Platform; cwd?: string }): SecurityCheckResult {
  try { return evaluateBashSecurity(command, options); } catch {
    return fail(CHECK_IDS.VALIDATOR_EXCEPTION, 'Command could not be safely analyzed (the safety validators threw) — blocked fail-closed');
  }
}

export { validateControlCharacters, validateCarriageReturn, validateIFSInjection, validateProcEnvironAccess, validateObfuscatedFlags, validateBraceExpansion, validateDangerousVariables, extractQuotedContent, stripSafeRedirections, isEscapedAtPosition, validateDanglingOperator, validateInvisibleUnicode, CHECK_IDS } from './bash-security-strip-invisible-unicode';
export { validateBackslashEscapedOperators, validateJqDangerous, validateNewlines, validateShellMetacharsInCommands } from './bash-security-strip-heredoc-bodies';
export { stripSafeHeredocSubstitutions, validateBackslashEscapedWhitespace, validateCommentQuoteDesync, validateQuotedNewline, validateMidWordHash, validateProcessSubstitution, validateBacktickInjection, validateShellQuoteBug, validateCommandSubstitution, validateRedirections, validateDevTcpUdpRedirects } from './bash-security-contains-vulnerable-unc-path';
export { validateDangerousRedirectTargets } from './bash-security-extract-input-redirection-paths';
export { SENSITIVE_ENV_RE, redactEnvVarsInOutput } from './bash-security-detect-eval-like-builtins';
