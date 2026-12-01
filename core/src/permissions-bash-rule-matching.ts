// Split from permissions.ts (move-only). Implementation split across sibling modules.
export {
  wildcardMatch,
  matchPattern,
  matchRootedFileRulePattern,
} from './permissions-bash-wildcard-match';
export {
  SAFE_ENV_VARS,
  stripSafeEnvVars,
  stripEnvVarPrefix,
  PERMISSION_TOOL_ALIASES,
  normalizeToolName,
  getLegacyToolNames,
  toolPatternClass,
  isFilePatternTool,
  isBashPrefixTool,
  permissionRuleValueFromString,
  deriveWebFetchDomainRuleContent,
  getCustomValidation,
  validatePermissionRule,
  filterInvalidPermissionRules,
} from './permissions-bash-rule-validation';
export {
  matchBashPattern,
  bashCommandArgLeaksValue,
} from './permissions-bash-command-match';
