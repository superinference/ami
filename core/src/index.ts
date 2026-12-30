export { SessionManager, MAX_SESSION_READ_BYTES, isSessionPersistenceDisabled, isResumeAllProjectsEnabled, buildConversationChain, selectNewestLeaf, SESSION_KINDS, envSessionKind, isBgSession, checkSessionLock, isSessionLockHeldLocally, readSessionFence, assertSessionFence, SessionFenceError, loadMessagesFromTranscriptPath, readTranscriptForLoad, TRANSCRIPT_READ_CHUNK_SIZE, collectContentReplacements, forkContentReplacements, parsePrIdentifier, filterSessionsByPr, checkCrossProjectResume, deriveFirstPrompt, parseSessionIdentifier, matchWorktreeForProjectDir, toListEntryAgent, sha256Hex, applyFileContribution, agentContributionRatio, writeResumePointer, readResumePointer, clearResumePointer, RESUME_POINTER_FILE, RESUME_POINTER_TTL_MS, isSessionCleanupEnabled, isHousekeepingDue, maybeRunDailyHousekeeping, HOUSEKEEPING_PERIOD_MS, HOUSEKEEPING_MARKER_FILE, HOUSEKEEPING_LOCK_SUBDIR, LITE_READ_BUF_SIZE, INITIAL_ENRICH_COUNT, SKIP_PRECOMPACT_THRESHOLD, unescapeJsonString, extractJsonStringField, extractLastJsonStringField, SESSION_SKIP_REASONS } from './session';
export type { SessionKind, PrFilter, CrossProjectResumeResult, ParsedSessionIdentifier, SessionSkipReason } from './session';
export type { Session, SessionAgentIdentity, SessionListEntry, SessionMetaLite, SessionListDiagnostics, TurnInterruption, GetSessionMessagesOptions, TranscriptLoadResult, LockInfo, SessionLockCheck, SessionLockPayload, SessionAcquisitionDecision, FileAttributionState, AttributionSnapshot, ResumePointer, ContentReplacementRecord, ContentReplacementEntry } from './session';
export { PROCESS_START_TIME_TOLERANCE_MS, mintSpawnToken, isPidPresent, computeStartTimeMs, readProcessStartTimeMsSync, captureProcessIdentitySync, probeProcessIdentitySync, isSafeToSteal, isProvenAlive } from './utils/process-identity';
export type {
  ProcessIdentity,
  ProcessIdentityField,
  ProcessLivenessOutcome,
  ProcessIdentityProbe,
  ProcessProbeDeps,
  ProcessProbeAsyncDeps,
} from './utils/process-identity';
export { streamChatCompletion, streamChatCompletionWithRetry, inferProviderFromApiKey, resolveContextWindow, buildRepairToolCall, describeProviders, describeAnthropicBetas, idleInteractiveAuthStatus } from './provider';
export type { ProviderDescriptor, AnthropicBetaDescriptor, InteractiveAuthStatus } from './provider';
export { createDefaultTools } from './tools';
export { skillTool, filterToolsForSkill, resolveSkillTarget, SKILL_MAX_RESULT_CHARS } from './tools/skill';
export type { SkillResolution } from './tools/skill';
export { MemoryManager, matchesPaths, sanitizeMemoryContent, MEMORY_TYPES, MEMORY_SOURCE_LEVELS, truncateEntrypointContent, MAX_ENTRYPOINT_LINES, MAX_ENTRYPOINT_BYTES, MAX_MEMORY_FILES } from './memory';
export type { MemoryEntry, MemoryType, MemorySourceLevel, InstructionSource, MemoryPathScope, MemoryLoadSummary } from './memory';
export { consolidationLockPath, readLastConsolidatedAt, recordConsolidation, buildConsolidationPrompt, CONSOLIDATION_DEBUG_COMPONENT } from './memory-consolidation';
export type { AutoDreamConfig, ConsolidationGate, ConsolidationDebug, ConsolidationRunParams, ConsolidationStatus, ConsolidationTurn, ConsolidationProgress, ConsolidationScheduleReason, ConsolidationScheduleDecision, ConsolidationScheduler } from './memory-consolidation';
export { SNAPSHOT_UPDATE_RESOLUTIONS } from './agent-memory-snapshot';
export type { SnapshotMeta, SyncedMeta, SnapshotAction, SnapshotCheck, SnapshotUpdateResolution, SnapshotUpdateOutcome } from './agent-memory-snapshot';
export { detectSessionFileType, detectSessionPatternType, classifyToolSessionFileType, isMemoryFileAccess, countMemoryFileAccessFromEntries, isAutoManagedMemoryPattern, MEMORY_ACCESS_TOOL_NAMES } from './memory-file-detection';
export type { SessionFileType, MemoryDirs, MemoryAccessEntry, MemoryToolUseBlock } from './memory-file-detection';
export { sequential } from './utils/sequential';
export { sleep, withTimeout } from './utils/sleep';
export type { SleepOptions } from './utils/sleep';
export { boundedCall } from './utils/bounded-call';
export type { BoundedCallOptions } from './utils/bounded-call';
export { discoverPlugins, discoverPluginsDetailed, loadCommands, validateGitSource, parseGitRef, buildGitCloneArgs, assertPathWithinBase, resolvePluginDir, validatePluginManifest, GIT_NO_PROMPT_ENV, VALID_INSTALL_SCOPES, isENOENT, sanitizePluginIdSegment, generatePluginId, COMMAND_SOURCES, COMMAND_TYPES, isPluginAvailable, parsePluginSettings, isCommandEnabled, isCommandHidden, isCommandModelListable, redactSensitiveCommandArgs, registerCommandAliases, REDACTED_COMMAND_ARGS, normalizePluginSubdirPath, hashPluginSubdirPath, PLUGIN_OPTIONS_FILE, readPluginOptionValues, substituteUserConfigValues, buildPluginOptionEnv, PLUGIN_EDITABLE_SCOPES, formatPluginPathTraversalWarning, getPluginErrorMessage, PLUGIN_COMPONENTS, resolvePluginManifestHooks, COMMAND_SHELLS, parseCommandShell, PLUGIN_CAPABILITIES, isPluginCapability, canonicalizePluginCapabilities, PLUGIN_CAPABILITY_CONSENT, PLUGIN_HOST_METHOD_SPECS, gatePluginHostCall, PLUGIN_EXECUTION_TIERS, derivePluginExecutionTier, computePluginConsentFingerprint, PLUGIN_CONTENT_HASH_PATTERN, PLUGIN_COMMIT_PATTERN, DEFAULT_PLUGIN_TREE_HASH_IGNORE, hashPluginTree, pluginTreeHashMatches, verifyPluginTreeHash, PLUGIN_KILL_LIST_ENTRY_LIMIT, PLUGIN_KILL_LIST_FUTURE_SKEW_MS, parsePluginKillList, findKilledPlugin, isPluginKillListTooFarInFuture, emptyPluginLockfile, parsePluginLockfile, upsertPluginLock } from './plugins';
export type { PluginBundle, CommandDefinition, CommandMetadata, PluginCommandsMetadataContext, GitSourceValidation, PluginValidationResult, PluginValidationIssue, PluginLoadFailure, CommandSource, CommandType, CommandShell, PluginIdPrefix, PluginRequirements, PluginSettings, PluginAvailabilityContext, CommandScanDiagnostics, PluginUserConfigOption, PluginOptionSchema, PluginOptionValue, PluginOptionValues, PluginError, PluginComponent, ExtendedPluginScope, PersistablePluginScope, PluginScopeSource, PluginChannel, PluginRecommendation, PluginRecommendationHint, ManifestHooksOptions, PluginCapability, PluginGateErrorCode, PluginGateDecision, PluginHostMethodSpec, PluginGateSubject, PluginExecutionTier, PluginExecutionSubject, PluginAccessProfile, PluginAccessGrowth, PluginTreeHashOptions, PluginIntegrityResult, PluginKillListEntry, PluginKillList, PluginLockEntry, PluginLockfile } from './plugins';
// Skill/agent TYPES + arg-safety live in core (bare building blocks). The
// SkillManager (management) lives in common/src/skill-manager.ts.
export type { SkillDefinition, AgentDefinition, SkillManagerLike, EffortLevel, AgentValidationResult, AgentColorName, AgentMemoryScope, AgentIsolationMode, SkillUpdate, SkillImprovementSuggestion, PreloadedSkillsResult, FrontmatterShell, McpServerReadiness, SkillKind, AgentMemoryScopeOption, AgentMcpServerSpec, RawAgentMcpServers, ClassifiedAgentMcpServers, AgentCreationMethod, AgentCreationMethodOption } from './skills';
export { sanitizeSkillArgs, validateSkillArgs, MAX_SKILL_ARG_NAMES, MAX_SKILL_ARG_NAME_LENGTH, MAX_SKILL_ARG_VALUE_LENGTH, MAX_SKILL_ARG_TOTAL_CHARS, AGENT_SOURCES, getAgentSourceDisplayName, coerceDescriptionToString, EFFORT_LEVELS, parseEffort, parseArgumentNames, AGENT_PERMISSION_MODES, BUBBLE_PERMISSION_MODE, AGENT_DECLARABLE_PERMISSION_MODES, AGENT_COLORS, parseAgentColor, AGENT_MEMORY_SCOPES, parseMemoryScope, AGENT_ISOLATION_MODES, parseIsolationMode, parseBackgroundFlag, parseAgentSkills, parseAllowedAgentTypes, SAFE_SKILL_PROPERTIES, parseSkillAliases, isSkillEnabled, requiredEnvSatisfied, missingSkillArgumentMessage, getSkillFile, estimateSkillFrontmatterTokens, parseBooleanFlag, REDACTED_SKILL_ARGS, redactSkillArgs, isSkillHidden, skillUserFacingName, isSkillAvailableNonInteractive, buildPreloadedSkillsBlock, PRELOADED_SKILLS_HEADING, resolveSkillName, FRONTMATTER_SHELLS, isBuiltInAgent, formatAgentMemoryDimension, resolveAgentModelDisplay, formatAgentSkillsList, recommendedAgentMemoryScope, AGENT_CREATION_METHODS, parseAgentCreationMethod, agentCreationMethodOptions, requiredMcpServerReadiness, substituteNamedArgPlaceholders, contentReferencesArgName, skillPluginRoot, agentPluginRoot, skillKind, SKILL_KINDS, scopedToolAllowRules, mcpToolNamespacePrefix, isMcpToolOfServer, deriveMcpToolAllowlist, parseMcpServerWildcard, isBashToolAllowRule, allowlistGrantsBash, classifyAgentMcpServerSpecs } from './skills';
// Skill catalog types + path-safety for URL-based skill discovery.
export type { SkillCatalogIndex, SkillCatalogEntry, SkillTrustTier, SkillSource, InstalledSkillManifest, CatalogValidationResult, SkillSourcePolicy } from './skill-catalog';
export { SKILL_TRUST_TIERS, isSafeSegment, isSafeRelativePath, validateCatalogIndex, resolveSkillUrl, isHexSha256, isValidCatalogName, isValidGitRef, validateInstalledSkillManifest, INSTALLED_MANIFEST_SCHEMA_VERSION, compareSemver, satisfies, isAmiVersionCompatible, formatSkillSourceSuffix } from './skill-catalog';
export { findUnsafePatternReason, safeCompileRegex, DEFAULT_MAX_PATTERN_LENGTH } from './safe-regex';
// --- archive safety: ZIP reader with path/size/bomb guards + Unix-mode recovery ---
export { extractZip, isArchivePathSafe, ArchiveSafetyError, ARCHIVE_LIMITS } from './archive-safety';
export type { ExtractedEntry, ExtractResult, ArchiveLimits } from './archive-safety';
export { CostTracker, CacheMissDiagnostics, fingerprint, CACHE_MISS_CAUSES, estimateUsageCost, diffToolHashes, WEB_SEARCH_COST_PER_REQUEST, MIN_CACHE_MISS_TOKENS, PARTIAL_CACHE_BREAK_RATIO, formatPrice, formatModelPricing, getModelPricingString } from './cost-tracker';
export { diffStringLists, buildDiffableContent, createUnifiedPatch, writeCacheBreakDiff } from './cost-tracker';
export type { ExtendedUsageStats, CacheMissCause, CacheDiagRequest, ModelCostUsage, ToolSchemaDelta, CacheBreakCause, DiffableTool, ModelSpeed } from './cost-tracker';
export {
  resolveConfigDir, resolveCacheDir, migrateLegacyDataDir, migrateDeprecatedModelAlias, runStartupMigrations, formatStartupMigrationNotices, CURRENT_MIGRATION_VERSION, projectStateDir, projectSlug, MAX_SLUG_LENGTH, MAX_SESSION_ID_LENGTH, journalPathFor, subagentJournalPathFor,
  canonicalizePath, canonicalGitRoot,
  toReferenceToolName, toReferenceModelId, buildUsageFields,
  buildAssistantEntry, buildUserEntry, appendEntry, ndjsonSafeStringify,
  dashboardConfigPath, registerDataDir, maybeRegisterDataDir,
  AMI_TO_CLAUDE_TOOL, COMPAT_VERSION,
} from './reference-journal';
export type {
  JournalUsageInput, JournalUsage, JournalContentBlock, StructuredPatchHunk,
  AssistantEntry, AssistantEntryArgs, UserEntry, UserEntryArgs, ModelAliasMigration,
  StartupMigrationResult, StartupMigrationNoticeOptions,
} from './reference-journal';
export { PermissionManager, containsShellSubstitution, isBuildConfigFile, unwrapShellControlStructures } from './permissions';
export { FILE_ENCODINGS } from './tools/tool-utils';
export { boundMcpResponse, DEFAULT_MCP_MAX_RESPONSE_BYTES, MCP_TRANSPORTS, MCP_CLIENT_STATES, MCP_TERMINAL_ERROR_CODES, MCP_ELICITATION_ACTIONS, MCP_ELICITATION_MODES, MCP_LOG_LEVELS, McpRpcError, McpAuthError, MCP_URL_ELICITATION_REQUIRED_CODE, MAX_MCP_URL_ELICITATION_RETRIES, extractUrlElicitations } from './mcp/client';
export type { McpTransport, McpUrlElicitation, McpIdeSelection, McpIdeAtMention, McpSelectionPoint, McpSelectionChangedParams } from './mcp/client';
export { MCP_TASK_STATUS } from './mcp/client-task-follow';
export type { McpTaskStatus } from './mcp/client-task-follow';
export type { InProcessTransport } from './mcp/in-process-transport';
export { MCP_SERVER_STATES, matchMcpAutoAllow, isValidCallbackPort, resolveMcpOAuthRedirect } from './mcp/manager';
export type { McpServerState } from './mcp/manager';
export { createMcpResourceNoticeBuffer, formatResourceUpdateNotice } from './mcp/resource-update-notice';
export type { McpResourceUpdateNotice, McpResourceNoticeBuffer, McpResourceEventSource } from './mcp/resource-update-notice';
export { createMcpConnectionNoticeBuffer, formatMcpConnectionChange } from './mcp/connection-notice';
export type { McpConnectionChange, McpConnectionState, McpConnectionNoticeBuffer, McpConnectionEventSource } from './mcp/connection-notice';
export { getMcpServerLogPath, logMcpError, logMcpDebug, sanitizeMcpLogSegment, mcpLogDateStamp } from './mcp/log-sink';
export { classifyMcpToolForCollapse, normalizeCollapseToolName } from './mcp/classify-collapse';
export type { McpCollapseClass } from './mcp/classify-collapse';
export type { McpLogSinkOptions, McpErrorLogRecord, McpDebugLogRecord } from './mcp/log-sink';
export type { PermissionMode, PermissionRule, BashClassification, PermissionPromptHandler, PermissionPromptResult, DenyCheckResult, PermissionModeChange, PermissionModeChangeListener } from './permissions';
export type { AutoModeSafetyClassifier, AutoModeSafetyContext, AutoModeSafetyVerdict } from './permissions';
export {
  SpeculativeClassifierCache,
  raceWithGracePeriod,
  isHighConfidenceMatch,
  DEFAULT_SPECULATIVE_GRACE_MS,
  DEFAULT_SPECULATIVE_TTL_MS,
  PendingPromptLatch,
  DEFAULT_PROMPT_INTERACTION_GRACE_MS,
} from './speculative-classifier';
export type {
  SpeculativeBashClassifier,
  SpeculativeClassifierResult,
  SpeculativeConfidence,
  SpeculativeClassifierCacheOptions,
  GraceRaceOutcome,
  PendingPromptLatchOptions,
} from './speculative-classifier';
export { classifyError, friendlyErrorMessage, isGatewayRejection, ERROR_CATEGORIES, sanitizeMessageHTML, extractNestedErrorMessage, normalizeErrorMessage, parsePromptTooLongTokenCounts, getPromptTooLongTokenGap, parseMaxTokensContextOverflow, AbortError, makeAbortError, isAbort, API_ERROR_MESSAGE_PREFIX, startsWithApiErrorPrefix, isPromptTooLongMessage, classifySafetyCheckFailure, classifySubprocessError } from './error-classifier';
export type { ClassifiedError, ErrorCategory, SafetyClassifierFailure, SubprocessErrorReason, SubprocessErrorClassification } from './error-classifier';
export { FAULT_INJECTION_ENV, FAULT_DEFAULT_STATUS, parseFaultInjection, resetFaultInjection, consumeFault, makeInjectedError, maybeThrowFault } from './fault-injection';
export type { FaultKind, InjectedFault } from './fault-injection';
export { HookManager, sanitizeHookOutput, EventConcurrencyLimiter, MAX_CONCURRENT_PER_EVENT, HOOK_EVENTS, HOOK_CONFIG_TYPES, resolveHookTimeoutMs, combineHookAbort, HOOK_AGENT_DISALLOWED_TOOLS, isHttpHookUrlAllowed, interpolateHookHeaderEnv, sanitizeHeaderValue, formatHttpHookBlockedMessage, ERR_HTTP_HOOK_BLOCKED_ADDRESS, unwrapHookSpecificOutput, matchesHookIf, ELICITATION_ACTIONS, getHookEventMetadata, eventSupportsMatcher, formatHookMatcherLabel, sortMatchersByPriority, HOOK_SOURCE_PRIORITY, SESSION_START_SOURCES, isSessionStartSource, SESSION_END_REASONS, isSessionEndReason, SETUP_TRIGGERS, isSetupTrigger, hookContentLabel, getHookDisplayText, hookSourceDisplayString, hookSourceDescription, hookSourceHeader, hookSourceInline, formatStopHookSummaryMessage, shouldEmitHookLifecycle, ALWAYS_EMITTED_HOOK_EVENTS, HOOK_LIFECYCLE_OUTCOMES, classifyHookOutcome, computeHookId, startHookProgressInterval, HOOK_PROGRESS_INTERVAL_MS, HOOK_TIMING_DISPLAY_THRESHOLD_MS, normalizeMapKeyedHooks, parseFrontmatterHooks, substitutePluginRoot, substitutePluginData, resolvePluginDataDir, withFrontmatterHookPluginRoot, MAX_PENDING_HOOK_EVENTS, validatePromptRequest, parsePromptRequestLine, buildPromptResponse, serializePromptResponse, createPromptLineScanner } from './hooks';
export type { HookFn, HookContext, PreToolUseContext, PostToolUseContext, PreSamplingContext, HookDecision, PreToolUseHookFn, PostToolUseHookFn, PreSamplingHookFn, HookEvent, HookConfigType, HttpHookPolicy, HookEventMetadata, HookEventMetadataOpts, HookDescriptor, HookEventMatcherGroup, HookEventDescription, HookAuditRow, HookProgressEvent, StopHookSummary, StopHookInfo, SessionStartSource, SessionEndReason, SetupTrigger, HookConfigEntry, HookConfigFile, FunctionHook, FunctionHookCallback, RuntimeHookMeta, HookLifecycleEvent, HookLifecycleOutcome, PromptRequest, PromptRequestOption, PromptResponse, PromptRequestHandler, PromptLineScanner } from './hooks';
export { shouldSkipHookDueToTrust } from './hook-protection';
export { wildcardMatch } from './permissions';
export { describeRule } from './permissions';
export { PROMPT_RULE_PREFIX, isPromptRuleContent, extractPromptDescription, managedRuleReadOnlyNotice } from './permissions';
export { AUTO_MODE_DEFAULT_RULES, resolveAutoModeRules, buildAutoModeClassifierPrompt, buildAutoModeClassifierPromptFromConfig, AUTO_MODE_UNAVAILABLE_REASONS, classifyAutoModeUnavailableReason, resolveAutoModeClassifierOutcome, makeAutoModeClassifierFailure } from './auto-mode';
export type { AutoModeRules, AutoModeUnavailableReason, AutoModeAvailabilityState, AutoModeClassifierResolution, AutoModeClassifierOutcome } from './auto-mode';
export { RISK_LEVELS, classifyPermissionRisk } from './permissions';
export type { RiskLevel, PermissionExplanation } from './permissions';
export { detectPathExpansionHazard, pathExpansionHazardReason } from './permissions';
export type { PathExpansionHazard } from './permissions';
export { outOfWorkspacePathDisposition } from './permissions';
export { splitPermissionContentBlocks, composePermissionResultText } from './permission-content-blocks';
export type { PermissionContentBlock, SplitPermissionContent } from './permission-content-blocks';
export type { OutOfWorkspacePathDisposition } from './permissions';
export { validatePermissionRule, validatePermissionUpdate, filterInvalidPermissionRules, permissionRuleValueFromString, permissionRuleValueToString, escapeRuleContent, unescapeRuleContent, normalizeToolName, resolveFileOperationType, isPermissivePermissionMode, dynamicAllowPatternToken, TOOL_PATTERN_CLASS, TOOL_PATTERN_CLASSES, toolPatternClass, isFilePatternTool, isBashPrefixTool } from './permissions';
export type { PermissionRuleValue, FileOperationType, ConfigFolderScope, ToolPatternClass } from './permissions';
export { verdictRank } from './permissions';
// Delegated permission-prompt tool result parsing (parity: --permission-prompt-tool).
// Wired through common/tool-executor; re-exported here so the building block is part of
// the public core surface and reachable in the core import graph.
export { parsePermissionPromptToolResult, buildPermissionPromptToolInput } from './permission-prompt-tool';
export type {
  PermissionPromptToolDecision,
  ParsePermissionPromptToolResult,
  PermissionPromptToolInput,
} from './permission-prompt-tool';
// Shared extract-tool-call + schema-validate-or-null primitives for LLM-driven permission
// classifiers (parity: utils/permissions/classifierShared.ts). Consumed by a future semantic
// Bash/YOLO classifier in common/; re-exported here so the building block is part of the public
// core surface and reachable in the core import graph.
export { SessionMemoryExtractor, substituteMemoryVariables, loadSessionMemoryPromptTemplate, DEFAULT_MEMORY_PROMPT_TEMPLATE } from './session-memory';
export type { SessionFact, IncrementalWindow } from './session-memory';
export { AnalyticsTracker, generateToolSummary } from './analytics';
export type { AnalyticsEvent, AnalyticsTrackerOpts } from './analytics';
export { getPrivacyLevel, isTelemetryDisabled, isEssentialTrafficOnly, getEssentialTrafficOnlyReason, isEnvTruthy, getPrivacyPosture, isNonessentialFeatureAllowedOnMiss, sanitizeToolNameForAnalytics, sanitizeAnalyticsData, sanitizeAnalyticsValue, shouldSampleEvent, resolveSampleRate, trySerialize, markAnalyticsSafe, MAX_ANALYTICS_STRING_LEN, truncateContent, MAX_OTLP_ATTR_BYTES, shouldIncludeTelemetryAttr, buildTelemetryResourceAttrs, OTEL_CARDINALITY_DEFAULTS, parseOtelHeaders, getFileExtensionForAnalytics, MAX_FILE_EXTENSION_LENGTH, detectTerminalType, getHostPlatformForAnalytics, HOST_PLATFORM_OVERRIDES, getEnvironmentFingerprint, detectWslForAnalytics, DEFAULT_SHUTDOWN_TIMEOUT_MS, resolveShutdownTimeoutMs, stripLocalOnlyFields, resolveLocalOnlyFields, getCiContext, isCI, detectDeploymentEnvironment, getOrCreateUserId, USER_ID_FILE, getUserBucket, NUM_USER_BUCKETS, bucketHttpStatus, deriveHttpStatusFields, parseExporterTypes, resolveOtlpProtocol, OTLP_PROTOCOLS, isTelemetrySuppressedForTest, resolveExportIntervalMs, DEFAULT_EXPORT_INTERVALS, resolveFlushTimeoutMs, DEFAULT_FLUSH_TIMEOUT_MS, formatFlushTimeoutGuidance, isToolContentLoggingEnabled, truncateToolInputValue, extractToolInputForTelemetry, TOOL_INPUT_STRING_TRUNCATE_AT, TOOL_INPUT_STRING_TRUNCATE_TO, TOOL_INPUT_MAX_JSON_CHARS, TOOL_INPUT_MAX_COLLECTION_ITEMS, TOOL_INPUT_MAX_DEPTH, resolveBetaTracingConfig, filterEventForEgress, TelemetryContentDedup, DEDUP_MIN_CONTENT_LEN, DEDUP_PREVIEW_LEN, OtelHeadersHelper, validateOtelHeaders, resolveOtelHeadersDebounceMs, DEFAULT_OTEL_HEADERS_DEBOUNCE_MS, raceWithTimeout, CLOSE_GRACE_MS, TOOL_SUMMARY_LINE_MAX, hashFilePath, hashFileContent, FILE_PATH_HASH_LEN, MAX_CONTENT_HASH_SIZE, SINK_NAMES, resolveKilledSinks, ProcessMetricsSampler, FailedBatchStore, FAILED_BATCH_FILE_PREFIX, buildFileOperationEvent, classifyGitOperation, IncrementalContextTracker, createTelemetryDiagLogger, resolveFileFlushIntervalMs } from './analytics';
export { getWorkload, hasWorkloadBoundary, runWithWorkload, WORKLOAD_CRON } from './workload-context';
export type { Workload } from './workload-context';
export type { TelemetryDiagLevel, TelemetryDiagLogger, TelemetryDiagLoggerDeps } from './analytics';
export type { OtlpProtocol, BetaTracingConfig, EgressAllowlist, OtelHeadersHelperDeps,
  SinkName, ProcessMetrics, ProcessMetricsDeps, DeploymentEnvDeps, LocalOnlyFieldMatcher,
  FileOperationKind, FileOperationTool, FileOperationParams,
  GitOperationName, GitOperationClassification, IncrementalContextDelta } from './analytics';
export { PRIVACY_LEVELS, ESSENTIAL_TRAFFIC_VARS, ESSENTIAL_TRAFFIC_DENY_ON_MISS } from './analytics';
export type { HeapDumpDeps } from './heap-dump';
export type { PrivacyLevel, PrivacyPosture, SanitizeOpts, AnalyticsSafeMetadata } from './analytics';
export type { FileState } from './file-cache';
export { seedFileCacheFromTranscript, collectReadFileStatesFromTranscript, stripLineNumberPrefix } from './file-cache-seed';
export type { SeededFileState } from './file-cache-seed';
export { Profiler, FpsTracker, slowWarning, formatSecondsShort } from './profiler';
export type { ProfilerOpts, ProfilerCheckpoint, TimelineEntry, FormatTimelineOpts, SlowOperation, FpsMetrics, TimingStatistics, TurnTiming, SlowWarning, SlowSeverity, SlowWarningOpts, TimingLifecycleEvent, TraceEvent, PhaseDefinitions, TtftBreakdown, RequestPhase, SpanType, SpanHandle, SpanNode, AgentTrack } from './profiler';
export { WorkspaceIndexer, findProjectRoot } from './workspace-indexer';
export { isGeneratedFile } from './generated-files';
export { ProviderCoordinator, UNKNOWN_IDENTIFIER, AUTO_DETECTED_PROVIDER_DISPLAY, UNIDENTIFIED_MODEL_DISPLAY } from './provider-coordinator';
export type { CoordinatorState, ModelRecovery, CredentialBackpressure } from './provider-coordinator';
export { ProviderHealthTracker } from './provider-health';
export type { ProviderHealthStats } from './provider-health';
export { log as coreLog, logToolCall, logApiCall, logApiResponse, logError as coreLogError, getInMemoryErrors, readLogTail, extractServerMessage, httpErrorContext, captureApiRequest, getLastApiRequests, MAX_CACHED_API_REQUESTS, recordDiagnostic, shouldSurfaceToTelemetry, debugBody, debugTruncate, logForDiagnosticsNoPII, flushDiagnosticsWriters, getErrorsPath, dateToFilename, isDebugMode, enableDebugLogging, flushPendingLogWrites } from './logger';
export type { LogTailResult, CapturedApiRequest } from './logger';
export { createBufferedWriter } from './buffered-writer';
export type { BufferedWriter, BufferedWriterOptions, WriteFn } from './buffered-writer';
export type { FileEntry, SymbolEntry, ImportEdge, BuildIndexResult } from './workspace-indexer';

export { SuperInferenceEngine, Critic, Retriever } from './superinference';
export type { SuperInferenceConfig, BeliefState, CriticDecision, StopReason } from './superinference';

export type {
  Message,
  UserMessage,
  AssistantMessage,
  ToolMessage,
  SystemMessage,
  ToolCallContent,
  ToolCallFunction,
  TextContent,
  ImageContent,
  DocumentContent,
  ToolInputSchema,
  ToolResult,
  ToolGroupKind,
  ToolGroupCounts,
  ChannelMessageMeta,
  ToolContext,
  ToolDefinition,
  ProviderConfig,
  StreamChunk,
  EngineEvent,
  EngineConfig,
  EngineSubmitOptions,
  ContextFile,
  UsageStats,
} from './types';
export type { ThinkingConfig, ThinkingLevel, ProviderSubsystem, PermissionSubsystem, SessionSubsystem, OutputFormat, InputFormat, ChatMode, Theme, OutputStyle, StreamChunkType, AutoModeConfig, StreamingToolProgress, PromptSuggestionResolution } from './types';
export { buildSubsystems, OUTPUT_FORMATS, INPUT_FORMATS, CHAT_MODES, THEMES, OUTPUT_STYLES, INSIGHT_CALLOUT_HEADER, ENGINE_EVENT_TYPES, EXIT_REASONS, isSuccessfulExit, STREAM_CHUNK_TYPES, NOTIFICATION_CHANNELS, SERVICE_TIERS, TASK_TERMINAL_STATUS, SESSION_OPERATING_MODES, mergeSkillUsageStat, reconcileSessionMode, shouldEnablePromptSuggestion, resolveToolOpenWorld, nextTaskBudgetRemaining } from './types';
export type { SkillUsageStat, SessionOperatingMode, SessionModeReconciliation, SystemMessageKind, SummarizeMetadata,
  InferenceConfigImmediacy, SymlinkEditDisclosure, WorkerAttribution, TaskBudget,
  ReplNotification, NotificationPriority } from './types';
export { getModelCapabilities, clearDynamicCapabilities, discoverFromModelList, clampEffortLevel, modelSupportsMaxEffort, modelSupportsAdvisor, modelAlwaysOnThinking, resolveMaxEffortLevel, is1mContextDisabled, supportsOneMillionContextBeta, normalizeModelStringForAPI, getSmallFastModel, SMALL_FAST_MODEL_ENV_VARS, THINKING_LEVELS, REVIEW_EFFORT_LEVELS, getModelDeprecationWarning, toApiProviderClass, hasUltrathinkKeyword, findThinkingTriggerPositions, get3PModelFallbackSuggestion, getAvailableContextUpgrade } from './model-capabilities';
export type { ApiProviderClass, ContextUpgrade } from './model-capabilities';
export {
  CATALOG_API_SURFACES,
  formatCatalogApiSurface,
  openAiCompatUsesResponses,
  resolveCatalogApiSurface,
} from './catalog-api-surface';
export type { CatalogApiSurface } from './catalog-api-surface';
export {
  CATALOG_SDK_KINDS,
  catalogSessionMatchesApiFamily,
  litellmFamiliesForSession,
  NATIVE_SDK_AMI_SLUGS,
  OPENAI_COMPAT_AMI_SLUGS,
  resolveCatalogWirePlan,
} from './catalog-wire-plan';
export type { CatalogSdkKind, CatalogWirePlan, CatalogWireSession } from './catalog-wire-plan';
export { formatTokenCount } from './token-format';
export { formatFileSize, formatRelativeTime, formatRelativeTimeAgo, formatLogMetadata } from './utils/format';
export type { RelativeTimeStyle, RelativeTimeOptions, LogMetadata } from './utils/format';
export { PERMISSION_MODES, BASH_CLASSIFICATIONS, PERMISSION_UPDATE_DESTINATIONS, PERMISSION_RULE_SOURCES, coercePermissionRuleSource, isManagedPermissionSource, managedPermissionsPath, SESSION_GRANT_SCOPES, SAFETY_CHECK_KINDS, permissionGrantTier, isSessionOnlyGrant } from './permissions';
export type { PermissionRuleSource, PermissionGrantTier } from './permissions';
export { detectProvider, listModels, validateModel, modelAliases, modelFamilyAliases, modelShortKeys, isModelAlias, isModelFamilyAlias, isModelShortKey, resolveModelAlias, getModelDisplayName, getModelDescription, getModelDescriptionForModel, getModelMetadata, getAgentModelOptions, getAgentModelDisplay, getNewerVersionHint, LEGACY_MODEL_REMAP_OPT_OUT_ENV, resolveOverriddenModel, MODEL_ENV_TOGGLES, getBuiltinModelStrings, MODEL_OVERRIDES_AFFORDANCE } from './model-registry';
export type { ModelOverridesAffordance } from './model-registry';
export type { ProviderModelString } from './model-registry';
export type { AgentModelOption } from './model-registry';
export type { ValidateModelResult, ModelAlias } from './model-registry';
export { loadProjectConfig, loadGlobalConfig, mergeConfigs, applyConfigEnv, applyConfigLanguage, applyConfigStartupKnobs, applyConfigCaCerts, applyConfigGitignore, applyConfigAutoCompact, applyConfigPlansDirectory, applyConfigAnthropicBetas, resolveAdditionalDirectories, FAST_MODE_BETA, REDACT_THINKING_BETA, CONFIG_ENV_TIERS, loadConfigFileChecked, loadFlagSettingsConfig, FLAG_SETTINGS_ENV, backupCorruptConfig, findMostRecentBackup, collectConfigDiagnostics, validateProjectConfigValues, findUnknownConfigKeys, KNOWN_CONFIG_KEYS, getConfigValidationDocLink, formatConfigValueIssues, buildConfigDiagnosticsTree, formatConfigDiagnosticsTree, getConfigJSONSchema, CONFIG_SCHEMA_URL, markInternalWrite, consumeInternalWrite, INTERNAL_WRITE_WINDOW_MS, loadPersistedSkillUsage, persistSkillUsageStat, saveGlobalConfig, loadPreferenceFlags, wasPreferenceShown, markPreferenceShown, loadNoticeSeenCounts, getNoticeSeenCount, shouldShowNotice, recordNoticeSeen, migrateConfigKey, runConfigKeyMigrations, DEPRECATED_CONFIG_KEY_MIGRATIONS, getProjectConfigPath, getLocalConfigPath, resolveDeepLinkTerminal, saveDeepLinkTerminal } from './config';
export type { ProjectConfig, ConfigEnvLayers, ApplyConfigEnvResult, ConfigDiagnostic, ConfigValueIssue, ConfigSource, ConfigJSONSchema, ConfigSchemaProperty, ConfigKeyMigration } from './config';
export { STRATEGY_NAMES, NOOP_EDIT_ERROR } from './tools/fuzzy-match';
export type { FuzzyResult, StrategyName, MatchPosition } from './tools/fuzzy-match';
export { categorizePrompt, PROMPT_INTENTS, PROMPT_SCOPES, selectTier, maxTier, PROMPT_TIERS, TIER_RANK, matchesKeepGoingKeyword, matchesNegativeKeyword, getQuerySourceForAgent, getQuerySourceForREPL } from './prompt-categorizer';
export type { Intent, Scope, PromptCategory, PromptTier, TierSignals } from './prompt-categorizer';
export type { RateLimitBucket, RateLimitStatus, RateLimitOverage, RawWindowUtilization, RawUtilization, RateLimitTrackerOptions } from './rate-limiter';
export { SELECTION_STRATEGIES } from './credential-pool';
export type { CredentialEntry, SelectionStrategy } from './credential-pool';
export { checkGcpCredentialsValid, GCP_CREDENTIALS_CHECK_TIMEOUT_MS } from './gcp-credentials';
export type { CheckGcpCredentialsOptions, GcpAccessTokenFetcher } from './gcp-credentials';
export type { ExecCommandOptions, ExecCommandResult } from './utils/shell';
export { estimateTokens, estimateToolSchemaTokens } from './utils/tokens';
export {
  atomicWriteFileSync,
  secureMkdirSync,
  OWNER_ONLY_FILE_MODE,
  OWNER_ONLY_DIR_MODE,
} from './utils/fs-atomic';
export type { AtomicWriteOptions } from './utils/fs-atomic';
export { runtimeInstancePid, isPidAlive, instanceScopedTempName } from './utils/runtime-namespace';
export { getGitBranch, isPathGitignored, getGlobalGitignorePath, addFileGlobRuleToGitignore } from './utils/git';
export type { CapturedUntrackedFile, CaptureUntrackedOptions } from './utils/git';
export { isBinaryContent, isBinaryByExtension, checkBinaryContent, KNOWN_BINARY_EXTENSIONS, BINARY_CHECK_BYTES } from './utils/binary';
export { parseGitConfigValue, parseConfigString } from './git-config-parser';
export { detectCurrentRepository, detectCurrentRepositoryWithHost, parseGitRemote } from './detect-repository';
export type { ParsedRepository } from './detect-repository';
export {
  hardenProcess,
  blockPtrace,
  loadLibcPrctl,
  bunFfiRequire,
  describeProcessHardening,
  processHardeningDisabled,
  PROCESS_HARDENING_DISABLE_ENV,
  COREDUMP_FILTER_PATH,
  PR_SET_DUMPABLE,
} from './utils/process-hardening';
export type {
  ProcessHardeningStatus,
  ProcessHardeningResult,
  ProcessHardeningDeps,
  CoreDumpHardeningResult,
  PtraceHardeningStatus,
  PtraceHardeningResult,
  PrctlFn,
} from './utils/process-hardening';
export { expandPath, isPathWithin, pathsOverlap, abbreviateHome, stripTrailingSep, validatePathExpansionSafety } from './utils/path';
export { generateTitle, sanitizeTitle, truncateTitle, deriveTitle, isUsableTitle, generateBranchName, sanitizeBranchSlug, runAuxQuery, buildAuxResult, createAuxiliaryQuery, generateToolUseSummaryLabel, buildToolUseSummaryPrompt, truncateJsonForSummary, generateIssueTitle, createIssueFallbackTitle, normalizeIssueTitle } from './title-generator';
export type { AuxQueryResult, AuxQuerySuccess, AuxQueryError, AuxQuerySource, AuxQueryErrorReason, OnAuxQueryResult, AuxQueryOutcome, AuxQueryFailure, AuxiliaryQueryConfig, AuxiliaryQueryRun, ToolUseSummaryInput } from './title-generator';
export { stripDisplayTags, stripInjectedContextTags } from './utils/display-tags';
export { WindowsToWSLConverter, checkWSLDistroMatch, manualWindowsToWSL, WSL_UNC_PATH_RE, execHooks as idePathExecHooks } from './utils/ide-path-conversion';
export type { IDEPathConverter } from './utils/ide-path-conversion';
export { detectPythonPackageManager, pythonInstallCommand, pythonBootstrapHint } from './utils/package-manager';
export type { PythonPackageManager } from './utils/package-manager';
export { getInstallPlatform, getOsRelease, isDistroFamily, detectMise, detectAsdf, detectHomebrew, detectWinget, detectPacman, detectDeb, detectRpm, detectApk, getPackageManager, resetPackageManagerCaches, packageManagerHooks } from './package-manager';
export type { PackageManager, InstallPlatform, OsRelease } from './package-manager';
export { ProcessManager, TASK_STATUS, TASK_KINDS, TASK_ATTENTION_STATES, isTerminalTaskStatus, isActiveTaskStatus, isBackgroundTask, formatBackgroundOutputDeltaNote, OUTPUT_DELTA_MAX_BYTES } from './process-manager';
export type { BackgroundProcess, TaskKind, TaskStatus, TaskAttentionState, ProgressDelta, OutputDelta, TaskMessage, ForegroundSync } from './process-manager';

export { estimateMessageTokens, estimateConversationTokens, estimateBlockTokens, estimateContentTokens, IMAGE_DOCUMENT_TOKEN_ESTIMATE, estimateTextTokens, estimateImageTokens, utf8ByteLength, estimateReadTokensForFileType, sliceToReadTokenBudget } from './token-estimator';
export { estimateTokensForFileType, charsPerTokenForFileType } from './utils/tokens';
export type { ToolStats, ContextHint, OverallToolStats, ToolAnalyticsSnapshot } from './tool-analytics';
export { ToolAnalytics } from './tool-analytics';
export { Reservoir, percentile as reservoirPercentile, normalizeReservoirSize, DEFAULT_RESERVOIR_SIZE } from './utils/reservoir';
export { groupBy } from './utils/group-by';
export { getPlatform, getSystemDirectories, isMuslEnvironment, isNpmFromWindowsPath, isSupportedPlatform, SUPPORTED_PLATFORMS, __resetPlatformCacheForTest } from './utils/platform';
export type { Platform, GetPlatformOptions, SystemDirectories, SystemDirectoriesOptions, MuslOptions, NpmWindowsPathOptions } from './utils/platform';
export { treeify } from './utils/treeify';
export type { TreeNode, TreeValue, TreeifyOptions, TreeColorRole } from './utils/treeify';
export { parseAnsi, tokenizeAnsi, get256Color, ANSI_COLORS, DEFAULT_FG, DEFAULT_BG } from './utils/ansi-parse';
export type { AnsiColor, AnsiSpan, AnsiSpanLine, AnsiToken } from './utils/ansi-parse';
export { ansiToSvg, DEFAULT_SVG_BACKGROUND } from './utils/ansi-to-svg';
export type { AnsiToSvgOptions } from './utils/ansi-to-svg';
export { isReadOnlyBashCommand, BashResultCache } from './tools/bash-cache';
export { resolveAutoClassifierInput } from './tools/auto-classifier-projection';
export type { AutoClassifierProjection } from './tools/auto-classifier-projection';
export { FILE_IMAGES_KINDS } from './tools/file-read';
export { MCP_AUTH_STATUS, MCP_AUTH_ERROR_KINDS, redactAuthUrl, classifyMcpAuthError } from './tools/mcp-auth';
export type { McpAuthStatus, McpAuthErrorKind, McpAuthServerConfig } from './tools/mcp-auth';
export { scheduleWakeupTool, clampWakeupDelay, resetLoopPacingState, LOOP_CONTINUE_SENTINEL, NOOP_STREAK_WARN_THRESHOLD, WAKEUP_MIN_DELAY_SECONDS, WAKEUP_MAX_DELAY_SECONDS } from './tools/schedule-wakeup';
export { CODE_LOADING_VARIABLES, POLICY_SOURCE_VARIABLES, detectCodeLoadingEnvSet, detectDangerousRm, detectNuclearCommand, detectBashArgv0Assignment, detectBashpidAssignment, detectDnsExfiltration, detectPersistenceCommands, detectDangerousDd, detectContainerEscape, detectBase64ShellPipe, detectPrivilegeEscalation, detectPackageManagerHijack, detectAliasRedefinition, detectSourceExecution, extractInputRedirectionPaths, detectUnsafeFileCommand, detectShellStartupWrite, detectGitInternalWrite, detectPowerShellExecution, detectArchiveToolExecution, detectTildeExpansionVariant, isReadOnlySedCommand } from './tools/bash-security';
export type { NuclearCheckResult } from './tools/bash-security';
export { CLM_ALLOWED_TYPES, normalizeTypeName, isClmAllowedType, detectUnsafeTypeCast, CODE_EXEC_CMDLETS, MODULE_LOADING_CMDLETS, WMI_CIM_CMDLETS, ALIAS_HIJACK_CMDLETS, ENV_WRITE_CMDLETS, NETWORK_CMDLETS, FILEPATH_EXECUTION_CMDLETS, DANGEROUS_SCRIPT_BLOCK_CMDLETS, ARG_GATED_CMDLETS, POWERSHELL_NEVER_SUGGEST, isPowerShellNeverSuggest, detectUnsafeNewObject, detectStartProcessElevation, detectRuntimeStateHijack, detectEnvVarManipulation, detectDangerousPsCmdlets, detectStopParsingToken, detectDangerousPowerShellCommand, COMMON_SWITCHES, COMMON_VALUE_PARAMS, COMMON_PARAMETERS, SCHEDULED_TASK_CMDLETS, detectFilePathExecution, detectForEachMemberName, detectScheduledTask, detectInvokeItem, detectScriptBlockInjection, detectDynamicCommandName, detectInvokeExpression, POWERSHELL_READONLY_CMDLETS, isReadOnlyPowerShellCommand, POWERSHELL_ACCEPT_EDITS_WRITE_CMDLETS, isAcceptEditsPowerShellWrite } from './tools/powershell-security';
export type { PowerShellSecurityResult, CmdletPathConfig } from './tools/powershell-security';
export { getDockerAvailability, describeDockerUnavailable, annotateStderrWithSandboxFailures, wrapWithDocker, defaultDenyWritePaths, bareGitRepoDenyPaths, detectWorktreeMainRepoPath, PRIVILEGED_AUTOLOAD_RELPATHS, DOCKER_SECURITY_OPTS, DEFAULT_DOCKER_IMAGE, DOCKER_PROBE_TIMEOUT_MS, DOCKER_SANDBOX_TMPDIR, extractBlockedHost } from './tools/docker-sandbox';
export { recordSandboxHostGrant, isSandboxHostGranted, getGrantedSandboxHosts, processSandboxPermissionResponse, clearSandboxPermissionGrants, requestSandboxHostAccess, sandboxNetworkAskMessage, isSandboxNetworkAskEnabled, SANDBOX_NETWORK_ASK_ENV } from './tools/sandbox-permission-registry';
export type {
  SandboxAskCallback,
  NetworkHostPattern,
} from './tools/sandbox-permission-registry';
export type {
  DockerSandboxConfig,
  DockerAvailability,
  DockerUnavailableCause,
  DockerProbeOptions,
} from './tools/docker-sandbox';
export { withExtraHeaders } from './provider';
// Consumed by common (/model ZDR listing); the ZDR-error + request-side helpers are
// used internally by core (error-classifier, provider) so are not re-exported here.
export { fetchZdrModelIds, filterZdrModels } from './openrouter-zdr';
export { levenshteinDistance, suggestSimilarPaths, suggestPathCorrection, suggestPathUnderCwd } from './tools/path-suggest';
export type { PathSuggestionKind, PathCorrectionOptions, PathCorrectionResult, BasenameSearchOptions } from './tools/path-suggest';
export type {
  TurnData,
  TurnSummary,
  ModelTurnUsage,
  TurnBudgetStatus,
  TokenBreakdown,
  TurnMetricsSnapshot,
} from './turn-metrics';
export { TurnMetrics, formatTurnBudget, formatTurnSummary } from './turn-metrics';
export { isGrepNoMatchExit, stripGrepFlags, grepLineFilePath, splitStreamLines, stripTrailingCR } from './tools/grep';
export {
  resolveRipgrepConfig,
  getRipgrepStatus,
  resetRipgrepStatus,
  USE_BUILTIN_RIPGREP_ENV,
  RIPGREP_PATH_ENV,
} from './tools/ripgrep-config';
export type { RipgrepConfig, RipgrepMode } from './tools/ripgrep-config';
export {
  MANAGED_RIPGREP_VERSION,
  DEFAULT_RIPGREP_AUTO_INSTALL,
  RIPGREP_AUTO_INSTALL_ENV,
  RIPGREP_ASSETS,
  ripgrepAssetFor,
  setRipgrepAutoInstall,
  resolveRipgrepAutoInstall,
  ensureManagedRipgrep,
  prepareRipgrep,
} from './tools/ripgrep-install';
export type { RipgrepAsset, EnsureRipgrepResult, PreparedRipgrep } from './tools/ripgrep-install';
export { PREREQUISITE_STATES } from './prerequisites';
export type { PrerequisiteState, PrerequisiteStatus } from './prerequisites';
export { managedBinDir, managedRipgrepPath, isOnPath } from './tools/ripgrep-config';
export { expandBraces, estimateBraceExpansions } from './brace-expansion';
export { SubagentLimiter } from './subagent-limiter';

// Features awaiting consumer wiring — exported for dead-code compliance (see AGENTS.md Dead Code Policy)
export { AdmissionLog, ADMISSION_ACTIONS, ADMISSION_OUTCOMES, ADMISSION_SUBJECTS } from './admission-log';
export type { AdmissionEntry, AdmissionAction, AdmissionOutcome, AdmissionSubject } from './admission-log';
export { isPinnedVariable, PIN_CATEGORIES } from './env-protection';
export type { PinCategory, EnvSetAttempt, EnvCheckResult } from './env-protection';
export { SAFE_ENV_VARS, isSafeEnvVar, isDangerousSettingsEnvVar, PROVIDER_MANAGED_ENV_VARS, PROVIDER_MANAGED_ENV_PREFIXES, isProviderManagedEnvVar, ENV_REJECT_REASONS, ENV_TRUST_TIERS, filterSettingsEnv, isHostManagedProvider, NETWORK_TRUST_VARS, isNetworkTrustEnvVar, classifyUntrustedEnvVar, CODE_LOADING_PREFIXES } from './env-protection';
export type { EnvRejectReason, EnvTrustTier, SettingsEnvFilterResult } from './env-protection';
export { isProtectedEvent, canHookEvent, PROTECTED_EVENTS, PASSTHROUGH_EVENTS, HOOK_TIERS, isManagedHookSource, canRunHookUnderManagedOnly, filterManagedOnlyHooks, HOOK_EVENT_INFO, getHookEventInfo, tiersAllowedForProtectedEvent, describeProtectedEventBlock, hookEntrySignature, captureHookSnapshot, detectHiddenHookAdditions } from './hook-protection';
export type { HookSourceKind, HookEventInfo, BlockedHookRegistration, HookVerdictCheck, HookVerdictFlow, HookVerdict, HookSignatureInput } from './hook-protection';
export type { HookTier, HookRegistration } from './hook-protection';
export { isModAllowed, isModBlockedByPolicy, resolveModEnabled, getManagedPluginNames, parseModId, ManagedModsEnforcer } from './managed-mods';
export type { ModInfo, ManagedModsPolicy } from './managed-mods';
export { resolveProvenance, isProvenanceTrusted, ProvenanceTracker, summarizeProvenance, PROVENANCE_TIERS, PROVENANCE_TIER_INFO, PROVENANCE_INTEGRITY_INFO, PROVENANCE_INTEGRITY_ORDER, RISK_CAPABILITIES, describeTier, describeIntegrity, provenanceWarning, elevatedCapabilities, hasElevatedCapabilities, assessProvenanceRisk, computeContentSignature, verifyContentSignature } from './provenance';
export type { ProvenanceTier, ProvenanceRecord, ProvenanceSummary, ProvenanceIntegrity, ProvenanceSeverity, ProvenanceTierInfo, ProvenanceIntegrityInfo, RiskCapabilityName, RiskCapabilities, SourceCapabilities, ProvenanceRiskAssessment, IntegrityCheckResult } from './provenance';
export { parseRateLimitHeaders, parseRetryAfterHeader, shouldBackoff, isHardRateLimited, suggestedWaitMs, formatResetTime, computeEarlyWarning, computeTimeProgress, getRateLimitDisplayName, DEFAULT_EARLY_WARNING_CONFIGS } from './rate-limit-parser';
export type { RateLimitInfo, UnifiedWindow, EarlyWarning, EarlyWarningConfig, EarlyWarningThreshold } from './rate-limit-parser';
export { canOverride, filterManagedKeys, SETTINGS_TIERS } from './settings-guard';
export type { SettingsTier, SettingsSource } from './settings-guard';
export { MANAGED_ONLY_KEYS, TIER_LOCKED_KEYS, isBypassPermissionsModeDisabled } from './settings-guard';
export { MANAGED_ONLY_NESTED_KEYS, TIER_LOCKED_NESTED_KEYS, isManagedOnlyKey, isTierLockedKey } from './settings-guard';
export { DANGEROUS_SHELL_SETTINGS, extractDangerousSettings, hasDangerousSettings, hasDangerousSettingsChanged, formatDangerousSettingsList } from './settings-guard';
export type { DangerousShellSetting, DangerousSettings, DangerousSettingsInput } from './settings-guard';
export { getSettingsTierShortName, getSettingsTierDisplayName, getSettingsTierDisplayNameLowercase, getSettingsTierLabels, getManagedSettingsSources, getSettingsLayerOrder } from './settings-guard';
export type { ManagedSettingsSource, EffectiveAppliedSettings } from './settings-guard';
export { areSandboxSettingsLockedByPolicy, validateManagedPolicyValues, SANDBOX_POLICY_LOCK_MESSAGE, managedStatusSuffix, shouldAllowManagedSandboxDomainsOnly } from './settings-guard';
export type { SandboxPolicyLockInput, ManagedPolicyWarning } from './settings-guard';
export { getSettingsJSONSchema } from './settings-guard';
export type { SettingsJSONSchema, SettingsSchemaProperty } from './settings-guard';
export { CUSTOMIZATION_SURFACES, parseStrictPluginOnlyCustomization, isRestrictedToPluginOnly, isSourceAdminTrusted, ADMIN_TRUSTED_SOURCES } from './plugin-only-policy';
export type { CustomizationSurface, StrictPluginOnlyPolicy } from './plugin-only-policy';
export { reviewManagedSettings, managedApprovalPath, loadManagedApproval, saveManagedApproval, MANAGED_SETTINGS_DECISIONS, MANAGED_APPROVAL_CHOICES, MANAGED_APPROVAL_OPTIONS, MANAGED_APPROVAL_ENV, parseManagedApprovalChoice, applyManagedApproval } from './managed-settings-guard';
export type { ManagedSettingsDecision, ManagedSettingsReview, ManagedApprovalChoice, ManagedApprovalResult } from './managed-settings-guard';
export { normalizeCommand, deobfuscateEnvExpansion, collapseWhitespace } from './tools/command-normalize';
export { getCommandSpec, loadFigSpec, isSafeCommandSpecName, valueFlagsForCommand, BUILTIN_COMMAND_SPECS } from './tools/command-spec-registry';
export type { CommandSpec, CommandOption, CommandArgument } from './tools/command-spec-registry';
export { detectToolConflict, ToolRegistryGuard, validateToolName, canonicalToolName, filterAvailableTools, toolMatchesName, findToolByName, TOOL_NAME_PATTERN, MAX_TOOL_NAME_LENGTH } from './tools/tool-registry-guard';
export type { ToolConflict, RegistrableToolLike, ToolRegistryGuardOptions } from './tools/tool-registry-guard';
export { RESERVED_TOOL_PREFIXES } from './tools/tool-registry-guard';
export { GLOB_RIPGREP_ENV, isRipgrepGlobEnabled } from './tools/glob';
export { countToolUses, extractFilesModified, extractConversationMeta, getConversationDuration, getLanguageFromPath, categorizeToolError, responseTimeHistogram, formatDuration, formatConversationSummary } from './conversation-summary';
export type { ConversationMeta, BudgetSelection } from './conversation-summary';
export { computeLineDiff } from './line-diff';
export { sanitizeToolInput, detectPromptInjection, recoverJsonStringFields, expandTabs, DEFAULT_TAB_INTERVAL } from './tools/input-sanitizer';
export { LOG_TIERS } from './ui-log-guard';
export type { LogTier, LogEntry, SanitizeLogOptions } from './ui-log-guard';
export { validateEngineConfig, sanitizeEngineConfig } from './types';
export { TelemetryBatchSender, postOtlpBatch, postOtlpPayload, isRetryableStatus, toOtlpLogsPayload, otlpLogsUrl, otlpSignalUrl, resolveOtlpLogsEndpoint, resolveOtlpSignalEndpoint, getGitEmail, toOtlpMetricsPayload, toOtlpTracePayload, resolveMetricsTemporalityPreference, OTLP_TEMPORALITY } from './analytics';
export type { OtlpSendResult, TelemetryBatchSenderOpts, OtlpLogsEndpoint,
  TelemetryReconfigureOpts, MetricSnapshot, MetricsTemporality } from './analytics';
export type { TelemetryBatch } from './analytics';
export type { FileChange } from './session';
export { MAX_WORKTREES } from './worktree-manager';
export { ENV_ACCESS_TIERS, ENV_OPERATIONS } from './env-access-guard';
export type { EnvAccessTier, EnvOperation, EnvAccessEvent } from './env-access-guard';
export { SENSITIVE_ENV_VARS } from './env-access-guard';
export { redactCredentials, findCredentials, getCredentialLabel, REDACT_PLACEHOLDER, redactPaths, errorMessage, toLoggableError } from './credential-guard';
export type { CredentialMatch } from './credential-guard';
export { isBlockedInSafeMode, isPartiallyBlocked, shouldEnableSafeMode, evaluateSafeMode, BLOCKED_RESOURCES, resourceTier, describeBlocked, RESOURCE_DESCRIPTIONS, RESOURCE_WHY, SAFE_MODE_GUIDANCE } from './safe-mode';
export type { SafeModeConfig, SafeModeDecision, BlockedResource, ResourceTier, BlockedResourceInfo } from './safe-mode';
export { SCRATCHPAD_DIR_ENV, resolveScratchpadDir, isScratchpadPath, describeScratchpad } from './scratchpad';
export type { ScratchpadReport } from './scratchpad';
export { SUPPORTED_SIGNATURE_ALGORITHMS } from './request-signature';
export type { RequestSignature, SignatureAlgorithm } from './request-signature';
export { SECURITY_PATTERNS } from './code-security-patterns';
export type { SecurityPattern, SecurityFinding, SecuritySeverity } from './code-security-patterns';
export { AMI_VERSION, AMI_CLIENT_NAME, AMI_CLIENT_INFO } from './version';
export { escapeXmlAttr, escapeXmlText, isSafeXmlAttrName, renderXmlAttrs, SAFE_XML_ATTR_NAME, stripInvalidXmlChars, unescapeXml } from './xml-escape';
export { CHANNEL_TAG, wrapChannelMessage, parseChannelMessage } from './channel-message';
export { classifyToolGroupKind, isGitOpBashCommand } from './tool-group-counts';
export type { ToolGroupClassifyOptions } from './tool-group-counts';
export { TOOL_RESULT_STATES, TOOL_CALL_DISPLAY_STATES, SI_RETRIEVAL_PREFIX, isInjectedUserMessage, isHumanTurn } from './message-display';
export type {
  ToolResultState,
  ToolCallDisplayState,
  SystemMessageLevel,
  SystemMessageDisplay,
  SystemMessageDisplayOptions,
} from './message-display';
export { SESSION_STATES, STATUS_CATEGORIES } from './session-state';
export type {
  SessionState,
  RequiresActionDetails,
  SessionExternalMetadata,
  StatusCategory,
  PostTurnStatusSummary,
} from './session-state';
export { LSPClient, getLSPClient, DEFAULT_LSP_SERVERS, getAllLspServers, registerLspServers, resetLspServers, resolveLanguageForExtension, languageIdForExtension, assertNoAutoFetch, validateLspServerConfig, loadLspServersFromFile, resolvePluginLspEnvironment, DiagnosticTracker, mapLspSeverity, convertPublishDiagnostics, areDiagnosticsEqual, dedupeDiagnostics, normalizeDiagnosticPath, diagnosticPathsEqual, uriToPath, diagnosticSeveritySymbol, formatNewDiagnosticsSummary, formatDiagnosticsDetail, capDiagnosticVolume, isUncPath, lspFileSizeBytes, DIAGNOSTIC_SEVERITY_NAMES, MAX_LSP_FILE_SIZE_BYTES, MAX_DIAGNOSTICS_PER_FILE, MAX_TOTAL_DIAGNOSTICS, MAX_DIAGNOSTICS_SUMMARY_CHARS, LspHealthMonitor, collectLspHealthErrors, formatLspHealthError, LSP_POLL_INTERVAL_MS, LSP_HEALTH_HINT, createDiagnosticKey, LSPDiagnosticRegistry, getLSPDiagnosticRegistry, resetLSPDiagnosticRegistry, MAX_DELIVERED_FILES } from './lsp';
export type {
  LspServerConfig,
  LspPluginEnvironment,
  LspRecommendationResponse,
  LspRecommendationConfig,
  LspPluginCandidate,
  LspPluginRecommendation,
  MatchLspPluginsOptions,
  NotificationHandler,
  RequestHandler,
  LspServerState,
  LspServerStatus,
  LspInitializationStatus,
  HandlerRegistrationResult,
  LspHealthError,
  LspHealthMonitorOptions,
  HealthScheduler,
  Diagnostic,
  DiagnosticFile,
  DiagnosticSource,
  DiagnosticSeverityName,
  DiagnosticRange,
  DiagnosticPosition,
  PublishDiagnosticsParams,
  PendingLSPDiagnostic,
  RegisterPendingInput,
  DeliveredLSPDiagnostics,
} from './lsp';

// --- batch #10 additive parity exports ---
export { mapChildToSubagentEvent, summarizeToolInput, resolveEnableSummarization } from './tools/subagent-relay';
export type { SubagentRelay, SubagentState, RelayMessage, RelaySendResult, RelayRejectReason, RelayCompletion, RelayIdle, InvocationKind, InvocationEdge, AgentInvocationLedger } from './tools/subagent-relay';
export { parseEnvInt, parseEnvFloat, parseEnvBool, isEnvDefinedFalsy, validateBoundedEnvInt, collectEnvLimitDiagnostics, AMI_ENV_INT_LIMITS } from './utils/env';
export type { DotenvParseOptions, LoadDotenvOptions, EnvIntBounds, EnvIntStatus, BoundedEnvIntResult, EnvLimitSpec, EnvLimitDiagnostic } from './utils/env';
export { normalizePermissionMode, PERMISSION_MODE_ALIASES, permissionModeSchema, externalPermissionModeSchema } from './permissions';

// --- batch #11 additive parity exports ---
export { cronListTool, isActiveJob, sortJobsForDisplay, CRON_LIST_STATUSES } from './tools/cron-list';
export type { CronListStatus } from './tools/cron-list';

// --- wave/lane orchestration planner (file-disjoint fan-out + serial integration + prefix-resume) ---
export { planWaves, computeUnitSignature, computeRunId, computeResumePlan } from './task';
export type { WorkUnit, WavePlan, ResumeUnit, PriorRun, ResumePlan } from './task';
export type { WaveUnit } from './tools/workflow-runtime';

// --- agent lineage graph + dispatch-depth cap (Orca dispatch-depth parity) ---
export {
  LineageGraph,
  canSpawnMore,
  DEFAULT_MAX_SPAWN_DEPTH,
  LineageUnknownParentError,
  LineageCycleError,
  SpawnDepthExceededError,
} from './orchestration/depth';
export type { RegisterSpawnParams } from './orchestration/depth';
export type { SpawnLineage, SpawnCreator, AgentLifecycleState } from './types';
export { LEGAL_TRANSITIONS } from './types';

// --- formal agent/task lifecycle state machine (Orca lifecycle-transition parity) ---
export { LifecycleMachine, applyTransition, isTerminalState, LifecycleNotFoundError, LifecycleConflictError } from './orchestration/lifecycle';
export type { LifecycleTransitionParams } from './orchestration/lifecycle';

// --- scalable fuzzy file-path index (nucleo/fzf-v2 port) ---
export { FileIndex, fileIndexBuildConfig, yieldToEventLoop as fileIndexYieldToEventLoop } from './file-index';
export type { SearchResult as FileSearchResult } from './file-index';
export {
  SCORE_MATCH,
  BONUS_BOUNDARY,
  BONUS_CAMEL,
  BONUS_CONSECUTIVE,
  BONUS_FIRST_CHAR,
  PENALTY_GAP_START,
  PENALTY_GAP_EXTENSION,
  FUZZY_MAX_QUERY_LEN,
  isBoundary,
  isLower,
  isUpper,
  boundaryBonus,
} from './fuzzy-score';

// --- secure-storage building blocks (Linux libsecret backend + generic contract) ---
export {
  defaultSecretToolRunner,
  isSecretToolAvailable,
  resetSecretToolAvailableCache,
  isLibsecretPreferred,
  createLibsecretStorage,
  LIBSECRET_CACHE_TTL_MS,
} from './secure-storage';
export type {
  SecureStorage,
  SecureStorageWriteResult,
  SecretToolRunResult,
  SecretToolRunner,
  LibsecretStorageOptions,
} from './secure-storage';

// --- JetBrains IDE detection building blocks (config table + path resolver) ---
export { JETBRAINS_IDE_DIR_MAP, isSupportedJetBrainsIde, getJetBrainsIdeDirPatterns, defaultIdeDirectoryContext, resolveJetBrainsConfigDirectories } from './ide';
export type { JetBrainsIdeType, IdeDirectoryContext } from './ide';

// --- Canonical UUID boundary validator (parity: the reference's validateUuid) ---
export { validateUuid } from './ids';
// --- Confusable-safe, profanity-safe human-facing short-id minter ---
// (parity: the reference's shortRequestId / ID_ALPHABET / ID_AVOID_SUBSTRINGS)
export {
  ID_AVOID_SUBSTRINGS,
} from './ids';

// Headless terminal render path for the bash tool (progress-bar/TUI collapse,
// OSC 7 cwd, blocked-on-input quiescence). The grid/scan/quiescence primitives
// live under ./tools/bash/; the capability descriptor is surfaced via
// `ami --introspect`.
export {
  describeBashHeadlessRender,
  renderHeadlessTerminal,
  shouldUseHeadlessRender,
} from './tools/bash/headless-render';
// --- Runtime hang detector (pure heartbeat/tick state machine; wired by common/src/hang-watchdog.ts) ---
export type {
  HangTier,
  HangWatchdogDetectionLoop,
  HangWatchdogDetectionLoopConfig,
} from './hang-detector';
// --- Fleet attention policy (pure liveness/attention reducer; wired by common/src/status-reconcile.ts + event-processor.ts) ---
export * from './attention-policy';
// --- Autonomy safety breakers (crash-loop respawn throttle + process-growth/fork-bomb breaker; wired by common/src/tool-guardrails.ts) ---
export * from './respawn-throttle';
export * from './process-growth';
// --- Tool-output bounding (paging/truncation primitives; wired by common/src/stream/backpressure.ts + tool results) ---
export * from './tool-output-limits';


// Const-first introspection enums (string-literal union value arrays).
export { SNAPSHOT_ACTIONS } from './agent-memory-snapshot';
export { AGENT_ATTENTION_BUCKETS, AGENT_STATUS, AGENT_STATUS_TONES, SUBAGENT_LIFECYCLE_STATUS } from './agent-status';
export { FILE_OPERATION_KINDS, FILE_OPERATION_TOOLS, GIT_OPERATION_NAMES, TELEMETRY_DIAG_LEVELS } from './analytics';
export { AGENT_LIVENESS, AGENT_FINISH_DROP_CAUSES } from './attention-policy';
export { AUTO_MODE_CLASSIFIER_RESOLUTIONS } from './auto-mode';
export { BEDROCK_AUTH_AFFORDANCE_KINDS } from './bedrock';
export { SECURITY_SEVERITYS } from './code-security-patterns';
export { CONFIG_SOURCES, UPDATE_CONFIG_REASONS } from './config';
export { MODEL_SPEEDS, USAGE_SERVICE_TIERS } from './cost-tracker';
export { DUMP_ENTRY_TYPES } from './dump-prompts';
export { ENV_SECRET_CLASS } from './env-access-guard';
export { LOAD_FAILURE_CATEGORYS, SUBPROCESS_ERROR_REASONS } from './error-classifier';
export { FAULT_KINDS } from './fault-injection';
export { FILE_CHANGE_REASONS } from './file-cache';
export { HANG_TIERS } from './hang-detector';
export { HOOK_SOURCE_KINDS, HOOK_VERDICTS } from './hook-protection';
export { JET_BRAINS_IDE_TYPES } from './ide';
export { LSP_SERVER_STATES } from './lsp/client';
export { LSP_TRANSPORTS } from './lsp/config';
export { LSP_RECOMMENDATION_RESPONSES } from './lsp/recommendation';
export { HINT_PLATFORMS } from './lsp/install-hints';
export { AUTO_INSTALL_PROGRAMS, HINT_INSTALL_TIMEOUT_MS, planHintInstall, runHintInstall } from './lsp/hint-install';
export type { HintInstallPlan, HintInstallResult } from './lsp/hint-install';
export { MCP_CONNECTION_STATES } from './mcp/connection-notice';
export { MCP_CONFIG_SEVERITYS } from './mcp/manager';
export { CLIENT_AUTH_METHODS } from './mcp/oauth';
export { SECRET_REF_BACKENDS } from './mcp/secret-store';
export { CONSOLIDATION_SCHEDULE_REASONS, CONSOLIDATION_STATUS } from './memory-consolidation';
export { SESSION_FILE_TYPES } from './memory-file-detection';
export { MEMORY_PATH_SCOPES, MEMORY_SOURCES } from './memory';
export { SYSTEM_MESSAGE_LEVELS } from './message-display';
export { API_PROVIDER_CLASS, MODEL_CAPABILITY_OVERRIDES } from './model-capabilities';
export { INSTALL_PLATFORMS, PACKAGE_MANAGERS } from './package-manager';
export { PATH_TRAVERSAL_REASONS } from './path-safety';
export { CONFIG_FOLDER_SCOPES, FILE_OPERATION_TYPES, OUT_OF_WORKSPACE_PATH_DISPOSITIONS, PATH_EXPANSION_HAZARDS, PERMISSION_BEHAVIORS, PERMISSION_GRANT_TIERS, PERMISSION_PROMPT_TOOL_TYPES, SHADOW_TYPES } from './permissions';
export { PLUGIN_GATE_ERROR_CODES, PLUGIN_ID_PREFIXS } from './plugins';
export { PM_LIFECYCLE_PHASES } from './process-manager';
export { SLOW_SEVERITYS } from './profiler';
export { PROVENANCE_INTEGRITYS, PROVENANCE_SEVERITYS } from './provenance';
export { PROMPT_CACHE_SCOPES, PROMPT_CACHE_STRATEGYS } from './provider';
export { RESOURCE_TIERS } from './safe-mode';
export { SEARCH_ORDERINGS, TRANSCRIPT_ORDERINGS } from './session-search';
export { SKILLBOOK_FEEDBACKS } from './skillbook';
export { SPECULATIVE_CONFIDENCES } from './speculative-classifier';
export { AUX_QUERY_ERROR_REASONS, AUX_QUERY_SOURCES } from './title-generator';
export { APPROVAL_BEHAVIORS, APPROVAL_MATCH_MODES, APPROVAL_SCOPES } from './tool-confirmation';
export { BACKGROUND_LIVE_PHASES } from './tools/background-live-turns';
export { HEADLESS_RENDER_MODES } from './tools/bash/headless-render';
export { BASH_BLOCKED_REASONS, BASH_QUIESCENCE_STATES } from './tools/bash/quiescence';
export { WSL_VERSIONS } from './tools/bash-sandbox';
export { GIT_COMMIT_KINDS } from './tools/bash';
export { COORDINATE_MODES } from './tools/computer-use';
export { DOCKER_UNAVAILABLE_CAUSES } from './tools/docker-sandbox';
export { EDIT_MODES } from './tools/file-edit';
export { LINE_NUMBER_STYLES } from './tools/file-read-limits';
export { PDF_ERROR_REASONS } from './tools/file-read';
export { PATH_SUGGESTION_KINDS } from './tools/path-suggest';
export { COMMAND_ELEMENT_TYPES, PIPELINE_ELEMENT_TYPES, REDIRECTION_OPERATORS, STATEMENT_TYPES } from './tools/powershell-parser';
export { RIPGREP_MODES } from './tools/ripgrep-config';
export { SANDBOX_VIOLATION_KINDS } from './tools/sandbox-violations';
export { DELIVERY_WARNINGS, MESSAGE_SOURCES, MESSAGE_STATUS } from './tools/send-message';
export { SKILL_PERMISSION_DECISIONS } from './tools/skill';
export { INVOCATION_KINDS, RELAY_REJECT_REASONS, SUBAGENT_STATES } from './tools/subagent-relay';
export { CANONICAL_TASK_STATUS } from './tools/task-complete';
export { BACKEND_TYPES } from './tools/team';
export { WORKFLOW_SIZES } from './tools/workflow-size';
export { AGENT_GROUP_KINDS } from './flow-manager';
export type { AgentGroupKind } from './flow-manager';
export { AGENT_LIFECYCLE_STATES, NOTIFICATION_PRIORITYS, RETRY_ERROR_KINDS, SLASH_COMMAND_LIFECYCLE_STATES, SUBAGENT_ACTIVITYS, TOOL_GROUP_KINDS } from './types';
export { ENV_INT_STATUS } from './utils/env';
export { RELATIVE_TIME_STYLES } from './utils/format';
export { REPO_REMOTE_CLASS } from './utils/git';
export { TLSMIN_VERSIONS } from './utils/mtls';
export { PYTHON_PACKAGE_MANAGERS } from './utils/package-manager';
export { PROCESS_HARDENING_STATUS, PTRACE_HARDENING_STATUS } from './utils/process-hardening';
export { PROCESS_IDENTITY_FIELDS, PROCESS_LIVENESS_OUTCOMES } from './utils/process-identity';
export { INTERACTIVE_SHELL_TYPES } from './utils/shell';
export { TREE_COLOR_ROLES } from './utils/treeify';
export { GIT_COMMAND_CLASS } from './worktree-manager';

// Const-first enums (added exports).
export { LOG_LEVELS } from './logger';
export { CRON_LIST_STATUS } from './tools/cron-list';
export { TOOL_CATEGORYS } from './tools/tool-categories';
export { PLATFORMS } from './utils/platform';

// Const-first enumerations surfaced in the `ami --introspect` manifest
// (introspectionEnums), re-exported so the manifest reads them from one barrel.
export { OTEL_HEADERS_HELPER_ENV_VARS, KNOWN_ANALYTICS_MODEL_FAMILIES } from './analytics';
export { BEDROCK_REGION_PREFIXES } from './bedrock';
export { STOP_FAILURE_ERROR_CLASSES } from './error-classifier';
export { SAMPLING_ORIGINS, HOOK_DECISION_CLASSIFICATIONS } from './hooks';
export { MCP_SCOPE_ORDER } from './mcp/manager';
export { SENSITIVE_OAUTH_PARAMS } from './mcp/oauth';
export { EXTERNAL_PERMISSION_MODES } from './permissions';
export { USER_CONFIG_OPTION_TYPES } from './plugins';
export { PROVIDER_RESPONSE_REQUEST_ID_HEADERS, EXTRA_BODY_ENV_VARS, METADATA_USER_ID_ENV_VARS, EXTRA_METADATA_ENV_VARS, ALWAYS_ENABLE_EFFORT_ENV_VARS, DISABLE_THINKING_ENV_VARS, DISABLE_ADAPTIVE_THINKING_ENV_VARS } from './provider';
export { PROJECT_SETTINGS_SOURCES } from './safe-mode';
export { SYSTEM_PROMPT_MODES } from './skills';
export { BARE_GIT_REPO_FILES } from './tools/bash-sandbox';
export { HARDENED_PWSH_FLAGS } from './tools/bash';
export { COMPUTER_USE_ACTIONS } from './tools/computer-use';
export { EXPLORE_THOROUGHNESS_LEVELS } from './tools/task';
export { TEAM_ROLES } from './tools/team';
export { SAVE_ACKNOWLEDGEMENTS } from './tools/write-memory';
export { IMAGE_MEDIA_TYPES, AGENT_TURN_STOP_REASONS } from './types';
export { SYSTEM_CA_NODE_OPTIONS } from './utils/mtls';
export { DEFAULT_TIMEOUT_ENV } from './utils/shell';
export { KNOWN_PACKAGE_MANAGERS, KNOWN_JS_RUNTIMES } from './utils/which';
export { TASK_KILL_REASONS } from './tools/task-kill';
export { installCatalogRows, installProviderBridge, installProviderEndpoints } from './catalog-install';

// Descriptions of the values people choose from (permission modes, exit reasons, …), for the reference docs.
export { ENGINE_EVENT_DESCRIPTIONS, EXIT_REASON_DESCRIPTIONS, HOOK_CONFIG_TYPE_DESCRIPTIONS, INPUT_FORMAT_DESCRIPTIONS, MCP_TRANSPORT_DESCRIPTIONS, NOTIFICATION_CHANNEL_DESCRIPTIONS, OUTPUT_FORMAT_DESCRIPTIONS, PERMISSION_MODE_DESCRIPTIONS, SETTINGS_TIER_DESCRIPTIONS } from './value-descriptions';
export { resetConfigSnapshot } from './config';
export { resetRepositoryCaches } from './detect-repository';
export { resetApiRequestCache } from './logger-capture-api-request';
export { updateGithubRepoPathMapping } from './github-repo-path-mapping';
export { MEDIA_TOOL_IDS } from './utils/media-tools';
export { SANDBOX_CHECKS } from './mcp/chromium-sandbox';
export type { SandboxCheck } from './mcp/chromium-sandbox';
