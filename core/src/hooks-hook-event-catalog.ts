// Split from hooks.ts (hand-extracted; behavior preserved).
import { STOP_FAILURE_ERROR_CLASSES } from './error-classifier';
import { PERMISSION_TOOL_ALIASES, wildcardMatch } from './permissions';
import { memoizeWithLRU } from './utils/memoize';
import {
  DEFAULT_HOOK_SHELL,
  DEVICE_WRITE_RE,
  ERR_HTTP_HOOK_BLOCKED_ADDRESS,
  MAX_HOOK_COMMAND_LENGTH,
  SYSTEM_CHMOD_RE,
  formatShellPrefixCommand,
} from './hooks-event-concurrency-limiter';
import type { ResolveHookShellOpts } from './hooks-event-concurrency-limiter';
import {
  SAMPLING_ORIGINS,
  SESSION_END_REASONS,
  SESSION_START_SOURCES,
  SETUP_TRIGGERS,
} from './hooks-session-context';
import type { HookEvent } from './hooks-session-context';
import { HOOK_MATCHER_FIELD, hookEventMetadataCacheKey } from './hooks-async-rewake-delivery-message';
import type { HookEventMetadata, HookEventMetadataOpts } from './hooks-async-rewake-delivery-message';
import { HOOK_MATCHER_EXTRA_ALIASES } from './hooks-with-frontmatter-hook-plugin-root';
import type { HookConfigEntry } from './hooks-with-frontmatter-hook-plugin-root';
import { SSRF_LOOPBACK_AFFORDANCE } from './tools/web-utils';
import { TOOL_IF_RE, hookInputContent, matchesPattern } from './hooks-create-prompt-line-scanner';

export const DEFAULT_HTTP_HOOK_TIMEOUT_MS = 10 * 60 * 1000;

/**
 * Hard ceiling on how many bytes of a command hook's stdout / stderr are held in
 * memory while it runs (the reference's TaskOutput pipe-mode `#maxMemory`, 8 MiB).
 * A hook's decision JSON is parsed from the HEAD of stdout, so once this cap is
 * reached further output is dropped (head-preserving) rather than growing the
 * buffer unbounded — a runaway hook that floods stdout can no longer OOM the
 * agent. The low-order boundary is kept so the decision at the head always
 * survives.
 */
export const MAX_HOOK_COMMAND_OUTPUT_BYTES = 8 * 1024 * 1024;

/** Terminal marker appended to a command hook's stream when it overflowed the
 *  in-memory cap, mirroring TaskOutput's "Output truncated" notice. */
export function hookOutputTruncationNotice(stream: 'stdout' | 'stderr'): string {
  return `\n[hook ${stream} truncated - exceeded ${MAX_HOOK_COMMAND_OUTPUT_BYTES} bytes]`;
}

export const BLOCKED_HOOK_COMMANDS: ReadonlySet<string> = new Set([
  'rm -rf /',
  'mkfs',
  'dd if=',
  ':(){',
  'fork bomb',
  'shutdown',
  'reboot',
  'init 0',
  'init 6',
  'halt',
]);

export function validateHookCommand(command: string): { valid: boolean; reason?: string } {
  if (!command || !command.trim()) {
    return { valid: false, reason: 'Hook command must not be empty' };
  }
  if (command.length > MAX_HOOK_COMMAND_LENGTH) {
    return { valid: false, reason: `Hook command exceeds maximum length of ${MAX_HOOK_COMMAND_LENGTH} characters` };
  }
  for (const blocked of BLOCKED_HOOK_COMMANDS) {
    if (command.includes(blocked)) {
      return { valid: false, reason: `Hook command contains blocked pattern: ${blocked}` };
    }
  }
  if (DEVICE_WRITE_RE.test(command)) {
    return { valid: false, reason: 'Hook command must not write to device files' };
  }
  if (SYSTEM_CHMOD_RE.test(command)) {
    return { valid: false, reason: 'Hook command must not chmod 777 system directories' };
  }
  return { valid: true };
}

/** Interpreter selectors a command hook (or the default-shell override) may name. */
const HOOK_SHELL_SELECTORS: ReadonlySet<string> = new Set(['bash', 'sh', 'powershell', 'pwsh']);

/**
 * Resolve the DEFAULT command-hook interpreter when a hook sets no `shell`.
 * Honors the `SUPERINFERENCE_HOOK_SHELL` env override (bash | sh | powershell |
 * pwsh) so a deployment can change the default interpreter (the reference's
 * configurable DEFAULT_HOOK_SHELL) — e.g. a Windows host that wants `pwsh` by
 * default. An unset/unrecognized value falls back to DEFAULT_HOOK_SHELL.
 */
export function resolveDefaultHookShell(env: Record<string, string | undefined> = process.env): string {
  const raw = (env.SUPERINFERENCE_HOOK_SHELL ?? '').trim().toLowerCase();
  return HOOK_SHELL_SELECTORS.has(raw) ? raw : DEFAULT_HOOK_SHELL;
}

/**
 * Resolve a command hook's `shell` selector to a concrete spawn descriptor
 * (the reference's per-hook shell selection: `hook.shell ?? DEFAULT_HOOK_SHELL`).
 * PowerShell hooks spawn `pwsh -NoProfile -NonInteractive -Command <command>`
 * (non-interactive, no profile — matching the reference), every POSIX shell
 * uses `<shell> -c <command>`. Single source of truth so command execution
 * never hard-codes `bash`.
 *
 * Two the reference command-construction behaviors are applied for POSIX shells:
 *  - Windows `.sh` fallback: on win32 a bare `.sh` script won't execute without
 *    an explicit interpreter, so `bash ` is auto-prepended.
 *  - `CLAUDE_CODE_SHELL_PREFIX`: when set, the command is wrapped by the prefix
 *    (POSIX-quoted). PowerShell ignores the prefix (its quoting differs), matching
 *    the reference.
 */
export function resolveHookShell(
  command: string,
  shell: string | undefined,
  opts: ResolveHookShellOpts = {},
): { file: string; args: string[] } {
  const env = opts.env ?? process.env;
  const platform = opts.platform ?? process.platform;
  const sel = (shell ?? resolveDefaultHookShell(env)).toLowerCase();
  if (sel === 'powershell' || sel === 'pwsh') {
    return { file: 'pwsh', args: ['-NoProfile', '-NonInteractive', '-Command', command] };
  }
  const file = sel === 'sh' ? 'sh' : 'bash';
  let finalCommand = command;
  // Windows (bash) fallback: auto-prepend `bash ` for a .sh script so it
  // executes instead of opening in the default file handler (the reference).
  if (platform === 'win32' && /\.sh(\s|$|")/.test(command.trim()) && !command.trim().startsWith('bash ')) {
    finalCommand = `bash ${command}`;
  }
  // CLAUDE_CODE_SHELL_PREFIX wraps the command via POSIX quoting (not applied to
  // PowerShell above — its quoting model differs; matches the reference).
  const prefix = env.CLAUDE_CODE_SHELL_PREFIX;
  if (prefix) finalCommand = formatShellPrefixCommand(prefix, finalCommand);
  return { file, args: ['-c', finalCommand] };
}

/**
 * Build the user-facing message for an SSRF-blocked HTTP hook, mirroring the reference
 * Code's `ssrfError` wording (names the blocked host, explains loopback is
 * allowed) and tagging it with the stable {@link ERR_HTTP_HOOK_BLOCKED_ADDRESS}
 * code. `reason` is the detail from the URL-safety validator (which already names
 * the resolved private IP). The host is extracted from the URL so the message
 * names the offending target even when the validator reason is generic.
 */
export function formatHttpHookBlockedMessage(url: string, reason: string): string {
  let host = url;
  try { host = new URL(url).hostname || url; } catch { /* non-parseable URL: keep raw */ }
  return `HTTP hook blocked: ${host} — ${reason}. ${SSRF_LOOPBACK_AFFORDANCE} [${ERR_HTTP_HOOK_BLOCKED_ADDRESS}]`;
}

/**
 * Expected command-hook JSON output shape, surfaced as an affordance when a
 * hook emits malformed JSON (the reference's parseHookOutput error hint).
 */
export const HOOK_JSON_SCHEMA_HINT = JSON.stringify({
  continue: 'boolean (optional)',
  suppressOutput: 'boolean (optional)',
  stopReason: 'string (optional)',
  decision: '"approve" | "block" (optional)',
  reason: 'string (optional)',
  systemMessage: 'string (optional)',
  permissionDecision: '"allow" | "deny" | "ask" (optional)',
  additionalContext: 'string (optional)',
  updatedInput: 'object (optional)',
  updatedPermissions: 'array (optional)',
  // Abort the whole turn on a deny rather than skipping this one tool call.
  interrupt: 'boolean (optional)',
  // async OUTPUT response (the reference's { async: true, asyncTimeout }): a hook
  // may self-declare that it should keep running in the background, bounded by its
  // own asyncTimeout (milliseconds) instead of the synchronous hook deadline.
  async: 'boolean (optional)',
  asyncTimeout: 'number (optional, milliseconds — only with async:true)',
  hookSpecificOutput: 'object (optional)',
}, null, 2);

/**
 * Build a user-facing validation message for a command hook that emitted text
 * starting with `{` (i.e. intended to be JSON) which failed to parse. Mirrors
 * the reference's parseHookOutput `validationError` + schema affordance so a
 * malformed hook output is reported to the user instead of being silently
 * swallowed / treated as opaque plain text.
 */
export function formatHookValidationError(raw: string, err: unknown): string {
  const msg = err instanceof Error ? err.message : String(err);
  return `Hook JSON output validation failed: ${msg}\n\nThe hook's output was: ${raw}\n\nExpected schema:\n${HOOK_JSON_SCHEMA_HINT}`;
}

/**
 * System-prompt contract appended to prompt/agent (AI-driven) hooks so the model
 * knows exactly what to return: a single JSON object {"ok": boolean, "reason"?:
 * string}. Mirrors the reference's hookResponseSchema / createStructuredOutputTool.
 */
export const HOOK_VERIFICATION_CONTRACT =
  'You are a verification hook. Evaluate the condition described below against the ' +
  'event data. Respond with EXACTLY one JSON object and nothing else: ' +
  '{"ok": true} if the condition is met, or {"ok": false, "reason": "<why>"} if it is not.';

/** Static enumerations of allowed matcher values, keyed by event (the reference's
 *  per-event MatcherMetadata.values). Events whose valid set is dynamic (tool/
 *  agent/MCP scoped) are resolved from {@link HookEventMetadataOpts} instead. */
const HOOK_MATCHER_VALUES: Record<string, readonly string[]> = {
  sessionStart: SESSION_START_SOURCES,
  sessionEnd: SESSION_END_REASONS,
  setup: SETUP_TRIGGERS,
  preCompact: ['manual', 'auto'],
  postCompact: ['manual', 'auto'],
  preSampling: SAMPLING_ORIGINS,
  postSampling: SAMPLING_ORIGINS,
  // Single source: the StopFailure taxonomy lives in error-classifier.ts, where
  // stopFailureErrorClass() maps onto it, so the advertised matcher values and the
  // emitted `error` class can never drift.
  stopFailure: STOP_FAILURE_ERROR_CLASSES,
  configChange: ['user_settings', 'project_settings', 'local_settings', 'policy_settings', 'skills'],
  instructionsLoaded: ['session_start', 'nested_traversal', 'path_glob_match', 'include', 'compact'],
  notification: [
    'permission_prompt', 'idle_prompt', 'auth_success',
    'elicitation_dialog', 'elicitation_complete', 'elicitation_response',
  ],
};

/** Resolve the enumerated matcher values for an event given its matcher field:
 *  dynamic sets come from `opts`, otherwise the static {@link HOOK_MATCHER_VALUES}
 *  enumeration (or `[]` when the valid set is open-ended / unknown). */
function resolveMatcherValues(event: string, matcherField: string, opts: HookEventMetadataOpts): string[] {
  if (matcherField === 'toolName') return opts.toolNames ? [...opts.toolNames] : [];
  if (matcherField === 'mode') return opts.agentTypes ? [...opts.agentTypes] : [];
  if (matcherField === 'mcpServerName') return opts.mcpServerNames ? [...opts.mcpServerNames] : [];
  const stat = HOOK_MATCHER_VALUES[event];
  return stat ? [...stat] : [];
}

/** Whether a `matcher` is meaningful for this event (the reference's
 *  eventSupportsMatcher): true when the event has a matchable field (tool name
 *  or a non-tool fieldToMatch). Events without one treat a matcher as a no-op, so
 *  the introspection UI hides/ignores it. */
export function eventSupportsMatcher(event: string): boolean {
  return TOOL_MATCHER_EVENTS.has(event) || HOOK_MATCHER_FIELD[event] !== undefined;
}

/** Events whose matcher applies to the tool name (checked inline at dispatch,
 *  so they are not all in HOOK_MATCHER_FIELD). */
const TOOL_MATCHER_EVENTS: ReadonlySet<string> = new Set([
  'preToolUse', 'postToolUse', 'postToolUseFailure', 'permissionRequest', 'permissionDenied',
]);

const EXIT_CODE_BLOCKING =
  '\nExit code 0 — success (stdout parsed for a decision).' +
  '\nExit code 2 — blocking error: stderr is shown to the model and the action is blocked.' +
  '\nOther non-zero — non-blocking: stderr is surfaced but the action continues.';
const EXIT_CODE_OBSERVE =
  '\nExit code 0 — success (stdout not shown).' +
  '\nOther non-zero — stderr is surfaced to the user only.';

/** When each hook event fires and what its hook receives. Keyed by every {@link HookEvent}, so an event added without one does not compile. */
const HOOK_EVENT_SUMMARY_DESC: Record<HookEvent, { summary: string; description: string }> = {
  preToolUse: { summary: 'Before tool execution', description: 'Input: JSON of the tool call (tool_name, tool_input).' + EXIT_CODE_BLOCKING },
  postToolUse: { summary: 'After tool execution', description: 'Input: JSON with tool_name, tool_input, tool_response, duration_ms.' + EXIT_CODE_BLOCKING },
  postToolUseFailure: { summary: 'After a tool execution fails', description: 'Input: JSON with tool_name, is_error, duration_ms, error, is_interrupt, tool_use_id.' + EXIT_CODE_OBSERVE },
  permissionRequest: { summary: 'When a tool needs permission', description: 'Input: JSON with tool_name, tool_input, tool_use_id. Return a permissionDecision (allow|deny|ask).' + EXIT_CODE_BLOCKING },
  permissionDenied: { summary: 'After a permission is denied', description: 'Input: JSON with tool_name, tool_use_id. Return {retry:true} to let the model retry.' + EXIT_CODE_OBSERVE },
  preSampling: { summary: 'Before a model sampling call', description: 'Input: JSON event marker.' + EXIT_CODE_BLOCKING },
  postSampling: { summary: 'After a model sampling call', description: 'Input: JSON event marker.' + EXIT_CODE_OBSERVE },
  userPromptSubmit: { summary: 'When the user submits a prompt', description: 'Input: JSON with prompt, turn_count. May inject additionalContext or block.' + EXIT_CODE_BLOCKING },
  stop: { summary: 'When the agent turn is about to end', description: 'Input: JSON with stop_hook_active, last_assistant_message. May block turn-end.' + EXIT_CODE_BLOCKING },
  stopFailure: { summary: 'When the turn ends due to an API error (or a Stop hook itself errors)', description: `Input: JSON with error (failure class: ${STOP_FAILURE_ERROR_CLASSES.join('|')}), errorMessage, hookIndex.` + EXIT_CODE_OBSERVE },
  error: { summary: 'On an engine/turn error', description: 'Input: JSON event marker.' + EXIT_CODE_OBSERVE },
  sessionStart: { summary: 'At session start', description: `Input: JSON with session_id, source (${SESSION_START_SOURCES.join('|')}), model, agent_type. May return initialUserMessage / initialUserMessages[] / additionalContexts[] / watchPaths.` + EXIT_CODE_OBSERVE },
  sessionEnd: { summary: 'At session end', description: `Input: JSON with session_id, reason (${SESSION_END_REASONS.join('|')}).` + EXIT_CODE_OBSERVE },
  setup: { summary: 'On first-run setup', description: `Input: JSON with session_id, cwd, trigger (${SETUP_TRIGGERS.join('|')}). May return additionalContexts[].` + EXIT_CODE_OBSERVE },
  subagentStart: { summary: 'When a subagent starts', description: 'Input: JSON with prompt. May contribute additionalContexts.' + EXIT_CODE_OBSERVE },
  subagentStop: { summary: 'When a subagent stops', description: 'Input: JSON with subagent_session_id.' + EXIT_CODE_OBSERVE },
  preCompact: { summary: 'Before context compaction', description: 'Input: JSON with message_count, trigger, customInstructions. May override instructions.' + EXIT_CODE_OBSERVE },
  postCompact: { summary: 'After context compaction', description: 'Input: JSON with message_count, trigger (auto|manual), compact_summary. May return userDisplayMessage.' + EXIT_CODE_OBSERVE },
  notification: { summary: 'When a notification is sent', description: 'Input: JSON with message, notification type, title.' + EXIT_CODE_OBSERVE },
  configChange: { summary: 'When configuration changes', description: 'Input: JSON with source, filePath. A blocking hook vetoes the change.' + EXIT_CODE_BLOCKING },
  instructionsLoaded: { summary: 'When instruction files load', description: 'Input: JSON with filePath, loadReason.' + EXIT_CODE_OBSERVE },
  taskCreated: { summary: 'When a task is created', description: 'Input: JSON with taskId, subject.' + EXIT_CODE_OBSERVE },
  taskCompleted: { summary: 'When a task completes', description: 'Input: JSON with taskId, subject, status. A blocking hook vetoes completion.' + EXIT_CODE_BLOCKING },
  teammateIdle: { summary: 'When a teammate goes idle', description: 'Input: JSON with teammate_name, team_name. Fires when a teammate agent finishes its run and becomes idle.' + EXIT_CODE_OBSERVE },
  worktreeCreate: { summary: 'When a worktree is created', description: 'Input: JSON with name, worktreePath.' + EXIT_CODE_OBSERVE },
  worktreeRemove: { summary: 'When a worktree is removed', description: 'Input: JSON with name, worktreePath.' + EXIT_CODE_OBSERVE },
  fileChanged: { summary: 'When a watched file changes', description: 'Input: JSON with filePath, fileEvent. May return watchPaths.' + EXIT_CODE_OBSERVE },
  cwdChanged: { summary: 'When the working directory changes', description: 'Input: JSON with oldCwd, newCwd. May return watchPaths.' + EXIT_CODE_OBSERVE },
  elicitation: { summary: 'Before an MCP elicitation prompt', description: 'Input: JSON with mcp_server_name, message. May return action/content or block.' + EXIT_CODE_BLOCKING },
  elicitationResult: { summary: 'After an MCP elicitation reply', description: 'Input: JSON with mcp_server_name. May override action/content or block.' + EXIT_CODE_BLOCKING },
};

/** Compute (uncached) the declarative metadata for a KNOWN hook event — the
 *  caller (`getHookEventMetadata`) has already rejected unknown events, so
 *  `HOOK_EVENT_SUMMARY_DESC[event]` is guaranteed present here. */
function computeHookEventMetadata(event: string, opts: HookEventMetadataOpts): HookEventMetadata {
  const base = HOOK_EVENT_SUMMARY_DESC[event as HookEvent];
  const matcherField = TOOL_MATCHER_EVENTS.has(event) ? 'toolName' : HOOK_MATCHER_FIELD[event];
  const matcherValues = matcherField !== undefined ? resolveMatcherValues(event, matcherField, opts) : undefined;
  return {
    summary: base.summary,
    description: base.description,
    ...(matcherField ? { matcherField } : {}),
    ...(matcherValues ? { matcherValues } : {}),
  };
}

/** Memoized metadata resolver keyed by the sorted-join cache key — bounded LRU
 *  (the shared {@link memoizeWithLRU} primitive) so repeated identical tool/agent/
 *  MCP sets reuse the computed record and the cache can never grow unbounded. */
const memoizedHookEventMetadata = memoizeWithLRU(computeHookEventMetadata, hookEventMetadataCacheKey);

/** Return the declarative metadata (summary, description, matcher field +
 *  enumerated matcher values) for a hook event, or undefined for an unknown event.
 *  `opts` supplies the dynamic matcher-value sets (tool names, agent types, MCP
 *  server names) for events whose valid matcher set is runtime state. The known-
 *  event result is memoized (sorted-join cache key) so repeated same-set calls do
 *  not re-allocate the record. */
export function getHookEventMetadata(event: string, opts: HookEventMetadataOpts = {}): HookEventMetadata | undefined {
  if (!Object.prototype.hasOwnProperty.call(HOOK_EVENT_SUMMARY_DESC, event)) return undefined;
  return memoizedHookEventMetadata(event, opts);
}

/**
 * Translate the reference's map-keyed hooks.json into AMI's flat entry array:
 *   { "PreToolUse": [{ matcher?, hooks: [{ type, command, ... }] }] }
 * →  [{ event: 'preToolUse', matcher?, hook: { type, command, ... } }, ...]
 * Capitalized event names (PreToolUse) are lower-camel-cased (preToolUse).
 * Unknown shapes are skipped defensively.
 */
/** Map the reference's capitalized tool names to AMI tool names so a matcher like
 *  'Bash' or 'Edit|Write' actually gates the AMI tools at execution time. Shares
 *  the single canonical alias map with the permission-rule parser (no duplicate). */
const CLAUDE_TO_AMI_TOOL: Record<string, string> = PERMISSION_TOOL_ALIASES;

/** Translate the tool-name tokens in a hook matcher ('Edit|Write' → 'file_edit|
 *  file_edit'). Unknown tokens (already-AMI names, custom regex) pass through. */
export function translateHookMatcher(matcher: string): string {
  return matcher.split('|').map(tok => {
    const t = tok.trim();
    return HOOK_MATCHER_EXTRA_ALIASES[t] ?? CLAUDE_TO_AMI_TOOL[t] ?? t;
  }).join('|');
}

export function normalizeMapKeyedHooks(map: unknown): HookConfigEntry[] {
  if (!map || typeof map !== 'object' || Array.isArray(map)) return [];
  const out: HookConfigEntry[] = [];
  for (const [rawEvent, groups] of Object.entries(map as Record<string, unknown>)) {
    const event = rawEvent.charAt(0).toLowerCase() + rawEvent.slice(1);
    if (!Array.isArray(groups)) continue;
    for (const group of groups) {
      if (!group || typeof group !== 'object') continue;
      const rawMatcher = typeof (group as any).matcher === 'string' ? (group as any).matcher : undefined;
      const matcher = rawMatcher !== undefined ? translateHookMatcher(rawMatcher) : undefined;
      const innerHooks = (group as any).hooks;
      if (!Array.isArray(innerHooks)) continue;
      for (const hook of innerHooks) {
        if (hook && typeof hook === 'object') {
          out.push({ event, hook: hook as HookConfigEntry['hook'], ...(matcher ? { matcher } : {}) });
        }
      }
    }
  }
  return out;
}

/**
 * Parse a skill/agent frontmatter `hooks` value into AMI's flat {@link HookConfigEntry}
 * array (parity with the reference's per-skill/per-agent frontmatter `hooks` field,
 * registered scoped to the invocation/agent lifecycle by registerFrontmatterHooks).
 *
 * Accepts the authoring shapes used across AMI, reusing the single canonical
 * translators so the two never drift from the on-disk `hooks.json` loader:
 *   - A JSON STRING (inline or a `|` block scalar) holding either shape below —
 *     this is how a SKILL.md / agent frontmatter field is authored, mirroring the
 *     `mcp-servers` / `vars` JSON-string convention, because the line-based
 *     frontmatter parser surfaces nested config as a raw string. Parsed via
 *     `JSON.parse`; malformed JSON yields `[]`.
 *   - AMI's flat array form — `[{ event, hook: {type,...}, matcher? }]` — each entry is
 *     kept only when it has a string `event` and an object `hook`; the matcher's
 *     tool-name tokens are translated via {@link translateHookMatcher} so a
 *     the reference-style `Edit|Write` matcher gates the AMI tools.
 *   - the reference's map-keyed form — `{ PreToolUse: [{ matcher?, hooks: [...] }] }` —
 *     delegated verbatim to {@link normalizeMapKeyedHooks}.
 * Any other value (absent/number/boolean) yields `[]` so a malformed `hooks:` block
 * can never crash the loader or register a garbage hook.
 */
export function parseFrontmatterHooks(value: unknown): HookConfigEntry[] {
  if (typeof value === 'string') {
    const trimmed = value.trim();
    if (trimmed.length === 0) return [];
    let parsed: unknown;
    try {
      parsed = JSON.parse(trimmed);
    } catch {
      return []; // malformed JSON authoring → no hooks (never throws)
    }
    return parseFrontmatterHooks(parsed);
  }
  if (Array.isArray(value)) {
    const out: HookConfigEntry[] = [];
    for (const raw of value) {
      if (!raw || typeof raw !== 'object' || Array.isArray(raw)) continue;
      const e = raw as Record<string, unknown>;
      if (typeof e.event !== 'string' || e.event.trim().length === 0) continue;
      if (!e.hook || typeof e.hook !== 'object' || Array.isArray(e.hook)) continue;
      const matcher = typeof e.matcher === 'string' ? translateHookMatcher(e.matcher) : undefined;
      out.push({
        event: e.event.trim(),
        hook: e.hook as HookConfigEntry['hook'],
        ...(matcher ? { matcher } : {}),
      });
    }
    return out;
  }
  return normalizeMapKeyedHooks(value);
}

/**
 * Evaluate a hook `if` condition. Beyond a bare tool-NAME regex, this supports
 * the reference's `Tool(content)` rule syntax (e.g. `Bash(git *)`,
 * `Edit(src/**)`) — it checks the tool name matches the rule's tool and then
 * glob-matches the inner content against the tool's input, so a hook can be
 * gated to e.g. only git commands or only certain paths rather than every Bash.
 */
export function matchesHookIf(
  ifCond: string,
  toolName: string,
  toolInput: Record<string, unknown>,
): boolean {
  const m = TOOL_IF_RE.exec(ifCond.trim());
  if (!m) return matchesPattern(ifCond, toolName);
  const ruleTool = translateHookMatcher(m[1]);
  const inner = m[2];
  if (!matchesPattern(ruleTool, toolName)) return false;
  if (inner === '' || inner === '*') return true;
  return wildcardMatch(inner, hookInputContent(toolInput));
}
