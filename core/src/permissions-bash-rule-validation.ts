// Split from permissions-bash-rule-matching.ts (move-only).
import {
  AGENT_TOOL_NAME,
  LEGACY_AGENT_TOOL_NAME,
  TOOL_PATTERN_CLASS,
  countUnescapedChar,
  findFirstUnescapedChar,
  findLastUnescapedChar,
  isEscapedAt,
  mcpInfoFromString,
  unescapeRuleContent,
} from './permissions-validate-permission-update';
import type { PermissionRuleValue, ToolPatternClass } from './permissions-validate-permission-update';
import { formatPermissionRuleError, TOOL_CONTENT_VALIDATORS } from './permissions-get-skill-scope-rule';
import type { ToolContentValidator } from './permissions-get-skill-scope-rule';
import { SHELL_WRAPPERS } from './permissions-shell-wrappers';

export const SAFE_ENV_VARS = new Set([
  'NODE_ENV', 'LANG', 'LC_ALL', 'LC_CTYPE', 'TERM', 'COLORTERM',
  'NO_COLOR', 'FORCE_COLOR', 'RUST_LOG', 'RUST_BACKTRACE',
  'GOOS', 'GOARCH', 'GOPATH', 'GOBIN', 'GOROOT',
  'PYTHONDONTWRITEBYTECODE', 'PYTHONUNBUFFERED', 'VIRTUAL_ENV',
  'EDITOR', 'VISUAL', 'PAGER', 'LESS', 'TZ',
  'CI', 'GITHUB_ACTIONS', 'GITLAB_CI', 'JENKINS_URL',
  'npm_config_loglevel', 'npm_config_registry',
  'CARGO_HOME', 'RUSTUP_HOME',
  // Extended curated allowlist (parity with the reference's SAFE_ENV_VARS, bashPermissions):
  // pytest configuration — disable plugin autoload / enable debug tracing.
  'PYTEST_DISABLE_PLUGIN_AUTOLOAD', 'PYTEST_DEBUG',
  // Extended locale controls beyond the base LANG/LC_ALL/LC_CTYPE set.
  'LANGUAGE', 'LC_TIME', 'CHARSET',
  // Color / display tooling — purely cosmetic, never a code-exec or exfil vector.
  'LS_COLORS', 'LSCOLORS', 'GREP_COLORS', 'GCC_COLORS',
  'TIME_STYLE', 'BLOCK_SIZE', 'BLOCKSIZE',
  // Go build flags — select module/cgo/experiment behavior, not a secrets vector.
  'GO111MODULE', 'CGO_ENABLED', 'GOEXPERIMENT',
]);

export function stripSafeEnvVars(command: string): string {
  // eslint-disable-next-line security/detect-unsafe-regex
  return command.replace(/^(\s*(?:\w+=\S+\s+)*)/g, (match) => {
    const assignments = match.trim().split(/\s+/);
    const unsafe = assignments.filter(a => {
      const varName = a.split('=')[0];
      return !SAFE_ENV_VARS.has(varName);
    });
    return unsafe.length > 0 ? unsafe.join(' ') + ' ' : '';
  });
}

export function stripEnvVarPrefix(cmd: string, safeEnvOnly = false): string {
  // Allow-rule matching passes safeEnvOnly=true: only provably-harmless env vars
  // (SAFE_ENV_VARS) are stripped, so an escalation prefix like `PATH=/evil` or
  // `LD_PRELOAD=x` STAYS in the command and breaks the match — forcing a prompt
  // instead of silently auto-approving. Deny/ask matching strips ALL assignments
  // aggressively so a denied command cannot hide behind any env-var prefix.
  // Mirrors the reference's split (allow = safe-list strip, deny = strip-all).
  if (safeEnvOnly) {
    // Drop leading assignments one at a time, but STOP at the first non-safe var
    // (it stays, breaking any allow match). The command tail is preserved exactly.
    // Allow matching is single-pass and never strips wrappers — auto-approving a
    // wrapped/escalated form (`sudo git status`) must NOT match a `git status`
    // allow rule — so de-obfuscation can only ever force a prompt, never broaden.
    let s = cmd;
    for (;;) {
      const m = s.match(/^\s*([A-Za-z_]\w*)=(?:"[^"]*"|'[^']*'|\S+)\s+/);
      if (!m || !SAFE_ENV_VARS.has(m[1]!)) break;
      s = s.slice(m[0].length);
    }
    return s;
  }
  // Deny/ask matching: strip ALL leading env assignments AND privilege/shell
  // wrappers (sudo, env, bash -c, eval, timeout, …), iterating both to a FIXED
  // POINT so interleaved layers fully reduce. A single pass stops at the first
  // non-wrapper token, so `timeout 5 FOO=bar curl` would keep the `FOO=bar`
  // prefix and miss a `curl` deny rule; looping reduces it to `curl` (strip
  // `timeout 5` → strip `FOO=bar` → `curl`). Mirrors the reference's fixed-point
  // composition of stripSafeWrappers + stripAllLeadingEnvVars for deny rules.
  let stripped = cmd;
  for (;;) {
    const before = stripped;
    // eslint-disable-next-line security/detect-unsafe-regex -- anchored, disjoint alternation
    stripped = stripped.replace(/^(\s*[A-Za-z_]\w*=(?:"[^"]*"|'[^']*'|\S+)\s+)+/, '');
    const tokens = stripped.split(/\s+/);
    let i = 0;
    while (i < tokens.length && SHELL_WRAPPERS.has(tokens[i]!)) {
      i++;
      // Skip flags — including Windows cmd-style `/c`, `/k`, `/q` switches (an
      // exact `/x` or `/x:value` token), so `cmd /c <denied>` reduces to the
      // inner command. A path operand (`/usr/bin`) is >1 char and is preserved.
      while (i < tokens.length && (tokens[i]!.startsWith('-') || /^\/[a-zA-Z]$/.test(tokens[i]!))) i++;
      while (i < tokens.length && /^[A-Za-z_]\w*=/.test(tokens[i]!)) i++;
      // A numeric operand belongs to the wrapper, not the wrapped command:
      // `timeout 5 CMD` / `timeout 1m CMD` (duration), `nice 10 CMD` /
      // `ionice 2 CMD` (priority). Skip it so the deny/ask match reaches the real
      // command (`timeout 5 rm -rf /` must still hit a `rm` deny rule).
      while (i < tokens.length && /^\d+[smhd]?$/.test(tokens[i]!)) i++;
    }
    if (i > 0 && i < tokens.length) stripped = tokens.slice(i).join(' ');
    if (stripped === before) break;
  }
  return stripped;
}

export const PERMISSION_TOOL_ALIASES: Record<string, string> = {
  Bash: 'bash', Read: 'file_read', Edit: 'file_edit', Write: 'file_edit',
  MultiEdit: 'file_edit', Glob: 'glob', Grep: 'grep', LS: 'list_dir',
  WebFetch: 'web_fetch', WebSearch: 'web_search', NotebookEdit: 'notebook_edit',
  [AGENT_TOOL_NAME]: 'task', [LEGACY_AGENT_TOOL_NAME]: 'task', TodoWrite: 'todo_write', Skill: 'skill',
  // AMI legacy aliases
  KillShell: 'task_stop', BashOutputTool: 'task_output', AgentOutputTool: 'task_output',
};

/** Canonicalize a tool name used in a permission rule (legacy/alias → current). */
export function normalizeToolName(name: string): string {
  return PERMISSION_TOOL_ALIASES[name] ?? name;
}

/**
 * Reverse of {@link normalizeToolName}: given a CANONICAL AMI tool name, return
 * every legacy / cross-framework alias that maps to it (the keys of
 * {@link PERMISSION_TOOL_ALIASES} whose value is `canonicalName`), sorted for
 * stable display. This is the inverse boundary the reference exposes as
 * `getLegacyToolNames` (utils/permissions/permissionRuleParser.ts L35-41): a rule
 * written against the current name can be expanded to the historical/aliased
 * spellings, and an introspection / diagnostic surface can tell the user "tool X
 * also matches legacy names […]" when displaying a permission rule. Matching
 * already works both ways (both sides go through {@link normalizeToolName}); this
 * is purely for enumeration/display. Returns `[]` for a tool with no aliases.
 */
export function getLegacyToolNames(canonicalName: string): string[] {
  const result: string[] = [];
  for (const [alias, canonical] of Object.entries(PERMISSION_TOOL_ALIASES)) {
    if (canonical === canonicalName && alias !== canonicalName) result.push(alias);
  }
  return result.sort();
}

/** The pattern class of a tool's permission-rule content, or `undefined` for a
 *  tool that uses a custom content validator (not file-glob / bash-wildcard). */
export function toolPatternClass(toolName: string): ToolPatternClass | undefined {
  return TOOL_PATTERN_CLASS[normalizeToolName(toolName)];
}

/** True when a tool's permission patterns are filesystem GLOBS (`*.ts`,
 *  `src/**`) — `:*` is Bash-only syntax here and mid-path wildcards are suspect. */
export function isFilePatternTool(toolName: string): boolean {
  return toolPatternClass(toolName) === 'file';
}

/** True when a tool's permission patterns are bash command prefixes/wildcards
 *  (free `*` plus the legacy `command:*` prefix form). */
export function isBashPrefixTool(toolName: string): boolean {
  return toolPatternClass(toolName) === 'bash';
}

/**
 * Parse a canonical permission-rule string into `{ toolName, ruleContent? }`,
 * honouring escaped parentheses and canonicalizing the tool name. `Tool()` and
 * `Tool(*)` collapse to a tool-wide rule (no ruleContent). Mirrors the reference's
 * permissionRuleValueFromString.
 */
export function permissionRuleValueFromString(ruleString: string): PermissionRuleValue {
  const openParenIndex = findFirstUnescapedChar(ruleString, '(');
  if (openParenIndex === -1) return { toolName: normalizeToolName(ruleString) };
  const closeParenIndex = findLastUnescapedChar(ruleString, ')');
  if (closeParenIndex === -1 || closeParenIndex <= openParenIndex) {
    return { toolName: normalizeToolName(ruleString) };
  }
  if (closeParenIndex !== ruleString.length - 1) {
    return { toolName: normalizeToolName(ruleString) };
  }
  const toolName = ruleString.substring(0, openParenIndex);
  const rawContent = ruleString.substring(openParenIndex + 1, closeParenIndex);
  if (!toolName) return { toolName: normalizeToolName(ruleString) };
  if (rawContent === '' || rawContent === '*') return { toolName: normalizeToolName(toolName) };
  return { toolName: normalizeToolName(toolName), ruleContent: unescapeRuleContent(rawContent) };
}

export function deriveWebFetchDomainRuleContent(input: Record<string, unknown>): string | null {
  const url = input.url;
  if (typeof url !== 'string' || url.length === 0) return null;
  try {
    const hostname = new URL(url).hostname;
    return hostname ? hostname.toLowerCase() : null;
  } catch {
    return null;
  }
}

/**
 * The pluggable per-tool content validator for `toolName`, or `undefined` when the
 * tool uses only the generic bash/file-glob pattern checks. The name is
 * canonicalized first, so a reference-spelled `WebFetch`/`WebSearch` resolves to the
 * same validator as `web_fetch`/`web_search`. Parity with the reference's
 * `getCustomValidation` (utils/settings/permissionValidation.ts L137-143).
 */
export function getCustomValidation(toolName: string): ToolContentValidator | undefined {
  return TOOL_CONTENT_VALIDATORS[normalizeToolName(toolName)];
}

/**
 * Validate a user-supplied permission-rule string, returning an actionable
 * diagnostic. Catches empty rules, mismatched / empty parentheses, empty tool
 * names, and bash/file pattern mistakes (`:*` placement, `:*` in file patterns).
 * Mirrors the reference's validatePermissionRule, minus the reference-specific
 * uppercase-first convention (AMI canonical tool names are lowercase); the
 * per-tool content checks run through the pluggable {@link getCustomValidation}
 * registry (parity with the reference's customValidation hook).
 */
export function validatePermissionRule(rule: string): {
  valid: boolean; error?: string; suggestion?: string; examples?: string[];
} {
  if (!rule || rule.trim() === '') {
    return { valid: false, error: 'Permission rule cannot be empty' };
  }
  let openCount = 0, closeCount = 0;
  for (let i = 0; i < rule.length; i++) {
    if (rule[i] === '(' && !isEscapedAt(rule, i)) openCount++;
    if (rule[i] === ')' && !isEscapedAt(rule, i)) closeCount++;
  }
  if (openCount !== closeCount) {
    return {
      valid: false, error: 'Mismatched parentheses',
      suggestion: 'Ensure all opening parentheses have matching closing parentheses',
    };
  }
  // Empty parentheses (escape-aware).
  for (let i = 0; i < rule.length - 1; i++) {
    if (rule[i] === '(' && rule[i + 1] === ')' && !isEscapedAt(rule, i)) {
      const toolName = rule.substring(0, rule.indexOf('('));
      if (!toolName) {
        return {
          valid: false, error: 'Empty parentheses with no tool name',
          suggestion: 'Specify a tool name before the parentheses',
        };
      }
      return {
        valid: false, error: 'Empty parentheses',
        suggestion: `Either specify a pattern or use just "${toolName}" without parentheses`,
        examples: [`${toolName}`, `${toolName}(some-pattern)`],
      };
    }
  }
  const parsed = permissionRuleValueFromString(rule);
  // Empty / whitespace-only rules are rejected above; every remaining input yields a
  // non-empty `toolName` via `normalizeToolName` (including the `(`…`)` fallback path),
  // so a second "empty tool name" check was unreachable duplicate validation.
  // MCP-rule validation (before the generic tool checks). An MCP rule scopes a
  // whole server (`mcp__server`), all its tools (`mcp__server__*`), or one tool
  // (`mcp__server__tool`) — it never carries a parenthesized pattern. Check BOTH
  // the parsed ruleContent AND the raw '(' count, because the parser normalizes a
  // standalone wildcard (`mcp__server(*)`) to a pattern-less name. Mirrors
  // the reference's permissionValidation MCP branch.
  const mcpInfo = mcpInfoFromString(parsed.toolName);
  if (mcpInfo) {
    if (parsed.ruleContent !== undefined || countUnescapedChar(rule, '(') > 0) {
      return {
        valid: false,
        error: 'MCP rules do not support patterns in parentheses',
        suggestion: `Use "${parsed.toolName}" without parentheses, or use "mcp__${mcpInfo.serverName}__*" for all tools`,
        examples: [
          `mcp__${mcpInfo.serverName}`,
          `mcp__${mcpInfo.serverName}__*`,
          mcpInfo.toolName && mcpInfo.toolName !== '*'
            ? `mcp__${mcpInfo.serverName}__${mcpInfo.toolName}`
            : undefined,
        ].filter(Boolean) as string[],
      };
    }
    return { valid: true };
  }
  // Bash prefix-rule mistakes: `:*` must be at the end and non-empty.
  if (isBashPrefixTool(parsed.toolName) && parsed.ruleContent !== undefined) {
    const content = parsed.ruleContent;
    if (content === ':*') {
      return {
        valid: false, error: 'Prefix cannot be empty before :*',
        suggestion: 'Specify a command prefix before :*',
        examples: ['bash(npm:*)', 'bash(git:*)'],
      };
    }
    if (content.includes(':*') && !content.endsWith(':*')) {
      return {
        valid: false, error: 'The :* pattern must be at the end',
        suggestion: 'Move :* to the end for prefix matching, or use * for wildcard matching',
        examples: ['bash(npm run:*) - prefix matching', 'bash(npm run *) - wildcard matching'],
      };
    }
  }
  // File-pattern-tool mistakes (file_read / file_edit / glob / notebook_edit):
  // their rule content is a filesystem GLOB, so the bash-only `:*` prefix form is
  // invalid, and a wildcard that is not at a path boundary usually signals a
  // confused pattern. Mirrors the reference's permissionValidation file-tool branch
  // (utils/settings/permissionValidation.ts L199-236).
  if (isFilePatternTool(parsed.toolName) && parsed.ruleContent !== undefined) {
    const content = parsed.ruleContent;
    // `:*` is Bash prefix syntax — point the user at glob patterns instead.
    if (content.includes(':*')) {
      return {
        valid: false, error: 'The ":*" syntax is only for Bash prefix rules',
        suggestion: 'Use glob patterns like "*" or "**" for file matching',
        examples: [
          `${parsed.toolName}(*.ts) - matches .ts files`,
          `${parsed.toolName}(src/**) - matches all files in src`,
          `${parsed.toolName}(**/*.test.ts) - matches test files`,
        ],
      };
    }
    // A `*` that is not at a path boundary (start, end, `**`, `/*`, `*.`, `*)`)
    // is usually a mistake. `**` anywhere is always accepted (recursive glob).
    if (
      content.includes('*') &&
      !/^\*|\*$|\*\*|\/\*|\*\.|\*\)/.test(content) &&
      !content.includes('**')
    ) {
      return {
        valid: false, error: 'Wildcard placement might be incorrect',
        suggestion: 'Wildcards are typically used at path boundaries',
        examples: [
          `${parsed.toolName}(*.js) - all .js files`,
          `${parsed.toolName}(src/*) - all files directly in src`,
          `${parsed.toolName}(src/**) - all files recursively in src`,
        ],
      };
    }
  }
  // Per-tool content validation via the pluggable {@link TOOL_CONTENT_VALIDATORS}
  // registry (the reference's toolValidationConfig customValidation hook). Consulted for
  // any tool with a registered validator (WebFetch domains, WebSearch terms, …).
  if (parsed.ruleContent !== undefined) {
    const customValidation = getCustomValidation(parsed.toolName);
    if (customValidation) {
      const customResult = customValidation(parsed.ruleContent);
      if (!customResult.valid) return customResult;
    }
  }
  return { valid: true };
}

/**
 * Fault-tolerant filter over a raw array of permission-rule STRINGS (the
 * `permissions.{allow,deny,ask}` settings.json form). Drops every entry that is
 * not a string or that fails {@link validatePermissionRule}, keeping the rest so
 * one malformed rule cannot poison the whole settings file, and returns a
 * human-readable warning per dropped rule. Fail-open-safe: on any unexpected
 * shape the entry is skipped with a warning rather than throwing. Mirrors
 * the reference's filterInvalidPermissionRules (settings/validation.ts) wording.
 */
export function filterInvalidPermissionRules(
  rules: unknown,
  key = 'permissions',
): { kept: string[]; warnings: string[] } {
  const kept: string[] = [];
  const warnings: string[] = [];
  if (!Array.isArray(rules)) return { kept, warnings };
  for (const entry of rules) {
    if (typeof entry !== 'string') {
      warnings.push(`Non-string value in ${key} array was removed`);
      continue;
    }
    const result = validatePermissionRule(entry);
    if (result.valid) {
      kept.push(entry);
      continue;
    }
    warnings.push(`Invalid permission rule "${entry}" was skipped: ${formatPermissionRuleError(result)}`);
  }
  return { kept, warnings };
}
