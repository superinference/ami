// Split from permissions.ts (move-only).
import * as path from 'path';
import * as os from 'os';
import { globToRegexSource } from './glob-to-regex';
import { memoizeWithLRU } from './utils/memoize';
import { DEFAULT_MAX_PATTERN_LENGTH } from './safe-regex';
import { deobfuscateEnvExpansion } from './tools/command-normalize';
import { canonicalizePowerShellCommandName } from './tools/powershell-security';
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
import {
  ENV_VAR_ASSIGN_RE,
  MAX_SUBCOMMANDS_FOR_SECURITY_CHECK,
  extractCommandSubstitutions,
  normalizeCommandForMatching,
  patternWithRoot,
  splitCompoundCommand,
} from './permissions-strip-output-redirections';
import { commandHasRulePrefix, stripSingleQuotedSpans } from './permissions-policy-memo';
import { formatPermissionRuleError, TOOL_CONTENT_VALIDATORS, permissionRuleExtractPrefix } from './permissions-get-skill-scope-rule';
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

/**
 * Compile+cache a glob pattern's regex, bounded via the shared LRU memoizer so a
 * long-lived process matching many distinct rules can never grow this cache
 * without bound (dotAll `s`: `*` also spans embedded newlines, so a rule like
 * `*rm -rf*` still matches a multi-line command and a deny cannot be bypassed by
 * splitting the command across lines — the reference's dotAll wildcard matching).
 */
const _compilePattern = memoizeWithLRU(
  // The cache key is prefixed with `i` (case-insensitive) or `s` (case-sensitive)
  // so the two flavours of the same pattern don't collide in the LRU.
  (key: string): RegExp => new RegExp(`^${globToRegexSource(key.slice(1))}$`, key[0] === 'i' ? 'si' : 's'),
  (key: string) => key,
  1000,
);
/**
 * Match a glob-like pattern (only `*` is special, expanding to any run of
 * characters; every other metachar is escaped) against a value. This is the
 * canonical wildcard matcher reused by MCP-server allowlists, permission rules
 * and the HTTP-hook URL allowlist — do not re-implement it per site.
 *
 * `caseInsensitive` (default false) adds the regex `i` flag, mirroring the reference's
 * `matchWildcardPattern(pattern, command, caseInsensitive)` (shellRuleMatching.ts
 * L90-L94/L150). It is used for case-insensitive filesystems (macOS/Windows) where
 * a path deny/allow rule should match regardless of letter-case.
 */
export function wildcardMatch(pattern: string, value: string, caseInsensitive = false): boolean {
  return matchPattern(pattern, value, caseInsensitive);
}

export function matchPattern(pattern: string, value: string, caseInsensitive = false): boolean {
  if (pattern.includes('\x00') || value.includes('\x00')) return false;
  // Length cap (shared with the untrusted-regex pre-validator): a permission/
  // hook matcher comes from settings, a plugin's hooks.json, or a model-supplied
  // plan-mode rule. Each `*` expands to `.*`, so a pathologically long matcher
  // compiles into a correspondingly huge regex whose `^.*…$` scan over a crafted
  // value is a ReDoS vector on the single engine thread. A matcher far longer
  // than any legitimate command/URL/path is refused (never matches) up front,
  // before it can be compiled or run — mirroring the length cap in
  // {@link findUnsafePatternReason}. The literal `*` match-all above is exempt.
  if (pattern.length > DEFAULT_MAX_PATTERN_LENGTH) return false;
  if (pattern === '*') return true;
  if (caseInsensitive
    ? pattern.toLowerCase() === value.toLowerCase()
    : pattern === value) return true;

  return _compilePattern((caseInsensitive ? 'i' : 's') + pattern).test(value);
}

/**
 * Match a ROOTED file-rule pattern (`//…`, `~/…`, `/…`) against an absolute
 * candidate path after resolving the pattern against its root via
 * {@link patternWithRoot}. Returns `null` for a root-agnostic (bare / `./`) pattern
 * so the caller falls back to AMI's existing raw-glob matcher — this keeps
 * bare-pattern behavior byte-for-byte unchanged and makes the rooted-form resolution
 * purely ADDITIVE (it can only make a rooted rule that previously could not match
 * start matching the file it names).
 *
 * A trailing `/**` is treated gitignore-style: it matches BOTH the directory itself
 * and everything inside it (parity with the reference stripping `/**` before handing the
 * pattern to the `ignore` library, which matches a bare `dir` against `dir` and
 * `dir/anything`).
 */
export function matchRootedFileRulePattern(
  pattern: string,
  absPath: string,
  opts: { sourceRoot?: string; home?: string; caseInsensitive?: boolean } = {},
): boolean | null {
  const { relativePattern, root } = patternWithRoot(
    pattern,
    opts.sourceRoot ?? process.cwd(),
    opts.home ?? os.homedir(),
  );
  if (root === null) return null; // root-agnostic — caller uses the raw matcher
  const ci = opts.caseInsensitive ?? false;
  const absPattern = path.posix.join(root.replace(/\\/g, '/'), relativePattern);
  const candidate = absPath.replace(/\\/g, '/');
  if (absPattern.endsWith('/**')) {
    const base = absPattern.slice(0, -3);
    if (ci ? candidate.toLowerCase() === base.toLowerCase() : candidate === base) return true;
  }
  return matchPattern(absPattern, candidate, ci);
}

/**
 * Match a bash command against a permission rule pattern, handling:
 * 1. Line continuation normalization (\<newline> → join)
 * 2. Compound command decomposition:
 *    - allow rules: ALL sub-commands must match (prevents "git status && rm -rf /")
 *    - deny rules: ANY sub-command matching triggers deny
 */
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

function matchBashSub(pattern: string, sub: string, ruleAction: 'allow' | 'deny' | 'ask'): boolean {
  // Allow rules strip only SAFE_ENV_VARS (an unsafe env prefix must break the
  // match → prompt); deny/ask rules strip ALL env vars so no prefix can hide a
  // denied command.
  const strippedRaw = stripEnvVarPrefix(sub, /* safeEnvOnly */ ruleAction === 'allow');
  // the reference `cmd:*` prefix convention (validated + stored but previously unmatched):
  // a `prefix:*` rule grants/denies the command prefix plus any arguments. Checked
  // ahead of the glob match because `:` is otherwise a literal glob character.
  const rulePrefix = permissionRuleExtractPrefix(pattern);
  if (rulePrefix !== null && commandHasRulePrefix(strippedRaw, rulePrefix)) return true;
  if (matchPattern(pattern, strippedRaw)) return true;
  // Env-prefix-scoped rule parity: the reference deliberately KEEPS leading `VAR=...`
  // assignments in the matchable command prefix (`GOEXPERIMENT=synctest go test`,
  // `PYTHONPATH=/tmp python3`) so an allow/deny rule can be scoped to a command
  // TOGETHER WITH its specific env prefix (utils/bash/commands.ts L478-484). AMI
  // otherwise strips env vars before matching, which makes a rule that names a
  // SAFE_ENV_VARS prefix (e.g. `Bash(GOEXPERIMENT=synctest go test:*)`) unmatchable
  // — `GOEXPERIMENT` is stripped from the command, so the prefix never lines up.
  // When the RULE pattern ITSELF carries a leading env-var assignment, also match it
  // against the command's RAW (unstripped) form. Additive + safe: only a rule that
  // literally names the env prefix benefits — a bare `go test:*` rule still sees only
  // the stripped command (the raw `GOEXPERIMENT=… go test` would NOT satisfy a bare
  // `go test` prefix), so this never broadens an un-scoped allow.
  if (ENV_VAR_ASSIGN_RE.test(pattern.trimStart())) {
    const rawSub = sub.trim();
    if (rulePrefix !== null && commandHasRulePrefix(rawSub, rulePrefix)) return true;
    if (matchPattern(pattern, rawSub)) return true;
  }
  // PowerShell cross-alias rule matching (Windows only — AMI's bash tool runs
  // PowerShell on Windows): a rule written for one spelling of a cmdlet also
  // matches the command's OTHER spellings of the same canonical cmdlet, so a
  // deny on `Remove-Item` blocks `rm`/`del`/`ri` and a rule on `rm` blocks
  // `Remove-Item`. Deny/ask strip a module prefix (fail-safe over-match); allow
  // keeps it (allow must never over-match a differently-scoped cmdlet). The
  // compare is case-insensitive, mirroring Windows + the reference's PowerShell
  // filterRulesByContentsMatchingInput. Gated off POSIX so a Linux `rm`/`echo`
  // is never canonicalized into a PowerShell cmdlet (which would fail OPEN on an
  // allow rule or wrongly fire a PowerShell-named deny).
  if (process.platform === 'win32') {
    const canonCmd = canonicalizePowerShellCommandName(strippedRaw, /* stripModule */ true);
    const canonPat = canonicalizePowerShellCommandName(pattern, /* stripModule */ ruleAction !== 'allow');
    if ((canonCmd !== strippedRaw || canonPat !== pattern) &&
        matchPattern(canonPat, canonCmd, /* caseInsensitive */ true)) {
      return true;
    }
  }
  if (ruleAction === 'allow') return false;
  // Strip env prefix FIRST (handles quoted values like FOO="a b"), THEN collapse
  // obfuscation and drop quote/backtick characters from the remaining command.
  const deob = deobfuscateEnvExpansion(strippedRaw).replace(/["'`]/g, '');
  if (deob === strippedRaw) return false;
  // A deny/ask `prefix:*` rule must also catch the de-obfuscated form so a denied
  // prefix cannot be hidden behind quote/expansion obfuscation.
  if (rulePrefix !== null && commandHasRulePrefix(deob, rulePrefix)) return true;
  return matchPattern(pattern, deob);
}

export function matchBashPattern(pattern: string, command: string, ruleAction: 'allow' | 'deny' | 'ask'): boolean {
  // Heredoc bodies are stripped BEFORE line-continuation joining (see
  // {@link normalizeCommandForMatching}) so a continuation inside a heredoc body
  // can never shift the closing delimiter and hide a real post-heredoc statement
  // from the sub-command matcher — the ordering guarantee an `allow` rule relies on.
  const normalized = normalizeCommandForMatching(command);
  const subCommands = splitCompoundCommand(normalized);

  // Fail-closed on compound-command fanout above the cap: an allow rule must NOT
  // auto-approve a pathologically wide chain (it falls through to a prompt).
  // Deny/ask matching deliberately keeps scanning so a denied command cannot be
  // hidden by padding a chain past the cap (CC-643).
  if (ruleAction === 'allow' && subCommands.length > MAX_SUBCOMMANDS_FOR_SECURITY_CHECK) {
    return false;
  }

  let baseMatch: boolean;
  if (subCommands.length <= 1) {
    // Use the single sub-command (which has been unwrapped from control
    // structures) rather than the original normalized string, so that
    // e.g. "for f in *.ts; do cat $f; done" matches a "cat *" rule.
    const effective = subCommands.length === 1 ? subCommands[0] : normalized;
    baseMatch = matchBashSub(pattern, effective, ruleAction);
  } else if (ruleAction === 'allow') {
    baseMatch = subCommands.every(sub => matchBashSub(pattern, sub, 'allow'));
  } else {
    // deny / ask: any sub-command match triggers
    baseMatch = subCommands.some(sub => matchBashSub(pattern, sub, ruleAction));
  }
  if (baseMatch) return true;

  // M1: deny/ask rules ALSO decompose `$(...)` / backtick command substitutions
  // (recursively) and match each extracted inner command, so a denied command
  // cannot hide inside a substitution (e.g. `echo $(rm -rf x)`). Allow matching
  // stays STRICT above — decomposition can only ADD denies, never broaden allows.
  if (ruleAction === 'allow') return false;
  for (const inner of extractCommandSubstitutions(normalized)) {
    for (const sub of splitCompoundCommand(inner)) {
      if (matchBashSub(pattern, sub, ruleAction)) return true;
    }
  }
  return false;
}

/** True when a single argument token carries a VARIABLE expansion whose value
 *  an allow rule never vetted: a reference `$NAME` / `${NAME}` / `$env:NAME`
 *  whose name is not a vetted {@link SAFE_ENV_VARS} entry. Arithmetic `$((…))`
 *  and special/positional params (`$1`, `$@`, `$?`, `$$`) are not value leaks.
 *  Command substitutions (`$(…)` / backtick) are intentionally NOT handled here
 *  — AMI already decomposes substitutions in the deny/ask matcher (and elevates
 *  a destructive inner to a prompt), so folding them in would both regress the
 *  "benign `$(date)` stays allowed" behavior and duplicate that path. */
function argTokenLeaksValue(token: string, vetted?: ReadonlySet<string>): boolean {
  // Named variable expansion: `$NAME`, `${NAME}`, or PowerShell-style `$env:NAME`.
  const re = /\$\{?(?:env:)?([A-Za-z_][A-Za-z0-9_]*)/g;
  let m: RegExpExecArray | null;
  while ((m = re.exec(token)) !== null) {
    const name = m[1]!;
    // A vetted SAFE_ENV_VARS name OR a loop variable bound to a non-leaking
    // word-list (see {@link collectSafeLoopVars}) is not a value leak.
    if (!SAFE_ENV_VARS.has(name) && !(vetted && vetted.has(name))) return true;
  }
  return false;
}

/**
 * Variable names bound by a `for NAME in LIST` whose word-LIST introduces no
 * unvetted value expansion (a glob/literal list such as `*.ts` or `a b c`). Such
 * a loop variable's runtime values come from that already-vetted list — NOT from
 * an unvetted env/secret — so expanding it in a loop-body argument is not a value
 * leak and must not withhold allow-rule auto-approval (the for-loop-with-glob
 * perk: `for f in *.ts; do cat "$f"; done` stays auto-safe, matching the
 * {@link containsShellSubstitution} tolerance of a quoted loop-body `"$f"`).
 *
 * SECURITY: a list that itself leaks (`for f in $SECRET; do echo "$f"; done`)
 * does NOT vet its variable — `$f` would then iterate the secret's words — so the
 * body's `"$f"` still forces an explicit prompt. Bindings are collected in source
 * order so a later loop's list can safely reference an earlier vetted loop var.
 */
function collectSafeLoopVars(command: string): Set<string> {
  const vetted = new Set<string>();
  // `for NAME in LIST` — LIST runs to the next `;`/newline (where `do` follows).
  const forRe = /\bfor\s+([A-Za-z_][A-Za-z0-9_]*)\s+in\s+([^\n;]*)/g;
  let m: RegExpExecArray | null;
  while ((m = forRe.exec(command)) !== null) {
    const name = m[1]!;
    const listTokens = stripSingleQuotedSpans(m[2]!).trim().split(/\s+/).filter(Boolean);
    if (!listTokens.some(t => argTokenLeaksValue(t, vetted))) vetted.add(name);
  }
  return vetted;
}

/**
 * True when ANY argument of ANY sub-command expands a non-vetted variable — i.e.
 * a user `allow` rule on the command would NOT cover what the expansion actually
 * injects. A user who writes `Bash(echo:*)` asserts that running `echo` is safe,
 * not that `echo $ANTHROPIC_API_KEY` (secret exfiltration) or
 * `echo $env:ANTHROPIC_API_KEY` is safe. The permission engine uses this to
 * withhold allow-rule auto-approval for such a command and force an explicit
 * prompt.
 *
 * Mirrors the reference's `argLeaksValue` (PowerShell `readOnlyValidation.ts`),
 * ported to bash variable-expansion syntax: command-word position is exempt (it
 * is what the allow rule names); only ARGUMENTS are inspected. A reference to a
 * vetted {@link SAFE_ENV_VARS} name (`$NODE_ENV`, `$LANG`) is NOT a leak — those
 * are the same names stripped from an allow-rule env prefix, so the two paths
 * agree on what counts as a safe environment passthrough. Command substitutions
 * are handled separately by the deny/ask substitution-decomposition path.
 */
export function bashCommandArgLeaksValue(command: string): boolean {
  // Same heredoc-before-join ordering as {@link matchBashPattern} so a `$SECRET`
  // reference buried past a heredoc body (or a continuation inside one) is split
  // into the correct arg tokens and not masked by delimiter-shift.
  const normalized = normalizeCommandForMatching(command);
  const vettedLoopVars = collectSafeLoopVars(normalized);
  for (const sub of splitCompoundCommand(normalized)) {
    const stripped = stripSingleQuotedSpans(sub).trim();
    if (!stripped) continue;
    const tokens = stripped.split(/\s+/);
    for (let i = 1; i < tokens.length; i++) {
      if (argTokenLeaksValue(tokens[i]!, vettedLoopVars)) return true;
    }
  }
  return false;
}
