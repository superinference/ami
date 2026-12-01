// Split from permissions.ts (move-only).
import { z } from 'zod';
import * as fs from 'fs';
import * as path from 'path';
import { expandPath } from './utils/path';
import { memoizeWithLRU } from './utils/memoize';
import { detectPromptInjection } from './tools/input-sanitizer';
import { isAcceptEditsPowerShellWrite } from './tools/powershell-security';
import { EXTERNAL_PERMISSION_MODES, PERMISSION_MODES, PERMISSION_MODE_ALIASES, isDefaultMode } from './permissions-permission-mode-aliases';
import type { BashClassification, ExternalPermissionMode, PermissionMode } from './permissions-permission-mode-aliases';
import type { AutoModeScreen, PermissionExplanation, PermissionPromptToolType } from './permissions-permission-prompt-result';
import type { FileOperationType, PermissionUpdate } from './permissions-validate-permission-update';
import { BASH_CLASSIFICATION_RISK, collectToolInputText, extractBashCommandText } from './permissions-permission-prompt-result';
import { HARDLINE_PATTERNS, DESTRUCTIVE_SQL_PATTERNS, containsShellSubstitution } from './permissions-contains-shell-substitution';
import type { DefaultPermissionPatterns } from './permissions-contains-shell-substitution';
import { AGENT_CONFIG_DIR_SEGMENTS, BUILD_CONFIG_PATH_PATTERNS, _REALPATH_MISS } from './permissions-get-paths-for-permission-check';
import { DESTRUCTIVE_COMMANDS, SAFE_COMMANDS } from './permissions-safe-command-catalog';
import { getAutoAllowedPowerShellCmdlets } from './permissions-get-paths-for-permission-check';
import { splitCompoundCommand } from './permissions-strip-output-redirections';
import { extractBaseCommands, getCompoundCommandPrefixes } from './permissions-bash-decompose-prefix';
import { isNormalizedGitCommand } from './permissions-get-paths-for-permission-check';
import { normalizeToolName, deriveWebFetchDomainRuleContent, stripEnvVarPrefix } from './permissions-bash-rule-matching';
import { MAX_SUGGESTED_RULES_FOR_COMPOUND, matchConfigFolderRoot } from './permissions-validate-permission-update';
import type { PermissionRuleValue } from './permissions-validate-permission-update';
import { createReadRuleSuggestion, getSkillScopeRule } from './permissions-get-skill-scope-rule';
import { classifyBashCommand } from './permissions-bash-classifier';

export { isGhInvocationReadOnly, isGhReadOnlyCommandSafe } from './permissions-bash-classifier';

/**
 * Zod enum over the canonical {@link PERMISSION_MODES}. The single VALIDATION
 * primitive for a permission-mode string, reusable anywhere a settings/config
 * schema needs to parse one (mirrors the reference's `permissionModeSchema`). It
 * is discovery-driven — it derives from the `PERMISSION_MODES` tuple, so a new
 * canonical mode is accepted the moment it is added there (no second list to
 * keep in sync). {@link normalizePermissionMode} parses the canonical arm through
 * this schema, so the schema and the normalizer can never disagree on what counts
 * as a canonical mode. Prefer this over an inline `.includes` check at new call
 * sites so a settings validator gets a typed {@link PermissionMode} back.
 */
export const permissionModeSchema = z.enum(PERMISSION_MODES);

/**
 * The single acceptance boundary for a permission-mode string (discovery-driven: the
 * valid set IS {@link PERMISSION_MODES}, so a new mode is accepted everywhere the moment
 * it is added to the const — no hardcoded subset can drift, cf. ui#19). Returns the
 * canonical mode, resolves a non-canonical spelling via {@link PERMISSION_MODE_ALIASES}
 * (exact match first, then case-insensitively — e.g. `default` → `ask`, the reference
 * wire name), or null if unknown. Every consumer (CLI `--permission-mode`, project
 * config, `/permissions <mode>`) MUST validate through this rather than an inline list.
 */
export function normalizePermissionMode(raw: string): PermissionMode | null {
  const m = raw.trim();
  // Canonical modes win first — an alias can never shadow or re-map a real mode.
  // Parsed through the shared {@link permissionModeSchema} so the normalizer and
  // the settings-validation schema agree byte-for-byte on the canonical set.
  const canonical = permissionModeSchema.safeParse(m);
  if (canonical.success) return canonical.data;
  // Exact alias (preserves camel spellings like `dontAsk`), then case-insensitive.
  return PERMISSION_MODE_ALIASES[m] ?? PERMISSION_MODE_ALIASES[m.toLowerCase()] ?? null;
}

/** Zod enum over {@link EXTERNAL_PERMISSION_MODES} — the validation primitive for
 *  the reduced external/SDK mode vocabulary (parity: the reference's
 *  `externalPermissionModeSchema`). Backs {@link isExternalPermissionMode} so the
 *  guard and any external-config schema share one source of truth. */
export const externalPermissionModeSchema = z.enum(EXTERNAL_PERMISSION_MODES);

/**
 * Type guard: is `mode` already a value in the external vocabulary? `acceptEdits`,
 * `bypassPermissions`, and `plan` are shared between the internal and external sets,
 * so they pass through {@link toExternalPermissionMode} unchanged. AMI-internal-only
 * modes (`ask`, `auto-allow`, `deny-all`) are not external and must be mapped.
 */
export function isExternalPermissionMode(mode: string): mode is ExternalPermissionMode {
  return externalPermissionModeSchema.safeParse(mode).success;
}

/**
 * Collapse an INTERNAL {@link PermissionMode} onto the {@link ExternalPermissionMode}
 * surfaced to external/SDK consumers (parity: the reference's `toExternalPermissionMode`).
 * `ask`/`undefined` → `default` (the neutral mode); the three shared modes pass
 * through unchanged; the remaining internal-only modes map to their closest external
 * equivalent — a blanket `auto-allow` reads as `bypassPermissions` (both skip the
 * prompt), and a blanket `deny-all` has no external counterpart so it reads as the
 * conservative `default`.
 */
export function toExternalPermissionMode(mode: PermissionMode | undefined): ExternalPermissionMode {
  // isDefaultMode covers both undefined and the neutral `ask` mode.
  if (mode === undefined || isDefaultMode(mode)) return 'default';
  if (isExternalPermissionMode(mode)) return mode;
  // Remaining internal-only modes after the default + shared-mode checks.
  return mode === 'auto-allow' ? 'bypassPermissions' : 'default';
}

/**
 * Classify a tool by name into its {@link PermissionPromptToolType} for prompt
 * wording. Reuses the permission engine's own read/mutating tool-name sets (no
 * parallel list, cf. No-Duplication Rule): bash → `'command'`, an editing/writing
 * tool → `'edit'`, a read-only tool → `'read'`, anything else → a generic
 * `'tool'`. Mirrors the reference's per-category phrasing in PermissionRuleExplanation.
 */
export function permissionPromptToolType(toolName: string): PermissionPromptToolType {
  const tool = normalizeToolName(toolName);
  if (tool === 'bash') return 'command';
  if (MUTATING_RISK_TOOLS.has(tool)) return 'edit';
  if (READ_ONLY_RISK_TOOLS.has(tool)) return 'read';
  return 'tool';
}

/** Tool names (canonical) that only READ state and are therefore always low risk. */
const READ_ONLY_RISK_TOOLS = new Set([
  'file_read', 'read', 'grep', 'glob', 'ls', 'list', 'web_search', 'notebook_read',
]);
/** Tool names (canonical) that mutate the local workspace in a recoverable way. */
const MUTATING_RISK_TOOLS = new Set([
  'file_edit', 'file_write', 'notebook_edit', 'write', 'edit',
]);

function classifyBashForRisk(command: string): BashClassification {
  return classifyBashCommand(command);
}

/**
 * Deterministically assess the risk of a pending tool call and produce a
 * {@link PermissionExplanation}. Pure and side-effect free: it reuses the
 * permission engine's own classifiers (bash → {@link PermissionManager.classifyBashCommand},
 * which folds in hardline/destructive/credential detection) and a small tool-name
 * risk map for non-bash tools. Unknown tools default to MEDIUM (recoverable) —
 * never silently LOW. This is the data the CLI's permission-prompt explainer and
 * the denial log render; AMI computes it locally instead of via an LLM side-query.
 */
export function classifyPermissionRisk(toolName: string, input: unknown): PermissionExplanation {
  const tool = normalizeToolName(toolName);

  if (tool === 'bash') {
    const command = extractBashCommandText(input).trim();
    if (!command) {
      return {
        riskLevel: 'LOW',
        explanation: 'Runs an empty shell command.',
        reasoning: 'I am about to run a shell command.',
        risk: 'No effect.',
      };
    }
    const riskLevel = BASH_CLASSIFICATION_RISK[classifyBashForRisk(command)];
    const explanation = `Runs the shell command \`${command}\`.`;
    switch (riskLevel) {
      case 'HIGH':
        return {
          riskLevel,
          explanation,
          reasoning: 'I need to run this command to make the requested change.',
          risk: 'This command is destructive or irreversible and may cause data loss.',
        };
      case 'MEDIUM':
        return {
          riskLevel,
          explanation,
          reasoning: 'I need to run this command to make progress on the task.',
          risk: 'This command changes local state; effects are usually recoverable.',
        };
      default:
        return {
          riskLevel,
          explanation,
          reasoning: 'I need to inspect the project to continue.',
          risk: 'Read-only; no state is modified.',
        };
    }
  }

  if (READ_ONLY_RISK_TOOLS.has(tool)) {
    return {
      riskLevel: 'LOW',
      explanation: `Uses the ${tool} tool, which only reads or searches.`,
      reasoning: 'I need to inspect the project to continue.',
      risk: 'Read-only; no state is modified.',
    };
  }

  if (MUTATING_RISK_TOOLS.has(tool)) {
    return {
      riskLevel: 'MEDIUM',
      explanation: `Uses the ${tool} tool to modify a file in the workspace.`,
      reasoning: 'I need to apply this change to complete the task.',
      risk: 'Overwrites file content; effects are usually recoverable from version control.',
    };
  }

  if (tool === 'web_fetch') {
    return {
      riskLevel: 'MEDIUM',
      explanation: 'Fetches content from a remote URL.',
      reasoning: 'I need information from this URL to continue.',
      risk: 'Sends a network request to an external host.',
    };
  }

  return {
    riskLevel: 'MEDIUM',
    explanation: `Uses the ${tool} tool.`,
    reasoning: 'I need to use this tool to continue the task.',
    risk: 'Effects depend on the tool; review before approving.',
  };
}

/**
 * Swarm/agent-coordination tools that the `auto` permission-mode screen treats as
 * safe-to-run WITHOUT re-screening. These tools do not themselves touch the
 * filesystem/network in a way the per-call risk model should re-judge: they spawn
 * subagents ({@link task}), create/delete teammate inboxes (`team_create` /
 * `team_delete`), route a message to another agent (`send_message`), or launch a
 * workflow — and every action those delegates take is INDEPENDENTLY permission-checked
 * when the delegate runs. Re-screening the coordinator here is both redundant and
 * actively harmful: a `send_message`/`task` payload legitimately carries free-form
 * task text that can trip the prompt-injection heuristic ({@link detectPromptInjection}),
 * which would stall autonomous swarm coordination that is in fact safe. Mirrors
 * the reference's `SAFE_YOLO_ALLOWLISTED_TOOLS` (classifierDecision.ts) and its
 * documented rationale that spawned subagents/teammates carry their own per-call
 * permission checks. Names are AMI-canonical (post {@link normalizeToolName}), so a
 * legacy/aliased spelling (`Task` → `task`) is covered too.
 */
export const AUTO_MODE_SAFE_TOOLS: ReadonlySet<string> = new Set([
  'send_message',
  'task',
  'team_create',
  'team_delete',
  'workflow',
]);

/**
 * True when `toolName` is a coordination/orchestration tool the `auto` mode screen
 * may allow without re-judging ({@link AUTO_MODE_SAFE_TOOLS}). The name is
 * canonicalized first so a legacy/cross-framework spelling (e.g. the reference's `Task`)
 * is recognized as AMI's `task`.
 */
export function isAutoModeSafeTool(toolName: string): boolean {
  return AUTO_MODE_SAFE_TOOLS.has(normalizeToolName(toolName));
}

/**
 * Screen a single pending tool call for the `auto` permission mode: run it when
 * judged safe, block it when judged risky. A call is blocked when its input
 * carries a prompt-injection pattern ({@link detectPromptInjection}) OR when its
 * deterministic risk is HIGH (destructive/irreversible — {@link classifyPermissionRisk}).
 * LOW (read-only) and MEDIUM (recoverable mutation) calls run without a prompt.
 * Pure and side-effect free; reuses the existing classifiers so the screen can
 * never drift from the permission engine's own risk model (No-Duplication Rule).
 * Parity: the reference's auto mode (per-call risk + prompt-injection gate with a
 * block-and-retry fallback, AutoModeOptInDialog.tsx).
 */
export function screenAutoModeToolCall(toolName: string, input: unknown): AutoModeScreen {
  // Coordination/orchestration tools skip the screen: they only delegate work to
  // subagents/teammates/workflows, each of which is INDEPENDENTLY permission-checked
  // when it runs, so re-judging the coordinator is redundant — and the free-form task
  // text these calls carry would otherwise trip the injection/risk heuristics and
  // stall safe autonomous coordination. Parity: the reference's SAFE_YOLO_ALLOWLISTED_TOOLS.
  if (isAutoModeSafeTool(toolName)) {
    return {
      decision: 'allow',
      riskLevel: 'LOW',
      injection: false,
      reason: 'allowed: coordination tool (delegates to self-checking subagents)',
    };
  }
  const injection = detectPromptInjection(collectToolInputText(input));
  if (injection.suspicious) {
    return {
      decision: 'deny',
      riskLevel: 'HIGH',
      injection: true,
      reason: `blocked: tool input matches a prompt-injection pattern (${injection.pattern})`,
    };
  }
  const risk = classifyPermissionRisk(toolName, input);
  if (risk.riskLevel === 'HIGH') {
    return {
      decision: 'deny',
      riskLevel: 'HIGH',
      injection: false,
      reason: `blocked: ${risk.risk}`,
    };
  }
  return {
    decision: 'allow',
    riskLevel: risk.riskLevel,
    injection: false,
    reason: risk.risk,
  };
}

/**
 * Return the built-in (default) permission classifier patterns as a serializable
 * structure — the auto-allow safe-command list, the unconditional hardline-deny
 * patterns, and the destructive-command/SQL sets. Surfaced by `/permissions
 * defaults` (and merged with the live session rules by `/permissions effective`)
 * so a user can see the floor AMI classifies against before any of their own
 * rules apply. Parity: the reference's `auto-mode defaults` / `getDefaultExternalAutoModeRules`
 * dump. Pure + side-effect free; the source sets are the SAME canonical ones the
 * runtime classifier uses (no duplicate table).
 */
export function getDefaultPermissionPatterns(): DefaultPermissionPatterns {
  return {
    autoAllowBashCommands: [...SAFE_COMMANDS].sort(),
    hardlineDenied: HARDLINE_PATTERNS.map(h => ({ pattern: h.pattern.source, description: h.description })),
    destructiveCommands: [...DESTRUCTIVE_COMMANDS].sort(),
    destructiveSqlPatterns: DESTRUCTIVE_SQL_PATTERNS.map(p => p.source),
    acceptEditsAutoAllowedCommands: [...getAutoAllowedCommands('acceptEdits')],
    acceptEditsAutoAllowedPowerShellCmdlets: [...getAutoAllowedPowerShellCmdlets('acceptEdits')],
  };
}
// ---------------------------------------------------------------------------
// Build-configuration file guard (supply-chain attack surface)
// ---------------------------------------------------------------------------

/**
 * Basenames of build/CI/package-manager config files that can be weaponized
 * for supply-chain attacks. These require explicit approval even in
 * `acceptEdits` mode.
 */
const BUILD_CONFIG_BASENAMES = new Set([
  // Make
  'makefile', 'gnumakefile',
  // Docker
  'dockerfile', 'docker-compose.yml', 'docker-compose.yaml', '.dockerignore',
  // CI
  '.gitlab-ci.yml', '.gitlab-ci.yaml', 'jenkinsfile',
  // Python packaging
  'pyproject.toml', 'setup.py', 'setup.cfg',
  // Rust
  'cargo.toml',
  // Go
  'go.mod', 'go.sum',
  // Node/npm/yarn — package.json scripts run arbitrary code on npm install
  'package.json', 'package-lock.json',
  '.npmrc', '.yarnrc', '.yarnrc.yml',
  'pnpm-lock.yaml', 'yarn.lock',
  // Git/tool config files that redirect fetches or run arbitrary commands:
  // `.gitmodules` points submodules at attacker URLs, `.ripgreprc` can set a
  // `--pre` preprocessor command (RCE), `.mailmap` rewrites identities. Mirrors
  // the reference's DANGEROUS_FILES list.
  '.gitmodules', '.ripgreprc', '.mailmap',
  // Env files
  '.env', '.env.local', '.env.production',
  // Shell startup / login files
  '.bashrc', '.bash_profile', '.bash_login', '.bash_logout',
  '.zshrc', '.zshenv', '.zprofile', '.zlogin', '.zlogout',
  '.profile', '.login',
  // Git config
  '.gitconfig',
]);

/**
 * Return true if `filePath` names a build-configuration file that should
 * require explicit approval even in `acceptEdits` mode.
 */
export function isBuildConfigFile(filePath: string): boolean {
  const normalized = filePath.replace(/\\/g, '/');
  const basename = path.basename(normalized).toLowerCase();

  if (BUILD_CONFIG_BASENAMES.has(basename)) return true;

  for (const pattern of BUILD_CONFIG_PATH_PATTERNS) {
    if (pattern.test(normalized)) return true;
  }

  return false;
}

/** Settings/config basenames that are sensitive wherever they live. */
const AGENT_CONFIG_BASENAMES = new Set([
  'settings.json', 'settings.local.json', 'permissions.json', 'hooks.json',
  'plugin.json', 'config.json', 'mcp.json', '.mcp.json',
]);

/**
 * Return true if `filePath` targets the agent's own config/settings/IDE/git
 * directories or a sensitive settings file — such edits require explicit approval
 * even in acceptEdits mode, mirroring the reference's isInClaudeFolder / isAgentSettingsFile.
 */
export function isAgentConfigPath(filePath: string): boolean {
  const normalized = filePath.replace(/\\/g, '/');
  const segments = normalized.split('/');
  for (const seg of segments) {
    if (AGENT_CONFIG_DIR_SEGMENTS.includes(seg)) return true;
  }
  if (AGENT_CONFIG_BASENAMES.has(path.basename(normalized))) return true;
  return false;
}

/**
 * LRU-memoized `fs.realpathSync` for SESSION-STABLE permission bases — the launch
 * cwd and user-granted read roots. {@link PermissionManager.isWithinWorkspace}
 * realpath-resolves every base (cwd + each granted root) on EVERY path check to
 * fold a symlinked workspace root; those bases do not change their canonical
 * target within a session, so re-running the syscall per base per check is pure
 * redundant I/O — N bases × M checks lstat/readlink walks. Memoizing collapses it
 * to one realpath per distinct base. Parity with the reference's session-stable config
 * path memoization (`memoize(getPathsForPermissionCheck)` /
 * `getResolvedWorkingDirPaths`, utils/permissions/pathValidation.ts L126-128).
 *
 * Correctness: only SUCCESSFUL resolutions are cached; a failure (ENOENT /
 * unreadable) is evicted immediately by {@link resolveSessionStableBaseRealpath}
 * so a base that comes into existence later is not pinned to its earlier miss,
 * and a changed/removed granted root is evicted explicitly when the root set
 * mutates ({@link PermissionManager.registerAllowedRoot} /
 * {@link PermissionManager.removeAllowedRoot}).
 */
const _baseRealpathMemo = memoizeWithLRU(
  (base: string): string => {
    try {
      return fs.realpathSync(base);
    } catch {
      return _REALPATH_MISS;
    }
  },
  (base: string) => base,
  512,
);

/**
 * Resolve a session-stable permission base (cwd / granted read root) to its
 * canonical realpath, memoized via {@link _baseRealpathMemo}. Returns `null` when
 * the base cannot be resolved (non-existent / unreadable) WITHOUT retaining that
 * miss, so a later-created base re-resolves on the next call. Exposes the backing
 * cache for invalidation and inspection.
 */
export function resolveSessionStableBaseRealpath(base: string): string | null {
  const real = _baseRealpathMemo(base);
  if (real === _REALPATH_MISS) {
    // Do not retain a miss — a base can come into existence later in the session.
    _baseRealpathMemo.cache.delete(base);
    return null;
  }
  return real;
}

/** Invalidate one cached base realpath (called when a granted root is re-scoped
 *  or removed so a changed symlink target is re-resolved). */
export function invalidateSessionStableBaseRealpath(base: string): void {
  _baseRealpathMemo.cache.delete(base);
}

/** Clear the entire session-stable base-realpath memo (test hook / full reset). */
export function clearSessionStableBaseRealpathCache(): void {
  _baseRealpathMemo.cache.clear();
}

/** Observe whether a base realpath is currently cached (no recency promotion).
 *  For tests/diagnostics only. */
export function hasSessionStableBaseRealpath(base: string): boolean {
  return _baseRealpathMemo.cache.has(base);
}


/**
 * Benign edit-adjacent filesystem-mutation commands that `acceptEdits` mode may
 * auto-allow, mirroring the reference's ACCEPT_EDITS_ALLOWED_COMMANDS
 * ([mkdir, touch, rm, rmdir, mv, cp, sed]). AMI DELIBERATELY excludes `rm`/`rmdir`:
 * its destructive-command safety invariant keeps every deletion gated behind an
 * explicit prompt even in acceptEdits (an intentional superset divergence —
 * never regress a delete guard). `sed` is included because `sed -i` is an edit.
 */
const ACCEPT_EDITS_FS_COMMANDS = new Set(['mkdir', 'touch', 'mv', 'cp', 'sed']);

/**
 * The file-mutating tools that `acceptEdits` mode auto-allows. SINGLE source of
 * truth shared by {@link PermissionManager.check} (the acceptEdits fast-path) and
 * {@link buildPermissionSuggestions} (the "switch to acceptEdits" blocked-edit
 * affordance), so the set a suggestion offers to unlock can never drift from the
 * set the mode actually unlocks.
 */
export const ACCEPT_EDITS_EDIT_TOOLS: ReadonlySet<string> = new Set(['file_edit', 'file_write', 'notebook_edit', 'multi_edit']);

/**
 * True when EVERY sub-command of `command` is a benign filesystem-mutation base
 * command ({@link ACCEPT_EDITS_FS_COMMANDS}). Used by `acceptEdits` mode to
 * auto-allow file-edit-adjacent shell work (`mkdir`, `touch`, `mv`, `cp`,
 * `sed -i`) the way the reference does — without broadening to arbitrary commands.
 * A command substitution (`$(...)`, backticks, `$VAR`) is rejected outright so it
 * cannot smuggle a non-fs command into an otherwise-benign invocation.
 *
 * On Windows the bash tool runs PowerShell, so a single benign PowerShell write
 * cmdlet (`Set-Content`/`Add-Content`/`Out-File`/`Tee-Object`/`New-Item` file|dir)
 * is ALSO auto-allowed — the Windows counterpart of the POSIX set — via
 * {@link isAcceptEditsPowerShellWrite}, which fails closed and excludes
 * `Remove-Item` and `New-Item` link creation (parity: the reference's PowerShell
 * modeValidation write-cmdlet allowlist + link-creation detection).
 */
export function isAcceptEditsFilesystemMutation(command: string): boolean {
  const trimmed = command.trim();
  if (!trimmed) return false;
  if (containsShellSubstitution(trimmed) || trimmed.includes('`')) return false;
  const subs = splitCompoundCommand(trimmed);
  if (subs.length === 0) return false;
  const allBashFsMutations = subs.every(sub => {
    const base = stripEnvVarPrefix(sub, /* safeEnvOnly */ false).trim().split(/\s+/)[0];
    return !!base && ACCEPT_EDITS_FS_COMMANDS.has(base);
  });
  if (allBashFsMutations) return true;
  // Not an all-bash-fs compound — accept a lone benign PowerShell write cmdlet.
  return isAcceptEditsPowerShellWrite(trimmed);
}

/**
 * Introspection accessor: the bash base-commands a given permission {@link
 * PermissionMode} auto-approves without a prompt, SORTED for stable display.
 * Only `acceptEdits` auto-allows a fixed edit-adjacent set (the SAME canonical
 * {@link ACCEPT_EDITS_FS_COMMANDS} the runtime {@link isAcceptEditsFilesystemMutation}
 * gate uses — no duplicate table); every other mode returns an empty list (their
 * auto-approval is classification-driven, not a fixed command set). Mirrors
 * the reference's `getAutoAllowedCommands(mode)` (BashTool/modeValidation.ts), adapted to
 * AMI's superset divergence that excludes `rm`/`rmdir` so deletions stay gated.
 * Surfaced through {@link getDefaultPermissionPatterns} (→ `/permissions defaults`)
 * so a user can see exactly which commands acceptEdits waves through.
 */
export function getAutoAllowedCommands(mode: PermissionMode): readonly string[] {
  return mode === 'acceptEdits' ? [...ACCEPT_EDITS_FS_COMMANDS].sort() : [];
}

/**
 * Does `command` invoke `git` as a base command (compound-aware)?
 */
export function commandInvokesGit(command: string): boolean {
  return extractBaseCommands(command).some(b => isNormalizedGitCommand(b) || b.startsWith('git '));
}
const READ_SHAPED_FILE_TOOLS = new Set(['file_read', 'glob', 'grep', 'list_dir']);

export const FILE_PATH_RULE_TOOLS = new Set([
  'file_read', 'file_edit', 'file_write', 'notebook_edit', 'notebook_read', 'glob', 'list_dir',
]);

export function resolveFileOperationType(
  toolName: string,
  input: Record<string, unknown>,
): FileOperationType | undefined {
  const canonical = normalizeToolName(toolName);
  if (READ_SHAPED_FILE_TOOLS.has(canonical)) return 'read';
  const filePath = (input.file_path ?? input.path) as unknown;
  if (typeof filePath !== 'string' || filePath.length === 0) return undefined;
  try {
    return fs.existsSync(expandPath(filePath)) ? 'write' : 'create';
  } catch {
    return 'write';
  }
}

/**
 * Compute the pre-baked {@link PermissionUpdate} *suggestions* to attach to an
 * ask/deny permission decision — the "always allow X" candidates a prompt can
 * offer for one-click acceptance (the reference's `permissionResult.suggestions`, parsed
 * by `extractRules`/`extractDirectories`). For a bash call it derives a scoped
 * allow rule per (mutating) subcommand via {@link getCompoundCommandPrefixes}
 * (sharing the single canonical prefix helper — no duplicate heuristic); for a
 * read-shaped file tool it suggests widening the read boundary to the file's
 * directory; for a mutating file tool it suggests an allow rule for that path.
 * Returns `[]` when nothing safe can be suggested (the caller then offers only
 * the plain one-off allow). All suggestions default to the ephemeral `session`
 * destination — persistence is a separate, explicit choice.
 */
/**
 * Derive the DOMAIN a `web_fetch` call targets, for a domain-scoped "always
 * allow" rule — the URL's lowercased hostname, or `null` when the input carries
 * no usable URL. Parity with the reference's WebFetch `inputToPermissionRuleContent`
 * (which yields `domain:<hostname>`); AMI's canonical web_fetch rule content is
 * the BARE hostname (`web_fetch(example.com)`) so it matches AMI's existing
 * web_fetch matcher and sandbox-domain extraction — an intentional superset
 * divergence kept consistent with {@link validatePermissionRule}.
 */

export function buildPermissionSuggestions(
  toolName: string,
  input: Record<string, unknown>,
): PermissionUpdate[] {
  const canonical = normalizeToolName(toolName);
  if (canonical === 'bash') {
    const command = typeof input.command === 'string' ? input.command : undefined;
    if (!command) return [];
    const rules: PermissionRuleValue[] = getCompoundCommandPrefixes(command)
      // Cap the per-subcommand rule dump so a wide compound command does not
      // produce an unreadable 10+ rule prompt (the reference's MAX_SUGGESTED_RULES_FOR_COMPOUND).
      .slice(0, MAX_SUGGESTED_RULES_FOR_COMPOUND)
      .map(prefix => ({ toolName: 'bash', ruleContent: `${prefix}*` }));
    return rules.length > 0
      ? [{ type: 'addRules', behavior: 'allow', destination: 'session', rules }]
      : [];
  }
  if (canonical === 'web_fetch') {
    // Domain-scoped "always allow" candidate: grant exactly the URL's host, not a
    // tool-wide web_fetch allow (least privilege). Parity with the reference's
    // "Yes, and don't ask again for <hostname>" option.
    const domain = deriveWebFetchDomainRuleContent(input);
    return domain
      ? [{ type: 'addRules', behavior: 'allow', destination: 'session', rules: [{ toolName: 'web_fetch', ruleContent: domain }] }]
      : [];
  }
  const filePath = (input.file_path ?? input.path) as unknown;
  if (typeof filePath === 'string' && filePath.length > 0) {
    // Operation-aware shaping (parity with the reference's operationType): a READ widens
    // the read boundary by directory; a mutating op offers a path allow rule.
    if (resolveFileOperationType(canonical, input) === 'read') {
      const dir = path.dirname(filePath);
      // Offer BOTH a runtime read-root widening (addDirectories) AND a persistable,
      // path-scoped `file_read` allow rule (createReadRuleSuggestion), so granting a
      // read can either just widen this session or be saved as a normal rule. The
      // Read rule is omitted when the directory is the un-scopable filesystem root.
      const suggestions: PermissionUpdate[] = [
        { type: 'addDirectories', destination: 'session', directories: [dir] },
      ];
      const readRule = createReadRuleSuggestion(dir);
      if (readRule) suggestions.push(readRule);
      return suggestions;
    }
    const suggestions: PermissionUpdate[] = [];
    // A write under `<configRoot>/skills/<name>/` offers a NARROW, least-privilege
    // "allow edits to this skill only" session grant FIRST — scoped to just that one
    // skill dir — so iterating on a skill does not require the blanket config-folder
    // grant below (which would also expose settings.json, hooks/, and other skills).
    // Mirrors the reference's getClaudeSkillScope skill-scoped addRules suggestion.
    const skillScope = getSkillScopeRule(filePath, process.cwd());
    if (skillScope) {
      suggestions.push({
        type: 'addRules', behavior: 'allow', destination: 'session',
        rules: [{ toolName: canonical, ruleContent: skillScope.ruleContent }],
      });
    }
    // A write/create inside the agent's OWN config folder also offers a broader,
    // SESSION-scoped grant for that whole config folder — the reference's config-folder
    // "allow editing its own settings for this session" option — so the user is
    // not re-prompted per settings file. Session-only (never persisted): it widens
    // self-modification rights, which must not survive the process.
    const configFolder = matchConfigFolderRoot(filePath, process.cwd());
    if (configFolder) {
      suggestions.push({
        type: 'addRules', behavior: 'allow', destination: 'session',
        rules: [{ toolName: canonical, ruleContent: `${configFolder.root}${path.sep}*` }],
      });
    }
    suggestions.push({
      type: 'addRules', behavior: 'allow', destination: 'session',
      rules: [{ toolName: canonical, ruleContent: filePath }],
    });
    // A one-tap "switch to acceptEdits" affordance for an edit-capable tool, so the
    // user can unblock ALL future edits for the session rather than granting one
    // path rule at a time (parity: the reference's blocked-write `{ type:'setMode',
    // mode:'acceptEdits' }` suggestion, pathValidation.ts L1792-1798). Offered only
    // for the tools acceptEdits actually auto-allows ({@link ACCEPT_EDITS_EDIT_TOOLS})
    // — it is a no-op for a read or a bash command, which have their own affordances.
    if (ACCEPT_EDITS_EDIT_TOOLS.has(canonical)) {
      suggestions.push({ type: 'setMode', mode: 'acceptEdits', destination: 'session' });
    }
    return suggestions;
  }
  return [];
}