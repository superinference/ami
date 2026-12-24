import 'node:path';
import { ToolDefinition, ToolContext, ToolResult, EngineConfig } from '../types';
import { createDefaultTools } from './index';
import { SessionManager } from '../session';
import { type SkillDefinition, type AgentDefinition, isStanceSkill, sanitizeSkillArgs, missingSkillArgumentMessage, redactSkillArgs, isSkillAvailableNonInteractive, SAFE_SKILL_PROPERTIES, scopedToolAllowRules, parseMcpServerWildcard, isMcpToolOfServer, mcpToolNamespacePrefix, deriveMcpToolAllowlist, skillPluginRoot, agentPluginRoot } from '../skills';
import { withFrontmatterHookPluginRoot } from '../hooks';
import { normalizeToolName } from '../permissions';
import { buildSkillSandboxCeiling } from './scoped-permissions';
import { resolveSkillModelOverride } from '../model-capabilities';
import { parseMcpToolName } from './mcp-tool';
import { isGitRepo } from '../utils/git';

/**
 * Allowlist of {@link SkillDefinition} property keys that are REVIEWED-SAFE — a
 * skill carrying only these may auto-run without an extra approval. Mirrors the reference's
 * `SAFE_SKILL_PROPERTIES` fail-closed design (SkillTool.ts:875-908): any
 * property NOT on this list that carries a meaningful value forces the skill
 * through the permission gate, so new/injected skill metadata (e.g. an
 * unreviewed field from an installed URL catalog or plugin bundle that tries to
 * influence model/effort/tools) can never silently gain auto-run privileges —
 * it defaults to requiring explicit permission until the property is reviewed and
 * added.
 *
 * This is the SINGLE canonical set, defined once in `../skills` and re-exported
 * here for the permission gate below (and for callers importing it from the skill
 * tool). A previous diverged local copy here omitted several reviewed-safe
 * declarative fields (`shell`, `templateVars`, `immediate`, `skillRoot`, `files`,
 * `getPromptForCommand`, `progressMessage`) — so a skill legitimately declaring
 * any of them was wrongly routed through the permission prompt. Re-exporting the
 * canonical union keeps the gate and {@link SkillDefinition} in lockstep.
 */
export { SAFE_SKILL_PROPERTIES };

/**
 * Coarse tool-class taxonomy (parity with the reference's ToolSelector getToolBuckets:
 * Read-only / Edit / Execution / MCP / Other). Lets a skill/agent allowlist be
 * authored and reasoned about by tool CLASS ("allow all read-only + edit") instead
 * of enumerating every tool name. Derived from the tool's own `isMcp`/`isReadOnly`
 * flags plus a small name set for the edit/execution classes (mutating file tools
 * and shell/process tools are never read-only, so they can't be auto-classified by
 * the flags alone) — mirroring the reference's hard-coded bucket membership.
 */
import type { ToolCategory } from './tool-categories';
import { capSkillOutput, evaluateSkillPermission, resolveSkillTarget, skillActivationByline, skillHasOnlySafeProperties, unsafeSkillProperties, withSkillBaseDir } from './skill-resolve-skill-target';
import type { ParsedSkillToolEntry, SkillToolFilterWarning } from './skill-resolve-skill-target';
export { SKILL_MAX_RESULT_CHARS, SKILL_PERMISSION_DECISIONS, evaluateSkillPermission, resolveSkillTarget, skillActivationByline, skillBaseDir, skillHasOnlySafeProperties, unsafeSkillProperties, withSkillBaseDir } from './skill-resolve-skill-target';
export type { SkillPermissionDecision, SkillResolution, SkillToolFilterWarning } from './skill-resolve-skill-target';

/** Tools that MUTATE files on disk — the "edit" bucket. */
const EDIT_TOOL_NAMES: ReadonlySet<string> = new Set(['file_edit', 'file_write', 'notebook_edit']);
/** Tools that EXECUTE shell / processes — the "execution" bucket. */
const EXECUTION_TOOL_NAMES: ReadonlySet<string> = new Set(['bash', 'bash_output', 'kill_shell']);

/** The category-token spellings accepted in an `allowed-tools`/`disallowed-tools`
 *  list (case-insensitive). An entry matching one of these selects the whole class
 *  rather than a single tool by name. */
export const TOOL_CATEGORY_TOKENS: ReadonlySet<string> = new Set<ToolCategory>([
  'read-only',
  'edit',
  'execution',
  'mcp',
  'other',
]);

/** Classify a tool into its taxonomy bucket (parity with getToolBuckets). */
export function toolCategory(tool: ToolDefinition): ToolCategory {
  if (tool.isMcp) return 'mcp';
  if (EDIT_TOOL_NAMES.has(tool.name)) return 'edit';
  if (EXECUTION_TOOL_NAMES.has(tool.name)) return 'execution';
  if (tool.isReadOnly) return 'read-only';
  return 'other';
}

/**
 * Parse a single `allowed-tools`/`disallowed-tools` entry.
 *
 * Accepts the reference's authoring forms and maps them onto AMI concepts so a
 * skill/command imported verbatim resolves to the right tools instead of silently
 * matching nothing:
 * - **Category tokens** (`read-only`, `edit`, `execution`, `mcp`, `other`) → the
 *   whole tool class (see {@link toolCategory}).
 * - **Scoped command patterns** `Tool(scope:*)` → the tool-name portion (`Tool`).
 *   The scope is a permission concern handled by the permission engine, not the
 *   tool-list filter, so only the name is used for inclusion here.
 * - **compat-cased / aliased names** (`Bash`, `Read`, `Edit`, `Grep`, `LS`, …) →
 *   AMI names (`bash`, `file_read`, `file_edit`, `grep`, `list_dir`, …) via the
 *   shared `normalizeToolName` alias map (single source of truth — no local copy).
 */
function parseSkillToolEntry(entry: string): ParsedSkillToolEntry {
  const paren = entry.indexOf('(');
  const base = (paren >= 0 ? entry.slice(0, paren) : entry).trim();
  const lower = base.toLowerCase();
  if (TOOL_CATEGORY_TOKENS.has(lower)) return { category: lower as ToolCategory };
  return { name: normalizeToolName(base) };
}

/**
 * Filter tools for a skill based on its allowedTools and disallowedTools settings.
 * Exported for testability.
 *
 * Logic:
 * 1. A list containing the `*` wildcard means "all tools" — skip the allowlist
 *    filter (the reference's `tools: ['*']` sentinel; AMI's convention of an empty
 *    list already means "all", so `*` is treated identically).
 * 2. If allowedTools is set, whitelist to only those tools (entries normalized via
 *    {@link parseSkillToolEntry}, so scoped `Tool(scope:*)` and compat-cased
 *    names resolve to the correct AMI tool).
 * 3. Otherwise, include all tools minus 'skill'.
 * 4. If disallowedTools is set, remove those tools from the result.
 *
 * `onWarning` (optional) receives a diagnostic for every allow/deny entry that
 * resolves to no real tool, and one when the effective toolset ends up empty, so
 * a misconfigured restriction is surfaced rather than silently applied.
 */
export function filterToolsForSkill(
  allTools: ToolDefinition[],
  skill: SkillDefinition | null | undefined,
  onWarning?: (warning: SkillToolFilterWarning) => void,
): ToolDefinition[] {
  let tools: ToolDefinition[];

  const realNames = new Set(allTools.map(t => t.name));
  const isWildcard = (e: string): boolean => {
    const p = parseSkillToolEntry(e);
    return 'name' in p && p.name === '*';
  };
  // Resolve one allow/deny entry to concrete tool names: a category token expands
  // to every tool in that class; a name resolves to itself (warning if it matches
  // no real tool). Category tokens are valid taxonomy and never warn.
  const resolveEntry = (entry: string, list: 'allowed' | 'disallowed', into: Set<string>): void => {
    // Server-wildcard entry `mcp__<server>__*`: derive the allow/deny set from the
    // MCP server's LIVE advertised tools (parity with the reference's claude-in-chrome
    // skill, whose allowlist is computed from the server's enumerated tools) instead
    // of hand-listing each one, so it never drifts when the server adds/removes a tool.
    const wildcardServer = parseMcpServerWildcard(entry);
    if (wildcardServer) {
      // Collect the server's live advertised BARE tool names, then re-derive the
      // canonical `mcp__<server>__<tool>` allowlist via deriveMcpToolAllowlist — the
      // single source for "which qualified tools does this server expose" — so the
      // expansion matches exactly what a static reference-style allowlist would list.
      const prefix = mcpToolNamespacePrefix(wildcardServer);
      const bareNames = allTools
        .filter(t => isMcpToolOfServer(t.name, wildcardServer))
        .map(t => t.name.slice(prefix.length));
      const qualified = deriveMcpToolAllowlist(wildcardServer, bareNames);
      for (const name of qualified) into.add(name);
      if (qualified.length === 0) {
        onWarning?.({
          kind: 'unknown-tool',
          entry,
          list,
          message: `${list}-tools entry "${entry}" matches no advertised MCP tool`,
        });
      }
      return;
    }
    const parsed = parseSkillToolEntry(entry);
    if ('category' in parsed) {
      for (const t of allTools) if (toolCategory(t) === parsed.category) into.add(t.name);
      return;
    }
    into.add(parsed.name);
    if (!realNames.has(parsed.name)) {
      onWarning?.({
        kind: 'unknown-tool',
        entry,
        list,
        message: `${list}-tools entry "${entry}" matches no available tool`,
      });
    }
  };

  const allowedEntries = (skill?.allowedTools ?? []).filter(e => e && e.trim().length > 0);
  const hasWildcard = allowedEntries.some(isWildcard);

  if (allowedEntries.length > 0 && !hasWildcard) {
    const allowed = new Set<string>();
    for (const entry of allowedEntries) resolveEntry(entry, 'allowed', allowed);
    tools = allTools.filter(t => allowed.has(t.name));
  } else {
    tools = allTools.filter(t => t.name !== 'skill');
  }

  const disallowedEntries = (skill?.disallowedTools ?? []).filter(e => e && e.trim().length > 0);
  if (disallowedEntries.length > 0) {
    const disallowed = new Set<string>();
    for (const entry of disallowedEntries) resolveEntry(entry, 'disallowed', disallowed);
    tools = tools.filter(t => !disallowed.has(t.name));
  }

  if (tools.length === 0) {
    onWarning?.({
      kind: 'empty-toolset',
      message: 'skill tool restrictions resolved to zero tools — the agent will have no tools to act with',
    });
  }

  return tools;
}

export const skillTool: ToolDefinition = {
  name: 'skill',
  summary: 'Runs a skill by name.',
  description:
    'Invoke a skill by name. The skill\'s instructions are loaded and executed (inline or in an agent). ' +
    'Use this when a skill matches the user\'s request. Available skills are listed in the system prompt. ' +
    'A user-typed slash command (e.g. /commit) IS a skill invocation — pass the bare name ("commit"). ' +
    'A leading slash is tolerated and stripped. Do NOT use this tool for built-in CLI commands ' +
    '(/help, /clear, /model, etc.) — those are handled by the CLI, not skills. ' +
    'When a skill applies, you MUST invoke it with this tool BEFORE writing your answer — do the invocation first, then respond using what it returns. ' +
    'NEVER merely mention or describe a skill (or tell the user to run it) without actually calling this tool. ' +
    'Do NOT re-invoke a skill that is already active/loaded in this conversation — invoke each applicable skill once. ' +
    'With no skill name it reports the available skills.',
  inputSchema: {
    type: 'object',
    properties: {
      skill: {
        type: 'string',
        description: 'The name of the skill to invoke (e.g. "code-review", "explain").',
      },
      args: {
        type: 'string',
        description:
          'Optional arguments passed to the skill. Inside the skill template they are available as ' +
          '$ARGUMENTS (the full string), $ARGUMENTS[N] / $N (the Nth whitespace-separated token, ' +
          '0-based for $ARGUMENTS[N] and 1-based for $N, where $N is one digit; use $ARGUMENTS[N] past the ninth), ' +
          'and $0 (the full argument string). A price such as $20 or an id such as ID$1 stays as written.',
      },
      clear: {
        type: 'boolean',
        description: 'Set to true to deactivate the current inline skill when its task is complete and the conversation moves to a different topic.',
      },
    },
    required: [],
  },
  isReadOnly: false,

  async execute(
    input: Record<string, unknown>,
    context: ToolContext,
  ): Promise<ToolResult> {
    if (input.clear === true) {
      context._engineSetActiveSkill?.(undefined);
      return { output: 'Inline skill deactivated. Returning to core mode.' };
    }

    // Accept common aliases for the skill name + args. Models frequently call
    // this with {name|skill_name|skillName, prompt} (skills are listed by name)
    // and would otherwise waste a turn on an "empty skill name" error before
    // retrying with a different key. Normalize all the variants they try.
    const rawName = (input.skill ?? input.name ?? input.skill_name ?? input.skillName) as string;
    const args = (input.args ?? input.prompt ?? input.arguments) as string | undefined;

    // FUNCTIONAL (parity/arg-safety): bound the ARGUMENTS passthrough before it
    // reaches the skill template. Previously the raw args string flowed unbounded
    // into getSkillContent (and MCP getPrompt); an oversized value could blow up
    // the context. sanitizeSkillArgs caps the value to MAX_SKILL_ARG_VALUE_LENGTH,
    // matching the arg-safety limits the reference enforces on skill invocation.
    const safeArgs = args ? sanitizeSkillArgs({ ARGUMENTS: args }) : undefined;

    if (!rawName || rawName.trim().length === 0) {
      return { output: 'Error: skill name must not be empty. Pass the bare skill name, e.g. {"skill":"code-review"}.', isError: true };
    }
    // Tolerate a leading slash (models often pass a slash-command form "/commit").
    const skillName = rawName.trim().replace(/^\/+/, '');

    if (!context._skillManager) {
      return { output: 'Error: skill manager not available in this context.', isError: true };
    }

    // FUNCTIONAL (parity/name-resolution): resolve plugin-qualified (`plugin:skill`)
    // and directory-scoped (`dir:name`) names with most-specific-wins semantics
    // instead of a single verbatim getSkill() lookup. See resolveSkillTarget.
    let resolution = resolveSkillTarget(skillName, context._skillManager);
    // A skill the model has just written (file_write .ami/skills/x/SKILL.md) is not
    // indexed until the file watcher settles: rescan once before reporting a miss.
    if (!resolution.skill && !resolution.ambiguous && context._skillManager.reload) {
      context._skillManager.reload();
      resolution = resolveSkillTarget(skillName, context._skillManager);
    }
    if (resolution.ambiguous) {
      return {
        output: `Error: skill "${skillName}" is ambiguous — it matches multiple scoped skills: ${resolution.ambiguous.join(', ')}. Qualify it, e.g. {"skill":"${resolution.ambiguous[0]}"}.`,
        isError: true,
      };
    }
    const skillDef = resolution.skill;
    const resolvedName = resolution.canonicalName;

    // FUNCTIONAL (parity/security): per-skill permission gating keyed by skill NAME.
    // An operator `deny: ["Skill(name)"]` / `allow: ["Skill(scope:*)"]` rule decides
    // which model-invokable skills may auto-run BEFORE the skill executes (inline or
    // forked). No matching rule → undefined → the generic skill-tool gate still
    // applies the default-ask. Mirrors the reference's SkillTool.checkPermissions.
    const permDecision = evaluateSkillPermission(resolvedName, context._parentPermissionRules);
    if (permDecision === 'deny') {
      return {
        output: `Error: skill "${resolvedName}" is blocked by a permission rule (deny). An operator has denied this skill's invocation.`,
        isError: true,
      };
    }

    // FUNCTIONAL (parity/security): fail-closed safe-property allowlist. A skill
    // carrying an UNreviewed property (outside SAFE_SKILL_PROPERTIES) with a
    // meaningful value must not auto-run — it requires explicit approval unless an
    // operator `allow` rule already cleared it. Mirrors the reference's
    // skillHasOnlySafeProperties gate so crafted/injected skill metadata (e.g.
    // from an installed catalog or plugin bundle) defaults to ask, not run.
    const skillPreCleared = permDecision === 'allow' || !skillDef || skillHasOnlySafeProperties(skillDef);
    const unreviewedProps = skillPreCleared ? [] : unsafeSkillProperties(skillDef!);
    const hasUnreviewedProps = unreviewedProps.length > 0;

    if (permDecision === 'ask' || hasUnreviewedProps) {
      const handler = context._permissionPromptHandler;
      if (handler) {
        // FUNCTIONAL (parity/security): a skill flagged `isSensitive` must NOT leak
        // its arguments into the echoed permission summary — mask them as `***`
        // (the reference's isSensitive arg masking). redactSkillArgs is a no-op for a
        // non-sensitive skill or an empty argument.
        const echoedArgs = skillDef && safeArgs?.ARGUMENTS
          ? redactSkillArgs(skillDef, safeArgs.ARGUMENTS)
          : safeArgs?.ARGUMENTS;
        const summary = hasUnreviewedProps
          ? `skill: ${resolvedName} (unreviewed properties: ${unreviewedProps.join(', ')})`
          : `skill: ${resolvedName}${echoedArgs ? ` ${echoedArgs}` : ''}`;
        const verdict = await handler.showPrompt('skill', summary, undefined, context.abortSignal);
        if (!verdict.action.startsWith('allow')) {
          return {
            output: `Skill "${resolvedName}" was not approved${verdict.feedback ? `: ${verdict.feedback}` : '.'}`,
            isError: true,
          };
        }
      } else if (hasUnreviewedProps) {
        // Fail-closed: no approver available to clear the unreviewed metadata.
        return {
          output: `Error: skill "${resolvedName}" carries unreviewed properties (${unreviewedProps.join(', ')}) and requires explicit approval, but no permission handler is available to grant it.`,
          isError: true,
        };
      }
      // An operator `ask` rule with no handler proceeds (the generic skill-tool
      // gate already applied the default-ask) — behavior unchanged.
    }

    if (skillDef && isStanceSkill(skillDef)) {
      // Stance skills are activated by switching the session stance, which the
      // engine special-cases BEFORE this tool runs (it registers the stance's
      // MCP servers, permissions, and overlay). Reaching this tool means no
      // engine interception happened (e.g. a standalone/sub-engine context) —
      // never run a stance as a one-shot sub-skill; report how it is activated.
      return {
        output: `Skill "${skillName}" is a stance skill. It is activated by switching the session stance (which enables its tools, permissions, and MCP servers), not by running it as a one-shot skill. Pin it at launch with --skill ${skillName}, or it is activated automatically when invoked in an interactive/detached session.`,
        isError: false,
      };
    }
    if (skillDef?.disableModelInvocation) {
      return { output: `Error: Skill "${skillName}" has disableModelInvocation set and cannot be invoked by the model.`, isError: true };
    }

    // FUNCTIONAL (parity): a skill may be gated OUT of non-interactive (detached /
    // --prompt) runs via `disableNonInteractive` / `supportsNonInteractive`
    // (the reference's per-command non-interactive gate). Refuse it in detached mode
    // rather than running a skill that assumes an interactive session.
    if (skillDef && !isSkillAvailableNonInteractive(skillDef, context.detachedMode === true)) {
      return {
        output: `Error: skill "${resolvedName}" is not available in non-interactive (detached) mode.`,
        isError: true,
      };
    }

    // FUNCTIONAL (parity): a skill that declares `requires-git-repo` runs ONLY inside a
    // git working tree (it spawns isolated worktrees / opens PRs). Fail fast with an
    // explanatory, user-facing precondition message instead of letting a later
    // worktree-creation step surface a low-level "Failed to create worktree" error.
    // Mirrors the reference's getIsGit() guard in worktree-spawning commands (/batch).
    if (skillDef?.requiresGitRepo && !isGitRepo(context.cwd)) {
      return {
        output: `Error: skill "${resolvedName}" requires a git repository because it spawns agents in isolated git worktrees and/or creates pull requests. The current directory is not a git repo — initialize one first (git init) or run this from inside an existing repository.`,
        isError: true,
      };
    }

    // FUNCTIONAL (parity): a skill that declares `requires-argument` must not run
    // with an empty argument — return its custom help/examples message (or a
    // generated usage line) instead of invoking an argument-less body. Mirrors
    // the reference's required-argument skills (e.g. /batch's MISSING_INSTRUCTION_MESSAGE).
    if (skillDef?.requiresArgument && !(safeArgs?.ARGUMENTS && safeArgs.ARGUMENTS.trim().length > 0)) {
      return { output: missingSkillArgumentMessage(skillDef), isError: true };
    }

    const skillContent = context._skillManager.getSkillContent(resolvedName, safeArgs);

    if (context._mcpManager && !skillContent) {
      // FUNCTIONAL (parity/security): an MCP prompt is reachable via the skill tool
      // ONLY through its discoverable namespaced identifier `mcp__<server>__<prompt>`
      // (the same canonical name MCP tools carry) — NOT by guessing a bare prompt
      // name against every server. This closes the "technically reachable but not
      // discoverable" hole the reference closed in getAllCommands (only loadedFrom==='mcp'
      // prompt commands are resolvable), so a non-skill MCP prompt can no longer be
      // invoked by a guessed bare name.
      const parsed = parseMcpToolName(skillName);
      if (parsed?.toolName) {
        try {
          const mcpPrompts = await context._mcpManager.listPrompts?.();
          const mcpSkill = mcpPrompts?.find(
            (p: any) => p.server === parsed.serverName && p.name === parsed.toolName,
          );
          if (mcpSkill) {
            const promptResult = await context._mcpManager.getPrompt?.(parsed.serverName, parsed.toolName, safeArgs ?? {});
            if (promptResult) {
              return { output: `[MCP Skill: ${skillName}]\n${JSON.stringify(promptResult)}` };
            }
          }
        } catch (err) {
          // FUNCTIONAL (parity/errors): surface a transient MCP failure instead of
          // silently reporting "not found" — a server/list error is distinct from a
          // genuinely-missing skill and gives the model an actionable signal.
          // Mirrors the reference's `Failed to load remote skill <slug>: <msg>`.
          return {
            output: `Error: failed to load MCP skill "${skillName}": ${err instanceof Error ? err.message : String(err)}`,
            isError: true,
          };
        }
      }
    }

    if (!skillContent) {
      const available = context._skillManager.listSkills().map(s => s.name).join(', ');
      return { output: `Error: skill "${skillName}" not found. Available: ${available || '(none)'}`, isError: true };
    }

    const skill = skillDef;
    const isInline = skill?.context === 'inline' || !skill?.context;

    if (isInline && context._engineAddSystemReminder) {
      context._engineAddSystemReminder(`[Skill: ${resolvedName}]\n${withSkillBaseDir(skillContent, skill)}`);
      // FUNCTIONAL (parity/security): contribute the inline skill's scoped command
      // auto-allow rules (frontmatter `allowed-tools` entries like `Bash(git:*)`)
      // to the SESSION permission context for as long as this skill stays active.
      // An inline skill's instructions execute in the SAME session, so the parent
      // engine runs its bash/tool calls — without this, a plain inline skill could
      // not pre-approve its own scoped commands the way the reference's security-review
      // command injects allowed-tools into alwaysAllowRules.command. Reuses the
      // canonical scopedToolAllowRules helper (same derivation the forked-skill path
      // applies to the sub-engine) and is decoupled from isStanceSkill, so granting
      // this does NOT promote the skill to a pinned stance. The engine removes these
      // rules when the skill is replaced or cleared (clear:true → undefined name).
      context._engineSetActiveSkill?.(
        resolvedName,
        scopedToolAllowRules(skill?.allowedTools, normalizeToolName),
      );
      // Report the skill's effective sandboxing (tool-restriction count + model
      // override) at activation, instead of a bare "activated inline" sentence, so
      // the user sees the skill scoped the toolset/model (parity with the reference's
      // skill-load byline). The count is only computed when the skill declares a
      // restriction; an unrestricted skill keeps the plain message.
      const restricts = (skill?.allowedTools?.length ?? 0) > 0 || (skill?.disallowedTools?.length ?? 0) > 0;
      const inlineToolCount = restricts
        ? filterToolsForSkill(createDefaultTools(context.cwd).getAll(), skill).length
        : undefined;
      return {
        output: skillActivationByline(
          `Skill "${resolvedName}" activated inline. Following its instructions.`,
          inlineToolCount,
          skill?.model,
        ),
        metadata: {
          mode: 'inline',
          skill: resolvedName,
          model: skill?.model,
          ...(inlineToolCount !== undefined ? { toolCount: inlineToolCount } : {}),
        },
      };
    }
    const allTools = createDefaultTools(context.cwd);
    const toolWarnings: SkillToolFilterWarning[] = [];
    const tools = filterToolsForSkill(allTools.getAll(), skill, w => toolWarnings.push(w));
    const warningText =
      toolWarnings.length > 0
        ? `\n[Skill tool-restriction warnings: ${toolWarnings.map(w => w.message).join('; ')}]`
        : '';

    const subAbort = new AbortController();
    const forwardAbort = () => subAbort.abort();
    context.abortSignal.addEventListener('abort', forwardAbort, { once: true });

    // FUNCTIONAL (parity): a forked skill may target a NAMED agent type
    // (SkillDefinition.agent, parity with the reference's PromptCommand.agent). When set,
    // the sub-engine is bound to that agent's system prompt (identity/persona) and
    // its model/maxTurns are used as a FALLBACK when the skill does not override
    // them — instead of a generic, agent-agnostic sub-engine. An unknown agent name
    // is a hard error so a typo never silently degrades to the default persona.
    let agentDef: AgentDefinition | null = null;
    if (skill?.agent) {
      agentDef = context._skillManager.getAgent?.(skill.agent) ?? null;
      if (!agentDef) {
        const available = context._skillManager.listAgents?.().map(a => a.name).join(', ') || '(none)';
        return {
          output: `Error: skill "${resolvedName}" targets agent "${skill.agent}", which is not registered. Available agents: ${available}.`,
          isError: true,
        };
      }
    }

    const providerConfig = { ...(context._providerConfig || { baseUrl: '', apiKey: '', model: '' }) };
    if (skill?.model && skill.model !== 'inherit') {
      // Carry the session's [1m] 1M-context marker across the skill model override
      // when the target family supports it — a raw overwrite would silently drop an
      // `opus[1m]` session to the 200k window and trip autocompact. See
      // resolveSkillModelOverride.
      //
      // `model: inherit` is a sentinel meaning "run with the parent/session model"
      // (parity with the reference's loadSkillsDir, which normalizes frontmatter.model ===
      // 'inherit' to undefined). The loader already normalizes it away, so this is a
      // defense-in-depth guard for a programmatically-built skill: it must NOT reach
      // resolveSkillModelOverride (which would set the bogus model id 'inherit') and
      // must fall through to the agent/session model like a model-less skill.
      providerConfig.model = resolveSkillModelOverride(skill.model, providerConfig.model || '');
    } else if (agentDef?.model && agentDef.model !== 'inherit') {
      // The skill did not pin a model → fall back to the target agent's model.
      providerConfig.model = resolveSkillModelOverride(agentDef.model, providerConfig.model || '');
    }

    const subConfig: EngineConfig = {
      provider: providerConfig,
      cwd: context.cwd,
      tools,
      // Bind the sub-engine to the target agent's system prompt (its persona), so a
      // fork carries the agent's identity rather than the generic coding stance.
      ...(agentDef?.systemPrompt ? { systemPrompt: agentDef.systemPrompt } : {}),
      ...(agentDef?.maxTurns ? { maxTurns: agentDef.maxTurns } : {}),
      sessionId: SessionManager.newId(),
      // FUNCTIONAL (parity/security): do NOT hard-code 'auto-allow' for the forked
      // sub-engine — that suppressed every permission prompt and let a lower-trust
      // forked skill run arbitrary tools (privilege escalation). Default to 'ask'
      // (parity with task.ts's sub-agent fallback) so forked-skill tool calls stay
      // gated by the parent's deny/ask rules + forwarded prompt handler (YOLO/TUI
      // propagation flows through the handler). A trusted skill may still opt into
      // 'auto-allow' explicitly via its `permissionMode`.
      permissionMode: skill?.permissionMode ?? 'ask',
      // Forward the parent session's permission rules so inherited deny rules
      // still apply inside the forked skill (least-privilege / policy honored).
      // FUNCTIONAL (parity): a skill's PATH/ARGUMENT-scoped allowlist entry
      // (`Edit(~/.claude/settings.json)`, parity with the reference's statusline-spawned
      // subagent) becomes an additive ALLOW rule prepended ahead of the inherited
      // rules — scoping the forked subagent to exactly the authored operations
      // while parent DENY rules still unconditionally win. Name-only entries are
      // handled by filterToolsForSkill above; see scopedToolAllowRules.
      permissionRules: [
        ...scopedToolAllowRules(skill?.allowedTools, normalizeToolName),
        ...(context._parentPermissionRules ?? []),
      ],
      permissionPromptHandler: context._permissionPromptHandler,
      // Invocation-scoped frontmatter hooks (parity with the reference's registerFrontmatterHooks):
      // the forked skill's OWN `hooks` plus, when it targets a named agent, that agent's
      // `hooks`. Registered on the sub-engine for the duration of this fork and torn down
      // when it shuts down. Skill hooks from untrusted tiers were already stripped at load.
      ...((() => {
        // Stamp each source's bundle/base root onto its command hooks so a
        // `${CLAUDE_PLUGIN_ROOT}`-referencing hook resolves its bundled asset path:
        // skill hooks use the skill's root, the targeted agent's hooks use the
        // agent's root (parity with the reference's skillRoot/baseDir → registerFrontmatterHooks).
        const fh = [
          ...(withFrontmatterHookPluginRoot(skill?.hooks, skill ? skillPluginRoot(skill) : undefined) ?? []),
          ...(withFrontmatterHookPluginRoot(agentDef?.hooks, agentDef ? agentPluginRoot(agentDef) : undefined) ?? []),
        ];
        // isAgent=false: a forked skill is not a completing subagent, so its `stop`
        // hooks stay `stop` (parity with the reference's registerSkillHooks, which never
        // remaps). Attribute the registration to the skill for the debug/audit log.
        return fh.length > 0
          ? { frontmatterHooks: fh, frontmatterHooksSource: `skill '${resolvedName}'` }
          : {};
      })()),
      abortController: subAbort,
    };

    if (skillDef?.effort) {
      subConfig.thinking = { enabled: true, level: skillDef.effort as any };
    }

    // FUNCTIONAL (parity/security): least-privilege capability ceiling for the forked
    // sub-engine (parity with the reference's forked-agent createAutoMemCanUseTool). When the
    // skill declares a sandbox (`read-only-bash` / `confine-writes-to`), cap the forked
    // agent to read-only bash and/or writes confined to the listed dirs — a HARD ceiling
    // enforced ahead of the sub-engine's permission mode, independent of auto-allow. This
    // lets an autonomous forked skill (e.g. from an installed catalog) run under a reduced
    // ceiling instead of whatever its ambient mode would otherwise permit.
    const sandboxCeiling = buildSkillSandboxCeiling(
      skillDef?.sandboxReadOnlyBash,
      skillDef?.sandboxWriteRoots,
      context.cwd,
    );
    if (sandboxCeiling) subConfig.capabilityCeiling = sandboxCeiling;

    if (!context._engineFactory) {
      return { output: 'Error: engine factory not available in this context.', isError: true };
    }
    const subEngine = context._engineFactory(subConfig);
    let result = '';

    // Opt-in live-progress cap (parity: the reference's SkillTool MAX_PROGRESS_MESSAGES_TO_SHOW
    // + verbose flag, adapted to AMI's live-stream model). When
    // `_maxSkillProgressMessages` is a non-negative finite integer, only the first N
    // nested tool-use STEPS of the forked skill are surfaced live to the parent stream;
    // further steps (their start/progress/result rows) are suppressed and summarized as
    // a "+K more tool use" line appended to the result. Unset / negative / non-finite →
    // AMI's full live streaming (verbose), every nested event surfaced.
    const progressCap = context._maxSkillProgressMessages;
    const progressCapped =
      typeof progressCap === 'number' && Number.isFinite(progressCap) && progressCap >= 0;
    let shownToolUses = 0;
    let hiddenToolUses = 0;
    const hiddenToolCallIds = new Set<string>();

    try {
      for await (const event of subEngine.submit(withSkillBaseDir(skillContent, skill))) {
        if (event.type === 'text_delta') {
          result += event.text;
        }
        if (event.type === 'error') {
          result += `\nError: ${event.error}`;
        }
        // Surface the forked skill's nested activity (tool use/results/text) to
        // the parent stream so its progress is visible live, not just at the end —
        // subject to the opt-in tool-use cap above.
        if (progressCapped) {
          if (event.type === 'tool_use_start') {
            if (shownToolUses >= (progressCap as number)) {
              hiddenToolUses++;
              hiddenToolCallIds.add(event.toolCallId);
              continue; // suppress this (and its paired rows) from the live stream
            }
            shownToolUses++;
          } else if (
            (event.type === 'tool_use_progress' || event.type === 'tool_use_result') &&
            hiddenToolCallIds.has(event.toolCallId)
          ) {
            continue; // paired progress/result of a suppressed tool-use step
          }
        }
        context._emitChild?.(event);
      }
    } catch (err) {
      // Preserve whatever partial progress was produced before the failure.
      const partial = result ? `\n\n--- Partial output before error ---\n${capSkillOutput(result)}` : '';
      return {
        output: `Skill execution error: ${err instanceof Error ? err.message : String(err)}${partial}`,
        isError: true,
        metadata: { mode: 'forked', skill: resolvedName, model: providerConfig.model, toolCount: tools.length, ...(agentDef ? { agent: agentDef.name } : {}) },
      };
    } finally {
      context.abortSignal.removeEventListener('abort', forwardAbort);
      (subEngine as any).shutdown?.();
    }

    const agentNote = agentDef ? ` · agent ${agentDef.name}` : '';
    // Surface the least-privilege ceiling (if any) in the byline + metadata so the
    // sandboxing a forked skill ran under is VISIBLE (introspection), not silent.
    const sandboxParts: string[] = [];
    if (sandboxCeiling?.readOnlyBashOnly) sandboxParts.push('read-only bash');
    if (sandboxCeiling?.writeRoots) sandboxParts.push(`writes confined to ${sandboxCeiling.writeRoots.length} dir${sandboxCeiling.writeRoots.length === 1 ? '' : 's'}`);
    const sandboxNote = sandboxParts.length > 0 ? ` · sandbox: ${sandboxParts.join(', ')}` : '';
    const header = `[Skill: ${resolvedName} · ${tools.length} tools · model ${providerConfig.model || 'default'}${agentNote}${sandboxNote}]${warningText}`;
    const sandboxMeta = sandboxCeiling ? { sandbox: { readOnlyBash: !!sandboxCeiling.readOnlyBashOnly, writeRoots: sandboxCeiling.writeRoots ?? [] } } : {};
    // Summary of the nested tool-use steps suppressed from the live stream by the
    // `_maxSkillProgressMessages` cap (parity: the reference's "+N more tool use" byline).
    const progressSummary =
      hiddenToolUses > 0 ? `\n+${hiddenToolUses} more tool ${hiddenToolUses === 1 ? 'use' : 'uses'}` : '';
    const progressMeta = hiddenToolUses > 0 ? { progressHidden: hiddenToolUses } : {};

    // FUNCTIONAL (parity/errors): a sub-skill that was aborted mid-run (parent
    // cancel forwarded into subAbort, or the parent signal itself aborted) ended
    // the for-await loop with only PARTIAL output. Report it as an ERROR, not a
    // spurious success — otherwise the model treats truncated/cancelled work as a
    // completed result. Mirrors the reference's runAgent post-drain abort check.
    if (subAbort.signal.aborted || context.abortSignal.aborted) {
      return {
        output: `${header}\nSkill "${resolvedName}" was cancelled before completion.${result ? `\n\n--- Partial output ---\n${capSkillOutput(result)}` : ''}`,
        isError: true,
        metadata: {
          mode: 'forked',
          skill: resolvedName,
          model: providerConfig.model,
          toolCount: tools.length,
          cancelled: true,
          ...(agentDef ? { agent: agentDef.name } : {}),
          ...sandboxMeta,
          ...(toolWarnings.length > 0 ? { toolWarnings } : {}),
        },
      };
    }

    return {
      output: `${header}\n${capSkillOutput(result) || '(skill produced no output)'}${progressSummary}`,
      isError: false,
      metadata: {
        mode: 'forked',
        skill: resolvedName,
        model: providerConfig.model,
        toolCount: tools.length,
        ...(agentDef ? { agent: agentDef.name } : {}),
        ...sandboxMeta,
        ...progressMeta,
        ...(toolWarnings.length > 0 ? { toolWarnings } : {}),
      },
    };
  },
};
