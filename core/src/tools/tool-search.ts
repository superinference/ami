import { ToolDefinition, ToolContext, ToolResult } from '../types';
import { type SkillDefinition, isStanceSkill } from '../skills';
import { getToolCategory, TOOL_CATEGORY_LABELS, getMcpServerBuckets, type ToolCategory } from './tool-categories';

let _allTools: ToolDefinition[] = [];

export function setSearchableTools(tools: ToolDefinition[]): void {
  _allTools = tools;
}

/**
 * Resolve a tool by name for the `select:`/bare fast-path loaders. Tries an
 * exact match first, then a case-insensitive fallback. The fallback is a
 * cross-framework parity superset: models trained on the reference conventions
 * emit PascalCase names (`select:Bash`, bare `Read`) while AMI registers tools
 * in snake_case (`bash`, `file_read`) — resolving them case-insensitively lets
 * those loads succeed instead of erroring as "not found". Callers MUST use the
 * returned definition's canonical `.name` when loading the deferred tool.
 */
export function resolveSearchableTool(name: string, context?: ToolContext): ToolDefinition | undefined {
  const tools = searchableTools(context);
  const exact = tools.find(t => t.name === name);
  if (exact) return exact;
  const lower = name.toLowerCase();
  return tools.find(t => t.name.toLowerCase() === lower);
}

/** The tools tool_search sees: the calling engine's own when it says, else the last list set for the process. */
function searchableTools(context?: ToolContext): readonly ToolDefinition[] {
  return context?._searchableTools?.() ?? _allTools;
}

/**
 * Resolve a skill by name with the same exact-then-case-insensitive strategy as
 * {@link resolveSearchableTool}, so `select:RESEARCH` resolves the `research`
 * skill. Returns `null` when no skill manager is present or nothing matches.
 */
export function resolveSearchableSkill(
  context: ToolContext,
  name: string,
): SkillDefinition | null {
  const mgr = context._skillManager;
  if (!mgr) return null;
  const direct = mgr.getSkill(name);
  if (direct) return direct;
  const lower = name.toLowerCase();
  return mgr.listSkills().find(s => s.name.toLowerCase() === lower) ?? null;
}

function formatSkillActivation(skill: SkillDefinition): string {
  if (isStanceSkill(skill)) {
    return `Activate stance with: skill({skill: "${skill.name}"})`;
  }
  return `Run with: skill({skill: "${skill.name}"})`;
}

/** Said with every tool select loads: models re-selected a loaded tool when an early "deferred" roster still named it. */
const LOADED_NOTE = 'Loaded for the rest of the session: call it directly from now on, no need to select it again.';

/** The reply to selecting a tool that is already loaded, in place of its schema. */
function alreadyLoadedMessage(names: string[]): string {
  return `${names.join(', ')} ${names.length === 1 ? 'is' : 'are'} already loaded: call ${names.length === 1 ? 'it' : 'them'} directly. ` +
    'A loaded tool stays loaded for the rest of the session.';
}

function toolPayload(tool: ToolDefinition): Record<string, unknown> {
  return {
    name: tool.name,
    description: tool.description,
    inputSchema: tool.inputSchema,
    isReadOnly: tool.isReadOnly,
    // PARITY (additive): human-readable capability category so a discovered tool
    // can be reasoned about by what it does (read vs edit vs execute vs mcp).
    category: TOOL_CATEGORY_LABELS[getToolCategory(tool)],
  };
}

function skillPayload(skill: SkillDefinition): Record<string, unknown> {
  return {
    type: 'skill',
    name: skill.name,
    description: skill.description,
    whenToUse: skill.whenToUse || null,
    isStance: isStanceSkill(skill),
    activation: formatSkillActivation(skill),
  };
}

/**
 * Render ONE deferred tool as a line for the `<available-deferred-tools>` roster
 * the engine shows the model, so it knows the exact name to pass to
 * `tool_search select:<name>`. Mirrors the reference's `formatDeferredToolLine`
 * (tools/ToolSearchTool/prompt.ts L115) — just the bare tool name; search hints
 * are deliberately not rendered (the reference's hint A/B showed no benefit). Centralized
 * here so every announcement site renders a deferred tool identically.
 */
export function formatDeferredToolLine(tool: ToolDefinition): string {
  return tool.name;
}

/** Hard cap (chars) on a tool_search result before it is truncated, mirroring
 *  the reference's `ToolSearchTool.maxResultSizeChars` (100k). A `select:` multi-load
 *  can emit many full JSON schemas and a keyword hit can list pathologically
 *  long (MCP) tool names, so the output is bounded so a single search can never
 *  blow up the model's context. Enforced uniformly at the tool's single exit. */
export const TOOL_SEARCH_MAX_RESULT_CHARS = 100_000;

/** Clamp any tool_search result output to {@link TOOL_SEARCH_MAX_RESULT_CHARS}
 *  with an explicit truncation marker (parity with the reference's result-size bound). */
function boundResult(result: ToolResult): ToolResult {
  if (result.output.length <= TOOL_SEARCH_MAX_RESULT_CHARS) return result;
  const kept = result.output.slice(0, TOOL_SEARCH_MAX_RESULT_CHARS);
  return {
    ...result,
    output: `${kept}\n... [tool_search result truncated at ${TOOL_SEARCH_MAX_RESULT_CHARS} chars]`,
  };
}

/**
 * Names of MCP servers that are still connecting (`pending`/`connecting`),
 * sorted and de-duplicated. MCP servers connect asynchronously, so a tool the
 * model expected may not be searchable yet — surfacing the specific server
 * names tells the model exactly which integration to retry once it is ready
 * (parity with the reference's `pending_mcp_servers`). Returns `[]` when there is no
 * MCP manager, it lacks `listAllServers`, or the call throws.
 */
function getPendingMcpServers(context: ToolContext): string[] {
  const mgr = context._mcpManager;
  if (!mgr || typeof mgr.listAllServers !== 'function') return [];
  try {
    const servers = mgr.listAllServers() as Array<{ name: string; state: string }>;
    const names = servers
      .filter(s => s && (s.state === 'pending' || s.state === 'connecting'))
      .map(s => s.name);
    return [...new Set(names)].sort((a, b) => a.localeCompare(b));
  } catch {
    return [];
  }
}

/**
 * Build the "MCP servers may still be connecting" retry affordance appended to
 * empty/not-found results. When specific servers are pending their names are
 * listed; otherwise (manager present but nothing pending) the generic hint is
 * kept so the model still knows to retry.
 */
function pendingMcpHint(context: ToolContext, pending: string[]): string {
  if (!context._mcpManager) return '';
  if (pending.length > 0) {
    return `\nMCP servers may still be connecting (${pending.join(', ')}) — their tools can appear shortly, so try again once they are ready.`;
  }
  return '\nMCP servers may still be connecting — their tools can appear shortly, so try again if you expected one.';
}

function notFoundMessage(
  names: string[],
  skills: SkillDefinition[],
  context: ToolContext,
  pending: string[],
): string {
  const availableTools = searchableTools(context).map(t => t.name);
  const availableSkills = skills.map(s => s.name);
  const label = names.map(n => `"${n}"`).join(', ');
  return `${label} not found.\nTools: ${availableTools.join(', ')}\nSkills: ${availableSkills.length > 0 ? availableSkills.join(', ') : '(none)'}${pendingMcpHint(context, pending)}`;
}

/** Metadata attached to a not-found/no-match result, including the pending MCP
 *  servers when any are connecting (parity with the reference's output schema). */
function missMetadata(query: string, pending: string[], context?: ToolContext): Record<string, unknown> {
  return {
    query,
    matches: [],
    total_deferred_tools: searchableTools(context).length,
    ...(pending.length > 0 ? { pending_mcp_servers: pending } : {}),
  };
}

/** Whole-word match of a single term against text, bounded on BOTH edges so
 *  "read" matches "read file" but not "already" (leading) OR "ready"/"reader"
 *  (trailing), and "cat" never matches "category". Mirrors the reference's compiled
 *  `\bterm\b` description/hint matcher (prefix-only boundaries let a term
 *  spuriously match any longer word it merely starts, inflating scores). */
function matchesTerm(text: string, term: string): boolean {
  const escaped = term.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
  return new RegExp(`\\b${escaped}\\b`, 'i').test(text);
}

/**
 * Tokenize a tool/skill name into searchable parts. MCP tool names
 * (`mcp__server__action`) are parsed structurally — the `mcp__` prefix is
 * stripped and the remainder split on `__`/`_` — so a query like "slack"
 * matches `mcp__slack__send_message` by its server/action parts without the
 * literal "mcp" prefix becoming a spurious token. Regular names split on the
 * usual separators. Parity with the reference's `parseToolName`.
 */
function parseName(name: string): { parts: string[]; full: string; isMcp: boolean } {
  if (name.startsWith('mcp__')) {
    const withoutPrefix = name.slice('mcp__'.length).toLowerCase();
    const parts = withoutPrefix.split('__').flatMap(p => p.split('_')).filter(Boolean);
    return { parts, full: parts.join(' '), isMcp: true };
  }
  const lower = name.toLowerCase();
  return { parts: lower.split(/[_\-/.]+/).filter(Boolean), full: lower, isMcp: false };
}

/**
 * Does a required `+term` match an item? Parity with the reference's required-term
 * pre-filter, which accepts a term appearing in the NAME parts OR the
 * description OR the curated searchHint/whenToUse — not the name alone. Name is
 * matched as a substring (so `+file` gates `file_read`); description/hint are
 * matched at a word boundary (so `+shell` gates a "shell commands" description
 * without false positives like "shellac").
 */
function requiredTermMatches(term: string, name: string, ...hints: string[]): boolean {
  if (name.toLowerCase().includes(term)) return true;
  return hints.some(h => h && matchesTerm(h, term));
}

/** Graded score of ranking terms against a tool/skill name + description +
 *  optional curated hint, using part-based tokenization (exact part > partial
 *  part > full-name fallback). MCP tool-name parts score higher than regular
 *  ones (an MCP server/action name is a strong intent signal), mirroring
 *  the reference's MCP weighting. A term that matches the curated `hint` scores higher
 *  than one that only matches the description — the hint is a deliberately
 *  authored capability phrase, a stronger signal than prose (parity: the reference
 *  weights searchHint +4 vs description +2). */
function gradedScore(name: string, description: string, hint: string, rankTerms: string[]): number {
  const { parts, full, isMcp } = parseName(name);
  // MCP server/action name parts are a strong intent signal, so they outrank an
  // equivalent regular tool. The MCP margin is +2 (not +1) over the regular
  // tiers so it is not cancelled by the +1 word-boundary text bonus a regular
  // tool earns when its name part sits at a word boundary. Parity with the reference's
  // MCP weighting (12 vs 10 exact / 6 vs 5 partial).
  const exactWeight = isMcp ? 5 : 3;
  const partialWeight = isMcp ? 4 : 2;
  let score = 0;
  for (const kw of rankTerms) {
    const k = kw.toLowerCase();
    if (parts.includes(k)) score += exactWeight;            // exact name-part match
    else if (parts.some(p => p.includes(k))) score += partialWeight; // partial name-part
    else if (full.includes(k)) score += 1;                  // full-name fallback
    if (matchesTerm(description, kw)) score += 1;            // word-boundary in description
    if (hint && matchesTerm(hint, kw)) score += 2;          // curated hint outranks description
  }
  return score;
}

async function runToolSearch(
  input: Record<string, unknown>,
  context: ToolContext,
): Promise<ToolResult> {
  const query = (input.query as string || '').trim();

  if (!query) {
    return { output: 'Error: query must not be empty.', isError: true };
  }

  const skills = context._skillManager?.listSkills() ?? [];

  if (query.startsWith('select:')) {
    // Parse one or more comma-separated names: trim each, drop empties, dedupe.
    // Dedupe is CASE-INSENSITIVE (keeping the first-seen casing) so that
    // `select:bash,BASH` collapses to one entry instead of loading the same
    // tool twice — consistent with the case-insensitive resolver below.
    const rawNames = query
      .slice('select:'.length)
      .split(',')
      .map(n => n.trim())
      .filter(n => n.length > 0);
    const seen = new Set<string>();
    const names: string[] = [];
    for (const n of rawNames) {
      const key = n.toLowerCase();
      if (seen.has(key)) continue;
      seen.add(key);
      names.push(n);
    }

    // Single-name select: preserve the original behavior — a bare JSON payload
    // for the matched tool/skill, or a not-found error listing what's available.
    if (names.length <= 1) {
      const name = names[0] ?? '';
      const tool = resolveSearchableTool(name, context);
      if (tool) {
        // Load under the CANONICAL name so a case-variant input still targets
        // the registered deferred tool.
        if (context._loadDeferredTool?.(tool.name) === false) return { output: alreadyLoadedMessage([tool.name]), isError: false };
        return { output: JSON.stringify({ ...toolPayload(tool), note: LOADED_NOTE }, null, 2), isError: false };
      }
      const skill = resolveSearchableSkill(context, name);
      if (skill) {
        return { output: JSON.stringify(skillPayload(skill), null, 2), isError: false };
      }
      const pending = getPendingMcpServers(context);
      return {
        output: notFoundMessage([name], skills, context, pending),
        // A select-miss while MCP servers are still connecting is NOT fatal — the
        // requested tool may simply not be registered yet, so the model should
        // retry rather than treat it as a hard error. Parity with the reference's
        // buildSearchResult, which returns data (not an error) for a select-miss.
        isError: pending.length === 0,
        metadata: missMetadata(query, pending, context),
      };
    }

    // Multi-name select: resolve every listed name, loading all matched tools.
    const toolsOut: Record<string, unknown>[] = [];
    const skillsOut: Record<string, unknown>[] = [];
    const notFound: string[] = [];
    const alreadyLoaded: string[] = [];
    for (const name of names) {
      const tool = resolveSearchableTool(name, context);
      if (tool) {
        if (context._loadDeferredTool?.(tool.name) === false) alreadyLoaded.push(tool.name);
        else toolsOut.push(toolPayload(tool));
        continue;
      }
      const skill = resolveSearchableSkill(context, name);
      if (skill) {
        skillsOut.push(skillPayload(skill));
        continue;
      }
      notFound.push(name);
    }
    if (toolsOut.length === 0 && skillsOut.length === 0 && alreadyLoaded.length > 0 && notFound.length === 0) {
      return { output: alreadyLoadedMessage(alreadyLoaded), isError: false };
    }
    if (toolsOut.length === 0 && skillsOut.length === 0 && alreadyLoaded.length === 0) {
      const pending = getPendingMcpServers(context);
      return {
        output: notFoundMessage(notFound, skills, context, pending),
        // Same retry semantics as the single-name miss above: not an error while
        // MCP servers are still connecting.
        isError: pending.length === 0,
        metadata: missMetadata(query, pending, context),
      };
    }
    return {
      output: JSON.stringify({
        tools: toolsOut, skills: skillsOut, notFound,
        ...(alreadyLoaded.length > 0 ? { alreadyLoaded } : {}),
        ...(toolsOut.length > 0 ? { note: LOADED_NOTE } : {}),
      }, null, 2),
      isError: false,
    };
  }

  // Exact bare-name fast path: a single-token query that exactly matches a
  // deferred TOOL name resolves and loads it directly, no "select:" prefix
  // needed. (Skills are not fast-pathed — a keyword can legitimately equal a
  // skill name, so skills go through ranked search.)
  if (!/\s/.test(query) && !query.startsWith('+')) {
    // Case-insensitive resolution (see resolveSearchableTool) so a bare
    // PascalCase name like `Bash` loads the registered `bash` tool.
    const exactTool = resolveSearchableTool(query, context);
    if (exactTool) {
      context._loadDeferredTool?.(exactTool.name);
      return { output: JSON.stringify(toolPayload(exactTool), null, 2), isError: false };
    }
  }

  const maxResults = (() => {
    const raw = Number(input.max_results);
    if (!Number.isFinite(raw) || raw <= 0) return 5;
    return Math.min(Math.floor(raw), 50);
  })();

  // Split terms into `+`-prefixed required terms and plain ranking terms. A
  // required term MUST appear in the item (name or description); plain terms
  // only affect ranking. With no `+` terms this reduces to pure ranking.
  const rawTerms = query.toLowerCase().split(/\s+/).filter(Boolean);
  const requiredTerms: string[] = [];
  const rankTerms: string[] = [];
  for (const term of rawTerms) {
    if (term.startsWith('+') && term.length > 1) requiredTerms.push(term.slice(1));
    else if (!term.startsWith('+')) rankTerms.push(term);
  }

  const scoredTools = searchableTools(context).map(tool => {
    const hint = tool.searchHint ?? '';
    // A +term must appear in the NAME, the description, OR the curated
    // searchHint — matching the reference's required-term pre-filter scope (a tool
    // whose intent lives in its description/hint is still gateable).
    if (!requiredTerms.every(rt => requiredTermMatches(rt, tool.name, tool.description, hint))) {
      return { tool, score: 0 };
    }
    // Weigh the terse searchHint (synonyms NOT in the name/description) above the
    // description so a deferred tool is findable by intent. Parity: the reference's
    // Tool.searchHint discovery surface.
    const score = requiredTerms.length * 2 + gradedScore(tool.name, tool.description, hint, rankTerms);
    return { tool, score };
  })
  .filter(s => s.score > 0)
  .sort((a, b) => b.score - a.score)
  .slice(0, maxResults);

  const scoredSkills = skills.map(skill => {
    const description = skill.description || '';
    const whenToUse = skill.whenToUse || '';
    // A +term must appear in the skill NAME, description, OR whenToUse — the
    // whenToUse is the skill's curated intent phrase (the hint analog), so it is
    // both required-term eligible and weighted above the description.
    if (!requiredTerms.every(rt => requiredTermMatches(rt, skill.name, description, whenToUse))) {
      return { skill, score: 0 };
    }
    const score = requiredTerms.length * 2 + gradedScore(skill.name, description, whenToUse, rankTerms);
    return { skill, score };
  })
  .filter(s => s.score > 0)
  .sort((a, b) => b.score - a.score)
  .slice(0, maxResults);

  if (scoredTools.length === 0 && scoredSkills.length === 0) {
    const availableTools = searchableTools(context).map(t => t.name);
    const availableSkills = skills.map(s => s.name);
    // MCP servers connect asynchronously — their tools may not be searchable
    // yet, so a miss is not necessarily final. Name the specific pending
    // servers when any are connecting so the model knows what to retry.
    const pending = getPendingMcpServers(context);
    return {
      output: `No tools or skills matched "${query}".\nTools: ${availableTools.join(', ')}\nSkills: ${availableSkills.length > 0 ? availableSkills.join(', ') : '(none)'}${pendingMcpHint(context, pending)}`,
      isError: false,
      metadata: missMetadata(query, pending, context),
    };
  }

  const sections: string[] = [];

  if (scoredTools.length > 0) {
    const toolResults = scoredTools.map(s =>
      `- **${s.tool.name}** — ${s.tool.description.slice(0, 100)}${s.tool.description.length > 100 ? '...' : ''}`
    ).join('\n');
    sections.push(`Tools matching "${query}":\n\n${toolResults}`);
  }

  if (scoredSkills.length > 0) {
    const skillResults = scoredSkills.map(s => {
      const desc = (s.skill.description || '').slice(0, 100);
      const ellipsis = (s.skill.description || '').length > 100 ? '...' : '';
      const tag = isStanceSkill(s.skill) ? ' [stance]' : '';
      return `- **${s.skill.name}**${tag} — ${desc}${ellipsis} | ${formatSkillActivation(s.skill)}`;
    }).join('\n');
    sections.push(`Skills matching "${query}":\n\n${skillResults}`);
  }

  sections.push('Use tool_search with "select:name" to get details for a specific tool or skill.');

  // Group the MATCHED MCP tools by their contributing server (parity: the reference's
  // per-server MCP bucketing) so a model discovering several MCP tools sees which
  // integration each belongs to — additive metadata, no change to the human-readable
  // ranking. Omitted entirely when no MCP tool matched.
  const matchedTools = scoredTools.map(s => s.tool);
  const mcpServers = getMcpServerBuckets(matchedTools)
    .map(b => ({ server: b.server, tools: b.tools.map(t => t.name) }));

  // Capability-class counts of the matched tools (via the canonical
  // {@link getToolCategory} classifier — no parallel taxonomy), so a model can see
  // the mix of read-only / edit / execution / mcp among hits without inspecting
  // each. Only non-empty classes are reported.
  const toolCategories: Partial<Record<ToolCategory, number>> = {};
  for (const t of matchedTools) {
    const cat = getToolCategory(t);
    toolCategories[cat] = (toolCategories[cat] ?? 0) + 1;
  }

  return {
    output: sections.join('\n\n'),
    isError: false,
    metadata: {
      query,
      matches: [...scoredTools.map(s => s.tool.name), ...scoredSkills.map(s => s.skill.name)],
      total_deferred_tools: searchableTools(context).length,
      ...(Object.keys(toolCategories).length > 0 ? { tool_categories: toolCategories } : {}),
      ...(mcpServers.length > 0 ? { mcp_servers: mcpServers } : {}),
    },
  };
}

export const toolSearchTool: ToolDefinition = {
  name: 'tool_search',
  summary: 'Finds tools and skills, and loads a deferred tool\'s full definition.',
  description:
    'Search for available tools and skills, or load a deferred tool. Query forms:\n' +
    '  - "select:name" — load the full schema for a specific tool (or skill details). ' +
    'Comma-separate names ("select:a,b,c") to load several at once.\n' +
    '  - a bare exact tool/skill name — same as select: (fast path, resolves and loads it directly).\n' +
    '  Name matching for select:/bare-name is case-insensitive (e.g. "Bash" resolves "bash").\n' +
    '  - keywords — ranked fuzzy search over names + descriptions; "+term" REQUIRES that term ' +
    'to appear in the match NAME, other terms only affect ranking.\n' +
    'Results are a ranked bullet list (top max_results). Use when you need a tool/skill not in your current set.',
  inputSchema: {
    type: 'object',
    properties: {
      query: {
        type: 'string',
        description: 'Keywords, "+term" to require a term, a bare exact name, or "select:name[,name2]" to load specific tools/skills.',
      },
      max_results: {
        type: 'number',
        description: 'Maximum number of matches to return (default 5).',
        default: 5,
      },
    },
    required: ['query'],
  },
  isReadOnly: true,
  isConcurrencySafe: true,

  async execute(
    input: Record<string, unknown>,
    context: ToolContext,
  ): Promise<ToolResult> {
    // Single exit: bound every result to the max size (parity with the reference's
    // maxResultSizeChars) so no search can overflow the model's context.
    return boundResult(await runToolSearch(input, context));
  },
};
