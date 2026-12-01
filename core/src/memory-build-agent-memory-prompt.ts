// Split from memory.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as path from 'path';
import type { AgentMemoryScope } from './skills';
import { abbreviateHome } from './utils/path';
import { MEMORY_INDEX_FILENAME } from './memory-memory-diagnostic';
import { ensureMemoryDirMode, truncateEntrypointContent } from './memory-truncate-entrypoint-content';
import { MEMORY_FRONTMATTER_EXAMPLE, MEMORY_TYPES_GUIDANCE, PERSISTENCE_GUIDANCE, TWO_STEP_SAVE_GUIDANCE, WHAT_NOT_TO_SAVE_GUIDANCE } from './memory-taxonomy-guidance';
import { AGENT_MEMORY_DISPLAY_NAME } from './memory-parse-frontmatter';
import { AGENT_MEMORY_SCOPE_NOTE, getAgentMemoryDir } from './memory-get-agent-memory-dir';

/**
 * Build the "Persistent Agent Memory" prompt block for a memory-enabled agent
 * (parity: the reference's `loadAgentMemoryPrompt` + `buildMemoryPrompt`). Seeds
 * the agent-memory directory (best-effort mkdir), reads and size-caps the existing
 * MEMORY.md entrypoint, and assembles the save/type/persistence guidance (reusing
 * the SAME guidance constants as the global auto-memory prompt — no duplicate
 * copy) plus a scope-specific note. Synchronous: it runs at agent-spawn time while
 * the subagent's system prompt is assembled.
 */
export function buildAgentMemoryPrompt(
  agentType: string,
  scope: AgentMemoryScope,
  cwd: string,
  env: NodeJS.ProcessEnv = process.env,
): string {
  const memoryDir = getAgentMemoryDir(agentType, scope, cwd, env);
  // Seed the directory so the agent's first write_memory finds it; a read-only /
  // unwritable mount is logged by ensureMemoryDirMode and tolerated here (the
  // write tool recreates parent dirs), so a bad mount never strands the spawn.
  try { ensureMemoryDirMode(memoryDir); } catch { /* best effort — tolerated */ }

  let entrypointContent = '';
  try {
    entrypointContent = fs.readFileSync(path.join(memoryDir, MEMORY_INDEX_FILENAME), 'utf-8');
  } catch { /* no entrypoint yet */ }

  const lines: string[] = [
    `# ${AGENT_MEMORY_DISPLAY_NAME}`,
    '',
    `You have a persistent, file-based memory system for the \`${agentType}\` agent at \`${abbreviateHome(memoryDir)}\`. Build it up across runs so future spawns start already carrying the context they need.`,
    AGENT_MEMORY_SCOPE_NOTE[scope],
    '',
    MEMORY_TYPES_GUIDANCE,
    '',
    WHAT_NOT_TO_SAVE_GUIDANCE,
    '',
    '### Saving a memory',
    'Lead feedback/project memories with the rule/fact, then a **Why:** line and a **How to apply:** line. Use this frontmatter:',
    MEMORY_FRONTMATTER_EXAMPLE,
    '',
    TWO_STEP_SAVE_GUIDANCE,
    '',
    PERSISTENCE_GUIDANCE,
    '',
    `## ${MEMORY_INDEX_FILENAME}`,
    '',
    entrypointContent.trim()
      ? truncateEntrypointContent(entrypointContent)
      : `Your ${MEMORY_INDEX_FILENAME} is currently empty. When you save new memories, they will appear here.`,
  ];
  return lines.join('\n');
}
