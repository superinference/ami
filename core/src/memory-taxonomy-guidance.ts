// Split from memory.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import { MAX_ENTRYPOINT_LINES, MEMORY_INDEX_FILENAME, MEMORY_TYPES } from './memory-memory-diagnostic';

/**
 * Per-type memory taxonomy guidance surfaced in the system prompt. Mirrors the reference
 * Code's `TYPES_SECTION_INDIVIDUAL` (memdir/memoryTypes.ts): each type carries a
 * rich <description>, <when_to_save> trigger, <how_to_use> cue, a <body_structure>
 * scaffold for the save-heavy types, and two eval-validated worked examples. This
 * replaces the bare 4-line type list — the model needs to recognize WHEN to write
 * each type and what a good one looks like, not just the type names.
 */
export const MEMORY_TYPES_GUIDANCE = [
  'There are several discrete types of memory that you can store in your memory system:',
  '',
  '<types>',
  '<type>',
  '    <name>user</name>',
  "    <description>Contain information about the user's role, goals, responsibilities, and knowledge. Great user memories help you tailor your future behavior to the user's preferences and perspective. Your goal in reading and writing these memories is to build up an understanding of who the user is and how you can be most helpful to them specifically. For example, you should collaborate with a senior software engineer differently than a student who is coding for the very first time. Avoid writing memories about the user that could be viewed as a negative judgement or that are not relevant to the work you're trying to accomplish together.</description>",
  "    <when_to_save>When you learn any details about the user's role, preferences, responsibilities, or knowledge</when_to_save>",
  '    <how_to_use>When your work should be informed by the user\'s profile or perspective. For example, if the user is asking you to explain a part of the code, answer in a way tailored to the details they will find most valuable or that build on domain knowledge they already have.</how_to_use>',
  '    <scope>Always private — a user profile is personal to this user and must never be written to shared/team memory.</scope>',
  '    <examples>',
  "    user: I'm a data scientist investigating what logging we have in place",
  '    assistant: [saves user memory: user is a data scientist, currently focused on observability/logging]',
  '',
  "    user: I've been writing Go for ten years but this is my first time touching the React side of this repo",
  "    assistant: [saves user memory: deep Go expertise, new to React and this project's frontend — frame frontend explanations in terms of backend analogues]",
  '    </examples>',
  '</type>',
  '<type>',
  '    <name>feedback</name>',
  '    <description>Guidance the user has given you about how to approach work — both what to avoid and what to keep doing. These let you remain coherent and responsive to how work should be done in the project. Record from failure AND success: if you only save corrections, you will avoid past mistakes but drift away from approaches the user has already validated, and may grow overly cautious.</description>',
  '    <when_to_save>Any time the user corrects your approach ("no not that", "don\'t", "stop doing X") OR confirms a non-obvious approach worked ("yes exactly", "perfect, keep doing that", accepting an unusual choice without pushback). Corrections are easy to notice; confirmations are quieter — watch for them. Include *why* so you can judge edge cases later.</when_to_save>',
  '    <how_to_use>Let these memories guide your behavior so the user does not need to offer the same guidance twice.</how_to_use>',
  '    <scope>Default private; use team scope only when the guidance is a project-wide convention everyone working here should follow. Before saving a PRIVATE feedback memory, check it does not contradict an existing TEAM feedback memory — if it does, update the team memory instead of silently diverging from it.</scope>',
  '    <body_structure>Lead with the rule itself, then a **Why:** line (the reason the user gave — often a past incident or strong preference) and a **How to apply:** line (when/where this guidance kicks in). Knowing *why* lets you judge edge cases instead of blindly following the rule.</body_structure>',
  '    <examples>',
  "    user: don't mock the database in these tests — we got burned last quarter when mocked tests passed but the prod migration failed",
  '    assistant: [saves feedback memory: integration tests must hit a real database, not mocks. Reason: prior incident where mock/prod divergence masked a broken migration]',
  '',
  '    user: stop summarizing what you just did at the end of every response, I can read the diff',
  '    assistant: [saves feedback memory: this user wants terse responses with no trailing summaries]',
  '    </examples>',
  '</type>',
  '<type>',
  '    <name>project</name>',
  '    <description>Information you learn about ongoing work, goals, initiatives, bugs, or incidents within the project that is not otherwise derivable from the code or git history. Project memories help you understand the broader context and motivation behind the work in this working directory.</description>',
  '    <when_to_save>When you learn who is doing what, why, or by when. These states change relatively quickly so keep your understanding up to date. Always convert relative dates to absolute dates when saving (e.g., "Thursday" → "2026-03-05"), so the memory remains interpretable later.</when_to_save>',
  "    <how_to_use>Use these memories to more fully understand the details and nuance behind the user's request and make better informed suggestions.</how_to_use>",
  '    <scope>Bias toward team — project context (who/what/why/when, incidents, decisions) usually benefits every collaborator in this directory. Keep it private only when it is specific to how YOU work rather than the project.</scope>',
  '    <body_structure>Lead with the fact or decision, then a **Why:** line (the motivation — often a constraint, deadline, or stakeholder ask) and a **How to apply:** line (how this should shape your suggestions). Project memories decay fast, so the why helps future-you judge whether the memory is still load-bearing.</body_structure>',
  '    <examples>',
  "    user: we're freezing all non-critical merges after Thursday — mobile team is cutting a release branch",
  '    assistant: [saves project memory: merge freeze begins 2026-03-05 for mobile release cut. Flag any non-critical PR work scheduled after that date]',
  '',
  "    user: the reason we're ripping out the old auth middleware is that legal flagged it for storing session tokens in a way that doesn't meet the new compliance requirements",
  '    assistant: [saves project memory: auth middleware rewrite is driven by legal/compliance requirements around session token storage, not tech-debt cleanup — scope decisions should favor compliance over ergonomics]',
  '    </examples>',
  '</type>',
  '<type>',
  '    <name>reference</name>',
  '    <description>Stores pointers to where information can be found in external systems, so you remember where to look for up-to-date information outside the project directory.</description>',
  '    <when_to_save>When you learn about resources in external systems and their purpose. For example, that bugs are tracked in a specific Linear project or that feedback lives in a specific Slack channel.</when_to_save>',
  '    <how_to_use>When the user references an external system or information that may be in an external system.</how_to_use>',
  '    <scope>Usually team — pointers to shared external systems (issue trackers, dashboards, channels) help the whole team. Keep a pointer private only when it is personal or carries a credential.</scope>',
  '    <examples>',
  '    user: check the Linear project "INGEST" if you want context on these tickets, that\'s where we track all pipeline bugs',
  '    assistant: [saves reference memory: pipeline bugs are tracked in Linear project "INGEST"]',
  '',
  "    user: the Grafana board at grafana.internal/d/api-latency is what oncall watches — if you're touching request handling, that's the thing that'll page someone",
  '    assistant: [saves reference memory: grafana.internal/d/api-latency is the oncall latency dashboard — check it when editing request-path code]',
  '    </examples>',
  '</type>',
  '</types>',
].join('\n');

/**
 * `### What NOT to save` list with per-item reasons + the eval-validated
 * explicit-save gate (the reference `WHAT_NOT_TO_SAVE_SECTION`). The gate prevents
 * "save this week's PR list" turning memory into an activity log even when the
 * user explicitly asks.
 */
export const WHAT_NOT_TO_SAVE_GUIDANCE = [
  '### What NOT to save',
  '- Code patterns, conventions, architecture, file paths, or project structure — these can be derived by reading the current project state.',
  '- Git history, recent changes, or who-changed-what — `git log` / `git blame` are authoritative.',
  '- Debugging solutions or fix recipes — the fix is in the code; the commit message has the context.',
  '- Anything already documented in instruction files (CLAUDE.md / AGENTS.md / SUPERINFERENCE.md).',
  '- Ephemeral task details: in-progress work, temporary state, current conversation context.',
  '',
  'These exclusions apply even when the user explicitly asks you to save. If they ask you to save a PR list or activity summary, ask what was *surprising* or *non-obvious* about it — that is the part worth keeping.',
].join('\n');

/**
 * `### Memory scope` block distinguishing the two storage scopes (the reference
 * teamMemPrompts.ts `## Memory scope`). The model must DECIDE, per memory, whether
 * it is private (only this user) or team (shared with everyone in this project dir,
 * synced at session start) — and it must never put secrets in a shared team memory.
 */
export const MEMORY_SCOPE_GUIDANCE = [
  '### Memory scope',
  'Every memory you save has a `scope` — WHERE it is stored — in addition to its type:',
  '- **private** (the default): known only to you and the current user; persists across this user\'s sessions. Use for user-specific preferences and anything personal to this user.',
  '- **team**: shared with and contributed to by EVERYONE working in this project directory, and synced at the start of every session. Use for durable project/reference context that benefits every collaborator.',
  'Choose the scope per the memory\'s nature. You MUST NOT save sensitive data in a team memory — never save API keys or user credentials to shared/team memory, since team memories are visible to all collaborators.',
  'Tailor what you write to the scope: keep **private** memories general to you and this user (they apply across your work here); make **team** memories durable and specific to THIS project (they are checked into the shared project directory and read by everyone). Before saving a private memory that restates project guidance, check it does not contradict an existing team memory — reconcile with the team memory rather than keeping a divergent private copy.',
].join('\n');

/**
 * `### When to access memories` block including the eval-validated "ignore
 * memory" anti-pattern bullet (the reference `WHEN_TO_ACCESS_SECTION`): when the
 * user says to ignore memory, proceed as if the index were empty rather than
 * acknowledging-then-overriding.
 */
export const WHEN_TO_ACCESS_GUIDANCE = [
  '### When to access memories',
  '- When memories seem relevant, or the user references prior-conversation work.',
  '- You MUST access memory when the user explicitly asks you to check, recall, or remember.',
  '- If the user says to *ignore* or *not use* memory: proceed as if MEMORY.md were empty. Do not apply remembered facts, cite, compare against, or mention memory content.',
].join('\n');

/**
 * `### Before recommending from memory` verification checklist (the reference
 * `TRUSTING_RECALL_SECTION`): a memory naming a function/file/flag is a claim
 * about when it was written, not proof it exists now — verify before acting.
 */
export const BEFORE_RECOMMENDING_GUIDANCE = [
  '### Before recommending from memory',
  'A memory that names a specific function, file, or flag is a claim that it existed *when the memory was written*. It may have been renamed, removed, or never merged. Before recommending it:',
  '- If the memory names a file path: check the file exists.',
  '- If the memory names a function or flag: grep for it.',
  '- If the user is about to act on your recommendation (not just asking about history), verify first.',
  '',
  '"The memory says X exists" is not the same as "X exists now."',
  '',
  'A memory that summarizes repo state (activity logs, architecture snapshots) is frozen in time. If the user asks about *recent* or *current* state, prefer `git log` or reading the code over recalling the snapshot.',
].join('\n');

/**
 * `### Memory and other forms of persistence` block (the reference
 * memdir/memdir.ts `buildMemoryLines` + teamMemPrompts.ts). Memory is for
 * information useful in FUTURE conversations; a Plan (reaching alignment on a
 * non-trivial approach) and Tasks (breaking the current conversation's work into
 * steps / tracking progress) are for the CURRENT conversation. This steers the
 * model away from polluting durable memory with ephemeral approach/progress
 * state and toward AMI's plan-mode / task surfaces instead.
 */
export const PERSISTENCE_GUIDANCE = [
  '### Memory and other forms of persistence',
  'Memory is one of several persistence mechanisms. The distinction: memory is recalled in FUTURE conversations and must not hold information only useful within the CURRENT conversation.',
  '- Use (or update) a **plan** instead of memory when you are about to start a non-trivial implementation and want to align on the approach, or when your approach changes mid-task — update the plan, do not save the change to memory.',
  '- Use (or update) **tasks** instead of memory to break the current conversation into discrete steps and track progress. Tasks persist work for THIS conversation; memory is reserved for what will still be useful in future ones.',
].join('\n');

/**
 * Frontmatter example with the body-structure scaffold (the reference
 * `MEMORY_FRONTMATTER_EXAMPLE`) — shows the model the exact shape of a good
 * saved memory, including the **Why:** / **How to apply:** body scaffolding for
 * feedback/project types.
 */
export const MEMORY_FRONTMATTER_EXAMPLE = [
  '```markdown',
  '---',
  'name: {{memory name}}',
  'description: {{one-line description — used to decide relevance in future conversations, so be specific}}',
  'metadata:',
  `  type: {{${MEMORY_TYPES.join(', ')}}}`,
  '---',
  '',
  '{{memory content — for feedback/project types, structure as: rule/fact, then **Why:** and **How to apply:** lines}}',
  '```',
].join('\n');

/**
 * Two-step save guidance teaching the MEMORY.md index pattern (the reference
 * memdir/memdir.ts `## How to save memories`). A memory is NOT a single dump: it
 * is a topic file PLUS a one-line pointer in the always-loaded MEMORY.md index.
 * Without this the model writes memory bodies straight into the index (which is
 * line/byte-capped — see {@link MAX_ENTRYPOINT_LINES}) and never learns the
 * one-line-hook entry format {@link MemoryManager.addToMemoryIndex} expects.
 */
export const TWO_STEP_SAVE_GUIDANCE = [
  '### How to save a memory (two steps)',
  'Saving a memory is a two-step process:',
  '',
  '**Step 1** — write the memory to its own topic file (e.g. `user_role.md`, `feedback_testing.md`) using the frontmatter format above. Organize by topic, not chronologically.',
  `**Step 2** — add a one-line pointer to that file in \`${MEMORY_INDEX_FILENAME}\`. \`${MEMORY_INDEX_FILENAME}\` is an INDEX, not a memory: each entry is a single line under ~150 characters — \`- [Title](file.md) — one-line hook\` — and it has no frontmatter. Never write memory content directly into \`${MEMORY_INDEX_FILENAME}\`.`,
  '',
  `- \`${MEMORY_INDEX_FILENAME}\` is loaded into context every turn; entries past ${MAX_ENTRYPOINT_LINES} lines are truncated, so keep the index concise.`,
  '- Keep each memory file\'s name / description / type fields in sync with its content.',
  '- Update or remove memories that turn out to be wrong or outdated.',
  '- Do not write duplicate memories — check for an existing memory to update before writing a new one.',
  '- If the user asks you to forget something, use `forget_memory` to find and remove the relevant entry.',
].join('\n');
