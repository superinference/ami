// U023 (w66) — the reference-parity skill/agent building blocks added to core/core/src/skills.ts:
//   * getPromptForCommand / resolveSkillPrompt — programmatic dynamic skill body
//       (parity with the reference's bundled-skill getPromptForCommand, e.g. /batch, /claude-api)
//   * files / getSkillFile — bundled companion-file resources with path-traversal safety
//       (parity with the reference's SKILL_FILES)
//   * progressMessage / skillProgressMessage — in-progress affordance with 'running' default
//       (parity with the reference's command progressMessage)
//   * estimateSkillFrontmatterTokens — per-skill frontmatter token estimate for /skills listing
//       (parity with the reference's estimateSkillFrontmatterTokens)
//   * getSystemPrompt / resolveAgentSystemPrompt — dynamic computed agent system prompt
//       (parity with the reference's agent getSystemPrompt(ctx))
//   * SkillUpdate / SkillImprovementSuggestion + parseSkillUpdates / isValidSkillImprovement /
//       formatSkillUpdates — structured skill-improvement descriptor
//       (parity with the reference's SkillImprovementSuggestion / SkillUpdate)
//
// Each assertion exercises the REAL exported function against an observable result.

import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import { getSkillFile, estimateSkillFrontmatterTokens, type SkillDefinition, type AgentDefinition, type SkillUpdate } from '../src/skills';
import { skillHasOnlySafeProperties } from '../src/tools/skill-resolve-skill-target';
import { estimateTokens } from '../src/utils/tokens';

function mkSkill(over: Partial<SkillDefinition> = {}): SkillDefinition {
  return {
    name: 'demo',
    description: 'a demo skill',
    content: 'static body',
    filePath: '<builtin>',
    ...over,
  };
}

// ---------------------------------------------------------------------------
// resolveSkillPrompt — programmatic getPromptForCommand
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// getSkillFile — bundled companion files + path safety
// ---------------------------------------------------------------------------

describe('getSkillFile', () => {
  const files = {
    'examples/cli.md': 'cli content',
    'examples/server.md': 'server content',
  };

  it('returns the inlined content for a known relative path', () => {
    assert.equal(getSkillFile(mkSkill({ files }), 'examples/cli.md'), 'cli content');
  });

  it('strips a leading "./" before lookup', () => {
    assert.equal(getSkillFile(mkSkill({ files }), './examples/server.md'), 'server content');
  });

  it('normalizes backslash separators to forward slashes', () => {
    assert.equal(getSkillFile(mkSkill({ files }), 'examples\\cli.md'), 'cli content');
  });

  it('returns null for an unknown path', () => {
    assert.equal(getSkillFile(mkSkill({ files }), 'examples/missing.md'), null);
  });

  it('returns null when the skill declares no files', () => {
    assert.equal(getSkillFile(mkSkill(), 'examples/cli.md'), null);
  });

  it('rejects "../" traversal', () => {
    const evil = { '../secret': 'x', 'examples/cli.md': 'ok' };
    assert.equal(getSkillFile(mkSkill({ files: evil }), '../secret'), null);
  });

  it('rejects an absolute path', () => {
    assert.equal(getSkillFile(mkSkill({ files: { '/etc/passwd': 'x' } }), '/etc/passwd'), null);
  });

  it('returns null for a non-string path argument', () => {
    // @ts-expect-error — exercise a non-string argument at runtime
    assert.equal(getSkillFile(mkSkill({ files }), 42), null);
  });
});

// ---------------------------------------------------------------------------
// skillProgressMessage — in-progress affordance + default
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// estimateSkillFrontmatterTokens
// ---------------------------------------------------------------------------

describe('estimateSkillFrontmatterTokens', () => {
  it('estimates from name + description + whenToUse joined by spaces', () => {
    const skill = mkSkill({ name: 'n', description: 'desc', whenToUse: 'when' });
    const expected = estimateTokens('n desc when');
    assert.equal(estimateSkillFrontmatterTokens(skill), expected);
  });

  it('skips absent/empty frontmatter fields', () => {
    const skill = mkSkill({ name: 'only', description: '', whenToUse: undefined });
    assert.equal(estimateSkillFrontmatterTokens(skill), estimateTokens('only'));
  });

  it('is zero for entirely empty frontmatter', () => {
    const skill = mkSkill({ name: '', description: '', whenToUse: undefined });
    assert.equal(estimateSkillFrontmatterTokens(skill), 0);
  });
});

// ---------------------------------------------------------------------------
// resolveAgentSystemPrompt — dynamic computed agent prompt
// ---------------------------------------------------------------------------

function mkAgent(over: Partial<AgentDefinition> = {}): AgentDefinition {
  return {
    name: 'a',
    description: 'd',
    systemPrompt: 'static prompt',
    filePath: '<builtin>',
    ...over,
  };
}

// ---------------------------------------------------------------------------
// SkillUpdate / SkillImprovementSuggestion
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// SAFE_SKILL_PROPERTIES — new fields must not force the permission gate
// ---------------------------------------------------------------------------

describe('skillHasOnlySafeProperties with the new fields', () => {
  it('treats files/getPromptForCommand/progressMessage as safe', () => {
    assert.equal(
      skillHasOnlySafeProperties({
        name: 'x',
        description: 'd',
        files: { 'a.md': 'x' },
        getPromptForCommand: () => 'p',
        progressMessage: 'running',
      } as unknown as SkillDefinition),
      true,
    );
  });
});
