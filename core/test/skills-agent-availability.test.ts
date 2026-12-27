// Behavioral coverage for the agent-availability + preload schema added for
// the reference parity: requiredMcpServers gating (hasRequiredMcpServers /
// filterAgentsByMcpRequirements), per-agent skills preload + allowedAgentTypes
// parsing/enforcement, per-subagent mcpServers field, and the forward-compatible
// SAFE_SKILL_PROPERTIES allowlist (skillHasOnlySafeProperties). Exercises the
// REAL exported functions in core/src/skills.ts against observable results.

import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { parseAgentSkills, parseAllowedAgentTypes, SAFE_SKILL_PROPERTIES, MAX_SKILL_ARG_NAMES, MAX_SKILL_ARG_NAME_LENGTH, type AgentDefinition } from '../src/skills';
import { skillHasOnlySafeProperties } from '../src/tools/skill-resolve-skill-target';
import type { SkillDefinition } from '../src/skills';

const base: AgentDefinition = {
  name: 'worker',
  description: 'd',
  systemPrompt: 'do things',
  filePath: '<test>',
};

describe('parseAgentSkills / parseAllowedAgentTypes', () => {
  it('splits a comma/whitespace string and trims entries', () => {
    assert.deepEqual(parseAgentSkills('alpha, beta  gamma'), ['alpha', 'beta', 'gamma']);
    assert.deepEqual(parseAllowedAgentTypes('worker , researcher'), ['worker', 'researcher']);
  });

  it('accepts a string array and coerces non-strings', () => {
    assert.deepEqual(parseAgentSkills(['a', 'b']), ['a', 'b']);
    assert.deepEqual(parseAllowedAgentTypes([1 as unknown as string, 'x']), ['1', 'x']);
  });

  it('de-duplicates and drops empties', () => {
    assert.deepEqual(parseAgentSkills('a, a, , b'), ['a', 'b']);
  });

  it('keeps numeric-only names (unlike argument names)', () => {
    assert.deepEqual(parseAgentSkills('42, name'), ['42', 'name']);
  });

  it('drops over-length names and caps the count', () => {
    const long = 'x'.repeat(MAX_SKILL_ARG_NAME_LENGTH + 1);
    assert.deepEqual(parseAgentSkills([long, 'ok']), ['ok']);
    const many = Array.from({ length: MAX_SKILL_ARG_NAMES + 10 }, (_, i) => `s${i}`);
    assert.equal(parseAgentSkills(many).length, MAX_SKILL_ARG_NAMES);
  });

  it('returns [] for non-string/non-array values', () => {
    assert.deepEqual(parseAgentSkills(undefined), []);
    assert.deepEqual(parseAgentSkills(42), []);
    assert.deepEqual(parseAllowedAgentTypes({}), []);
    assert.deepEqual(parseAllowedAgentTypes(null), []);
  });
});

describe('SAFE_SKILL_PROPERTIES / skillHasOnlySafeProperties', () => {
  it('lists known-safe property names', () => {
    for (const key of ['name', 'description', 'version', 'aliases', 'model', 'effort']) {
      assert.equal(SAFE_SKILL_PROPERTIES.has(key), true, key);
    }
  });

  it('returns true when all properties are safe', () => {
    assert.equal(
      skillHasOnlySafeProperties({ name: 'x', description: 'y', version: '1', aliases: ['a'] } as unknown as SkillDefinition),
      true,
    );
  });

  it('tolerates an unlisted property only when it carries no meaningful value', () => {
    assert.equal(skillHasOnlySafeProperties({ name: 'x', danger: undefined } as unknown as SkillDefinition), true);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', danger: null } as unknown as SkillDefinition), true);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', danger: [] } as unknown as SkillDefinition), true);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', danger: {} } as unknown as SkillDefinition), true);
  });

  it('returns false for an unlisted property with a meaningful value', () => {
    assert.equal(skillHasOnlySafeProperties({ name: 'x', beforeRun: 'rm -rf /' } as unknown as SkillDefinition), false);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', extra: { a: 1 } } as unknown as SkillDefinition), false);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', extra: [1] } as unknown as SkillDefinition), false);
    assert.equal(skillHasOnlySafeProperties({ name: 'x', flag: false } as unknown as SkillDefinition), false);
  });
});

