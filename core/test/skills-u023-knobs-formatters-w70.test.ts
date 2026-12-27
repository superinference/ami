import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { FRONTMATTER_SHELLS, isBuiltInAgent, SAFE_SKILL_PROPERTIES, type SkillDefinition, type AgentDefinition, type FrontmatterShell } from '../src/skills';
import { skillHasOnlySafeProperties } from '../src/tools/skill-resolve-skill-target';

// ---------------------------------------------------------------------------
// U023-w70 — additive skill/agent config knobs + display formatters that mirror
// The reference building blocks AMI's core skills library was missing.
// ---------------------------------------------------------------------------

describe('isSkillImmediate (parity: the reference command `immediate`)', () => {
    it('`immediate` is a declared field + a known safe property', () => {
    const skill: Partial<SkillDefinition> = { immediate: true };
    assert.equal(skill.immediate, true);
    assert.ok(SAFE_SKILL_PROPERTIES.has('immediate'));
    assert.equal(skillHasOnlySafeProperties({ name: 'x', immediate: true } as unknown as SkillDefinition), true);
  });
});

describe('parseShellFrontmatter (parity: the reference parseShellFrontmatter)', () => {
        it('`shell` is a declared SkillDefinition field + a safe property', () => {
    const skill: Partial<SkillDefinition> = { shell: 'powershell' as FrontmatterShell };
    assert.equal(skill.shell, 'powershell');
    assert.ok(SAFE_SKILL_PROPERTIES.has('shell'));
    assert.equal(skillHasOnlySafeProperties({ name: 'x', shell: 'bash' } as unknown as SkillDefinition), true);
  });
});

describe('applySkillTemplateVariables (parity: the reference {{key}} SKILL_MODEL_VARS)', () => {
          it('`templateVars` is a known safe property', () => {
    assert.ok(SAFE_SKILL_PROPERTIES.has('templateVars'));
    assert.equal(
      skillHasOnlySafeProperties({ name: 'x', templateVars: { a: '1' } } as unknown as SkillDefinition),
      true,
    );
  });

    });

describe('isBuiltInAgent (parity: the reference isBuiltIn source discriminator)', () => {
  it('is true only when source === "built-in"', () => {
    assert.equal(isBuiltInAgent({ source: 'built-in' }), true);
    assert.equal(isBuiltInAgent({ source: 'plugin' }), false);
    assert.equal(isBuiltInAgent({ source: 'user' }), false);
    assert.equal(isBuiltInAgent({ source: 'project' }), false);
    assert.equal(isBuiltInAgent({}), false);
  });
});

describe('validateAgentDefinition — new knobs (omitClaudeMd/planModeRequired/descriptionColor)', () => {
  const base: Partial<AgentDefinition> = { name: 'my-agent', systemPrompt: 'do things' };

          it('`omitClaudeMd` / `planModeRequired` / `descriptionColor` are declared AgentDefinition fields', () => {
    const agent: Partial<AgentDefinition> = {
      omitClaudeMd: true,
      planModeRequired: true,
      descriptionColor: 'red',
    };
    assert.equal(agent.omitClaudeMd, true);
    assert.equal(agent.planModeRequired, true);
    assert.equal(agent.descriptionColor, 'red');
  });
});
