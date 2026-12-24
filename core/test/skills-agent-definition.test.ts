import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  validateIdentifierName, validateAgentType, validateSkillName, parseArgumentNames,
  parseSkillAliases, requiredEnvSatisfied, agentPluginRoot, AGENT_PERMISSION_MODES,
  BUBBLE_PERMISSION_MODE, REDACTED_SKILL_ARGS,
} from '../src/skills-agent-definition';
import { MAX_SKILL_ARG_NAMES, MAX_SKILL_ARG_NAME_LENGTH } from '../src/skills-validate-skill-args';

describe('skills-agent-definition', () => {
  it('validateIdentifierName checks each rule in order', () => {
    assert.equal(validateIdentifierName('X', ''), 'X is required');
    assert.match(validateIdentifierName('X', '-ab')!, /start and end/);
    assert.match(validateIdentifierName('X', 'ab')!, /at least 3/);
    assert.match(validateIdentifierName('X', 'a'.repeat(51))!, /less than 50/);
    assert.equal(validateIdentifierName('X', 'abc-1'), null);
    assert.match(validateAgentType('')!, /^Agent type/);
    assert.match(validateSkillName('')!, /^Skill name/);
  });

  it('parseArgumentNames handles strings, arrays and other values', () => {
    assert.deepEqual(parseArgumentNames('a, b  a 12 '), ['a', 'b']);
    assert.deepEqual(parseArgumentNames(['x', 5, 'x', 'y'.repeat(MAX_SKILL_ARG_NAME_LENGTH + 1)]), ['x']);
    assert.deepEqual(parseArgumentNames(42), []);
    const many = Array.from({ length: MAX_SKILL_ARG_NAMES + 5 }, (_, i) => `n${i}`);
    assert.equal(parseArgumentNames(many).length, MAX_SKILL_ARG_NAMES);
  });

  it('parseSkillAliases normalizes', () => {
    assert.deepEqual(parseSkillAliases('a,b'), ['a', 'b']);
    assert.deepEqual(parseSkillAliases(null), []);
  });

  it('requiredEnvSatisfied', () => {
    assert.equal(requiredEnvSatisfied(undefined, {}), true);
    assert.equal(requiredEnvSatisfied([], {}), true);
    assert.equal(requiredEnvSatisfied(['', 1 as unknown as string, 'A'], { A: 'v' }), true);
    assert.equal(requiredEnvSatisfied(['A'], {}), false);
    assert.equal(requiredEnvSatisfied(['A'], { A: '  ' }), false);
  });

  it('agentPluginRoot', () => {
    assert.equal(agentPluginRoot({ baseDir: ' /b ', filePath: '/x/y.md' }), '/b');
    assert.equal(agentPluginRoot({ baseDir: ' ', filePath: '/x/y.md' }), '/x');
    assert.equal(agentPluginRoot({ filePath: '<builtin>' }), undefined);
    assert.equal(agentPluginRoot({ filePath: 'y.md' }), undefined);
    assert.equal(agentPluginRoot({ filePath: undefined as unknown as string }), undefined);
    assert.equal(agentPluginRoot({ filePath: '/y.md' }), undefined);
  });

  it('constants', () => {
    assert.ok(AGENT_PERMISSION_MODES.includes('plan'));
    assert.equal(BUBBLE_PERMISSION_MODE, 'bubble');
    assert.equal(REDACTED_SKILL_ARGS, '***');
  });
});
