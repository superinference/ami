import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  getAgentSourceDisplayName, parseAgentColor, parseMemoryScope, parseIsolationMode, parseBackgroundFlag,
  parseBooleanFlag, normalizeNameList, parseAgentSkills, parseAllowedAgentTypes, sanitizeSkillArgs,
  validateSkillArgs, coerceDescriptionToString, parseEffort, MAX_SKILL_ARG_NAMES, MAX_SKILL_ARG_NAME_LENGTH,
  MAX_SKILL_ARG_VALUE_LENGTH, MAX_SKILL_ARG_TOTAL_CHARS, SKILL_KINDS, SYSTEM_PROMPT_MODES,
} from '../src/skills-validate-skill-args';

describe('skills-validate-skill-args', () => {
  it('getAgentSourceDisplayName', () => {
    const m: Record<string, string> = {
      all: 'All sources', 'built-in': 'Built-in', plugin: 'Plugin', managed: 'Managed', user: 'User',
      local: 'Local', project: 'Project', flag: 'Flag',
    };
    for (const [k, v] of Object.entries(m)) assert.equal(getAgentSourceDisplayName(k as never), v);
    assert.equal(getAgentSourceDisplayName(undefined), 'Unknown');
  });

  it('enum parsers', () => {
    assert.equal(parseAgentColor(' Red '), 'red');
    assert.equal(parseAgentColor('teal'), undefined);
    assert.equal(parseAgentColor(1), undefined);
    assert.equal(parseMemoryScope('LOCAL'), 'local');
    assert.equal(parseMemoryScope(null), undefined);
    assert.equal(parseIsolationMode(' worktree'), 'worktree');
    assert.equal(parseIsolationMode('x'), undefined);
    assert.equal(parseIsolationMode(1), undefined);
    assert.deepEqual(SKILL_KINDS, ['workflow']);
    assert.ok(SYSTEM_PROMPT_MODES.includes('append'));
  });

  it('flag parsers', () => {
    assert.deepEqual(parseBackgroundFlag(undefined), { value: undefined, invalid: false });
    assert.deepEqual(parseBackgroundFlag('true'), { value: true, invalid: false });
    assert.deepEqual(parseBackgroundFlag(false), { value: undefined, invalid: false });
    assert.deepEqual(parseBackgroundFlag('yes'), { value: undefined, invalid: true });
    assert.deepEqual(parseBooleanFlag(undefined), { value: undefined, invalid: false });
    assert.deepEqual(parseBooleanFlag(true), { value: true, invalid: false });
    assert.deepEqual(parseBooleanFlag('false'), { value: false, invalid: false });
    assert.deepEqual(parseBooleanFlag(1), { value: undefined, invalid: true });
    assert.deepEqual(parseBackgroundFlag(true), { value: true, invalid: false });
    assert.deepEqual(parseBackgroundFlag('false'), { value: undefined, invalid: false });
    assert.deepEqual(parseBooleanFlag('true'), { value: true, invalid: false });
    assert.deepEqual(parseBooleanFlag(false), { value: false, invalid: false });
  });

  it('name lists', () => {
    assert.deepEqual(normalizeNameList('a, b a'), ['a', 'b']);
    assert.deepEqual(normalizeNameList([1, '', 'x'.repeat(MAX_SKILL_ARG_NAME_LENGTH + 1)]), ['1']);
    assert.deepEqual(normalizeNameList({}), []);
    assert.equal(normalizeNameList(Array.from({ length: 70 }, (_, i) => `n${i}`)).length, MAX_SKILL_ARG_NAMES);
    assert.deepEqual(parseAgentSkills('s'), ['s']);
    assert.deepEqual(parseAllowedAgentTypes(['t']), ['t']);
  });

  it('sanitizeSkillArgs caps names, values and total size', () => {
    const longKey = 'k'.repeat(MAX_SKILL_ARG_NAME_LENGTH + 5);
    const out = sanitizeSkillArgs({ [longKey]: 'v', n: 7 as never, big: 'x'.repeat(MAX_SKILL_ARG_VALUE_LENGTH + 1) });
    assert.equal(out['k'.repeat(MAX_SKILL_ARG_NAME_LENGTH)], 'v');
    assert.equal(out.n, '7');
    assert.equal(out.big!.length, MAX_SKILL_ARG_VALUE_LENGTH);
    const many: Record<string, string> = {};
    for (let i = 0; i < 70; i++) many[`a${i}`] = 'x'.repeat(MAX_SKILL_ARG_VALUE_LENGTH);
    const capped = sanitizeSkillArgs(many);
    const total = Object.entries(capped).reduce((s, [k, v]) => s + k.length + v.length, 0);
    assert.ok(total <= MAX_SKILL_ARG_TOTAL_CHARS);
    assert.ok(Object.keys(capped).length < 70);
  });

  it('validateSkillArgs reports every limit', () => {
    assert.deepEqual(validateSkillArgs({ a: 'b' }), { valid: true, warnings: [] });
    const many: Record<string, string> = {};
    for (let i = 0; i < 70; i++) many[`a${i}`] = 'x'.repeat(MAX_SKILL_ARG_VALUE_LENGTH + 1);
    many['k'.repeat(MAX_SKILL_ARG_NAME_LENGTH + 1)] = 5 as never;
    const r = validateSkillArgs(many);
    assert.equal(r.valid, false);
    assert.ok(r.warnings.some((w) => w.startsWith('Too many arguments')));
    assert.ok(r.warnings.some((w) => w.startsWith('Argument name too long')));
    assert.ok(r.warnings.some((w) => w.startsWith('Argument value too long')));
    assert.ok(r.warnings.some((w) => w.startsWith('Total argument size')));
  });

  it('coerceDescriptionToString', () => {
    assert.equal(coerceDescriptionToString(' d '), 'd');
    assert.equal(coerceDescriptionToString(' '), null);
    assert.equal(coerceDescriptionToString(3), '3');
    assert.equal(coerceDescriptionToString(Infinity), null);
    assert.equal(coerceDescriptionToString(false), 'false');
    assert.equal(coerceDescriptionToString({}), null);
  });

  it('parseEffort', () => {
    assert.equal(parseEffort(3), '3');
    assert.equal(parseEffort(-1), undefined);
    assert.equal(parseEffort(1.5), undefined);
    assert.equal(parseEffort(' HIGH '), 'high');
    assert.equal(parseEffort('42'), '42');
    assert.equal(parseEffort('huge'), undefined);
    assert.equal(parseEffort(null), undefined);
  });
});
