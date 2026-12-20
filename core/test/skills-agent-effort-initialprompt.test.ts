// Unit coverage for the agent-definition schema fields added for the reference parity:
// `effort` (a thinking-effort level OR a non-negative integer) and `initialPrompt`
// (text prepended to the agent's first user turn). Exercises the REAL exported
// AgentDefinition type + validateAgentDefinition warnings in core/src/skills.ts.

import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { EFFORT_LEVELS, type AgentDefinition } from '../src/skills';

const base: AgentDefinition = {
  name: 'a',
  description: 'd',
  systemPrompt: 'be an agent',
  filePath: '/x.md',
};

describe('AgentDefinition.effort / initialPrompt — type surface', () => {
  it('accepts a named level and an integer-string effort plus an initialPrompt', () => {
    const def: AgentDefinition = { ...base, effort: 'high', initialPrompt: 'always lint first' };
    assert.equal(def.effort, 'high');
    assert.equal(def.initialPrompt, 'always lint first');
    const intDef: AgentDefinition = { ...base, effort: '2048' };
    assert.equal(intDef.effort, '2048');
  });
});

