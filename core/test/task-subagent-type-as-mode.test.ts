import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { BUILT_IN_SPAWN_MODES, subagentTypeAsMode } from '../src/tools/task-link-child-abort-to-parent';
import { taskTool } from '../src/tools/task';

const none = () => false;

describe('subagentTypeAsMode: a built-in mode named as subagent_type', () => {
  it('becomes the mode when no agent has that name and no mode was given', () => {
    for (const m of BUILT_IN_SPAWN_MODES) {
      assert.deepEqual(subagentTypeAsMode(undefined, m, none), { mode: m, subagentType: undefined });
      assert.deepEqual(subagentTypeAsMode('  ', m, none), { mode: m, subagentType: undefined });
    }
  });

  it('leaves an agent defined under a mode name alone', () => {
    assert.deepEqual(subagentTypeAsMode(undefined, 'general', (n) => n === 'general'), { mode: undefined, subagentType: 'general' });
  });

  it('leaves it alone when a mode was given, or when it is not a mode name', () => {
    assert.deepEqual(subagentTypeAsMode('explore', 'general', none), { mode: 'explore', subagentType: 'general' });
    assert.deepEqual(subagentTypeAsMode(undefined, 'general-purpose', none), { mode: undefined, subagentType: 'general-purpose' });
    assert.deepEqual(subagentTypeAsMode(undefined, undefined, none), { mode: undefined, subagentType: undefined });
  });

  it("is the task tool's mode enum", () => {
    const schema = taskTool.inputSchema as unknown as { properties: { mode: { enum: string[] } } };
    assert.deepEqual(schema.properties.mode.enum, [...BUILT_IN_SPAWN_MODES]);
  });
});
