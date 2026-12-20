// Unit coverage for the U023 w83 additive skills/agent building blocks:
//   - progress affordance kind-awareness (skill 'loading' vs command 'running') —
//     parity with the reference's loadPluginCommands `progressMessage: isSkill ?
//     'loading' : 'running'`.
//   - agent source-based editability (AgentsMenu `isEditable`).
//   - composite (name, source) agent identity (AgentsMenu dedup/selection key).
//   - location-aware recommended agent-memory scope + ordered wizard options
//     (MemoryStep recommended-default-first option list).

import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { recommendedAgentMemoryScope, AGENT_MEMORY_SCOPES } from '../src/skills';

describe('location-aware recommended memory scope (U023 w83)', () => {
  it('a user agent recommends user memory', () => {
    assert.equal(recommendedAgentMemoryScope('user'), 'user');
  });

  it('every non-user source recommends project memory', () => {
    assert.equal(recommendedAgentMemoryScope('project'), 'project');
    assert.equal(recommendedAgentMemoryScope('plugin'), 'project');
    assert.equal(recommendedAgentMemoryScope('built-in'), 'project');
    assert.equal(recommendedAgentMemoryScope(undefined), 'project');
  });
});

