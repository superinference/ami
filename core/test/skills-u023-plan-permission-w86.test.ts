// U023-w86 — two additive parity gaps on the core skills building blocks:
//
//  * `plan` agent/skill permission mode (parity with the reference's `plan` agent
//    permission mode): AGENT_PERMISSION_MODES + the AgentDefinition/SkillDefinition
//    `permissionMode` type must accept `'plan'` so an agent/skill frontmatter
//    declaring the read-only plan stance validates instead of warning. The engine's
//    PERMISSION_MODES already accepts `plan` and task.ts's PERMISSION_MODE_RANK ranks
//    it below `ask`, so a plan sub-agent reads/searches but is denied mutations.
//
//  * resolveSkillPrompt GRACEFUL DEGRADATION (parity with the reference's bundled
//    claude-api skill, whose dynamic prompt builder wraps its project-environment
//    detection in a try/catch and falls back to the static reference on failure): a
//    getPromptForCommand builder that THROWS must degrade to the skill's static
//    content rather than rejecting the content path.

import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { AGENT_PERMISSION_MODES, type AgentDefinition, type SkillDefinition } from '../src/skills';

describe('U023-w86 — plan permission mode', () => {
  it('AGENT_PERMISSION_MODES includes the read-only plan mode', () => {
    assert.deepEqual([...AGENT_PERMISSION_MODES], ['auto-allow', 'ask', 'deny-all', 'plan']);
  });

      });

