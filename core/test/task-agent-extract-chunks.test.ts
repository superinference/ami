import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import { AGENT_MODES, ALL_AGENT_DISALLOWED_TOOLS } from '../src/tools/task-agent-tool-allowlists';
import { filterToolsForAgent, setupIsolatedWorktree } from '../src/tools/task-agent-spawn-guards';

const toolsDir = path.join(path.dirname(fileURLToPath(import.meta.url)), '../src/tools');

describe('task.ts hand-extracted chunks', () => {
  it('exports mode policy from task-agent-tool-allowlists', () => {
    assert.ok(AGENT_MODES.explore.allow?.has('grep'));
    assert.ok(ALL_AGENT_DISALLOWED_TOOLS.has('task_kill'));
  });

  it('exports spawn guards from task-agent-spawn-guards', () => {
    assert.equal(typeof filterToolsForAgent, 'function');
    assert.equal(typeof setupIsolatedWorktree, 'function');
  });

  it('chunk headers mark provenance from task.ts', () => {
    for (const name of ['task-agent-tool-allowlists.ts', 'task-agent-spawn-guards.ts']) {
      const text = fs.readFileSync(path.join(toolsDir, name), 'utf8');
      assert.ok(text.startsWith('// Extracted from task.ts\n'));
    }
  });
});