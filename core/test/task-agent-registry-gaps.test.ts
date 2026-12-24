import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  agentNameRegistry, agentSessionRegistry, agentCwdRegistry, rehydrateAgentRegistry, pruneDeadBackgroundAgent,
  resetAgentRegistry,
} from '../src/tools/task-agent-registry';
import { agentRegistryPath } from '../src/tools/task-link-child-abort-to-parent';

afterEach(() => resetAgentRegistry());

describe('task-agent-registry edge paths', () => {
  it('rehydrates a partial registry file that lacks cwds and meta', () => {
    const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'agreg-'));
    try {
      const file = agentRegistryPath(cwd);
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, JSON.stringify({ names: { a: 't1' }, sessions: { t1: 's1' } }));
      rehydrateAgentRegistry(cwd);
      assert.equal(agentNameRegistry.get('a'), 't1');
      assert.equal(agentSessionRegistry.get('t1'), 's1');
      assert.equal(agentCwdRegistry.size, 0);
    } finally {
      fs.rmSync(cwd, { recursive: true, force: true });
    }
  });

  it('pruneDeadBackgroundAgent survives throwing cleanup hooks', () => {
    const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'agreg-'));
    try {
      agentNameRegistry.set('bob', 't2');
      agentSessionRegistry.set('t2', 's2');
      pruneDeadBackgroundAgent({
        context: { cwd, processManager: { updateEntry: () => { throw new Error('pm'); } } } as never,
        taskId: 't2', agentName: 'bob', effectiveCwd: cwd,
        unlinkParentAbort: () => { throw new Error('unlink'); },
      } as never);
      assert.equal(agentNameRegistry.has('bob'), false);
      assert.equal(agentSessionRegistry.has('t2'), false);
    } finally {
      fs.rmSync(cwd, { recursive: true, force: true });
    }
  });
});
