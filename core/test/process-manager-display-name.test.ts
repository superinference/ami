/**
 * One name per task across every surface: an agent by its name, a workflow run by the workflow's name, a shell command
 * by its description. The note the model gets when the user stops agents names them the same way.
 *
 * Run: node --import ../../scripts/test-stdout-guard.mjs --import tsx --import ./test/preload-catalog.ts --test test/process-manager-display-name.test.ts
 */
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { ProcessManager } from '../src/process-manager';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'pm-name-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));

describe('ProcessManager.displayName', () => {
  it('names an agent, a workflow run and an unknown task', () => {
    const pm = new ProcessManager(dir, 's1');
    pm.registerAgent('agent-aaaa000000000001', { command: '[agent] store', description: 'Write the JSON store', outputPath: path.join(dir, 'a.out'), abortFn: () => {}, agentName: 'store' } as never);
    pm.registerAgent('wf-1', { command: 'Workflow: audit', description: 'Workflow: audit', outputPath: path.join(dir, 'w.out'), abortFn: () => {}, kind: 'workflow' } as never);
    assert.equal(pm.displayName('agent-aaaa000000000001'), 'store');
    assert.equal(pm.displayName('wf-1'), 'audit');
    assert.equal(pm.displayName('nope'), undefined);
    pm.cleanup();
  });

  it('the stopped-by-the-user note names the agents, not "Agent: <name>"', () => {
    const pm = new ProcessManager(dir, 's2');
    pm.registerAgent('agent-bbbb000000000001', { command: '[agent] store', description: 'Write the JSON store', outputPath: path.join(dir, 'b.out'), abortFn: () => {}, agentName: 'store' } as never);
    const { notification } = pm.killAllAgents();
    assert.equal(notification, 'Agent "store" was stopped by the user.');
    pm.cleanup();
  });
});
