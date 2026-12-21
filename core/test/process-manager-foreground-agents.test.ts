import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { ProcessManager } from '../src/process-manager';

// A foreground `task` teammate blocks its parent's turn and is not a tracked background row, so the team
// orchestration (digest, tester, watchdogs) and send_message could not see it: it looked absent while it ran and
// unreachable-by-silence once it finished. The manager now keeps a small registry of foreground agents: running with a
// start time and last activity, then finished (kept, bounded) so a message to it can be refused honestly.
const dirs: string[] = [];
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });
function newPm(): ProcessManager {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-pm-fg-'));
  dirs.push(d);
  return new ProcessManager(d);
}

describe('ProcessManager foreground agents', () => {
  it('lists a running foreground agent with its label, start and last activity', () => {
    const pm = newPm();
    const t0 = Date.now();
    pm.registerForegroundAbort('agent-1', () => {}, { label: 'reviewer' });
    const [a] = pm.listForegroundAgents();
    assert.equal(a!.taskId, 'agent-1');
    assert.equal(a!.label, 'reviewer');
    assert.equal(a!.state, 'running');
    assert.ok(a!.startTime >= t0 && a!.lastActivity >= a!.startTime);
    assert.equal(pm.getForegroundAgent('agent-1')?.state, 'running');
    assert.equal(pm.getForegroundAgent('nope'), undefined);
  });

  it('noteForegroundActivity moves lastActivity forward; an unknown id is a no-op', async () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-1', () => {});
    const before = pm.getForegroundAgent('agent-1')!.lastActivity;
    await new Promise((r) => setTimeout(r, 15));
    pm.noteForegroundActivity('agent-1');
    assert.ok(pm.getForegroundAgent('agent-1')!.lastActivity > before);
    assert.doesNotThrow(() => pm.noteForegroundActivity('ghost'));
  });

  it('finishing keeps a finished record that is no longer running, and is idempotent', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-1', () => {});
    pm.finishForegroundAgent('agent-1');
    pm.finishForegroundAgent('agent-1');
    assert.equal(pm.getForegroundAgent('agent-1')?.state, 'finished');
    assert.equal(pm.hasForegroundAbort('agent-1'), false);
    pm.noteForegroundActivity('agent-1');
    assert.equal(pm.getForegroundAgent('agent-1')?.state, 'finished', 'activity does not revive a finished agent');
    assert.doesNotThrow(() => pm.finishForegroundAgent('ghost'));
  });

  it('a resumed agent reuses its id and is running again', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-1', () => {}, { label: 'reviewer' });
    pm.finishForegroundAgent('agent-1');
    pm.registerForegroundAbort('agent-1', () => {}, { label: 'reviewer' });
    assert.equal(pm.getForegroundAgent('agent-1')?.state, 'running');
    assert.equal(pm.listForegroundAgents().length, 1);
  });

  it('promotion to the background drops the foreground record so the agent is not counted twice', () => {
    const pm = newPm();
    pm.registerForegroundAbort('agent-1', () => {});
    pm.promoteForegroundAgent('agent-1');
    assert.equal(pm.getForegroundAgent('agent-1'), undefined);
    assert.equal(pm.hasForegroundAbort('agent-1'), false);
    pm.finishForegroundAgent('agent-1');
    assert.equal(pm.getForegroundAgent('agent-1'), undefined, 'finishing after promotion does not resurrect it');
  });

  it('keeps only the most recent finished records', () => {
    const pm = newPm();
    for (let i = 0; i < 260; i++) {
      pm.registerForegroundAbort(`a${i}`, () => {});
      pm.finishForegroundAgent(`a${i}`);
    }
    const ids = pm.listForegroundAgents().map((a) => a.taskId);
    assert.ok(ids.length <= 200);
    assert.ok(ids.includes('a259') && !ids.includes('a0'));
  });

  it('a stopped foreground agent is finished, and cleanup forgets them all', () => {
    const pm = newPm();
    let aborted = 0;
    pm.registerForegroundAbort('agent-1', () => { aborted++; });
    assert.equal(pm.abortForeground('agent-1'), true);
    assert.equal(aborted, 1);
    assert.equal(pm.getForegroundAgent('agent-1')?.state, 'finished');
    pm.registerForegroundAbort('agent-2', () => {});
    pm.cleanup();
    assert.deepEqual(pm.listForegroundAgents(), []);
  });
});
