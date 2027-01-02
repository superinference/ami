import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import { ProcessManager } from '../src/process-manager';

const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-nested-pm-'));
after(() => fs.rmSync(dir, { recursive: true, force: true }));

/** A lead, its agent's manager and that agent's own agent's manager. */
function tree() {
  const [lead, child, grandchild] = [new ProcessManager(dir), new ProcessManager(dir), new ProcessManager(dir)];
  lead.adoptAgentsOf(child);
  child.adoptAgentsOf(grandchild);
  return { lead, child, grandchild };
}

const aborted: string[] = [];
const foreground = (pm: ProcessManager, id: string) => pm.registerForegroundAbort(id, () => aborted.push(id), { name: id, label: id });
function background(pm: ProcessManager, id: string, stop = () => {}): void {
  const outputPath = path.join(dir, `${id}.output`);
  fs.writeFileSync(outputPath, `${id} said this\n`);
  pm.registerAgent(id, { command: `[agent] ${id}`, description: id, outputPath, abortFn: stop, abortSignal: new AbortController().signal, agentName: id } as never);
}
const names = (pm: ProcessManager) => pm.listAgents().map((a) => a.name).sort();

describe('agents started by agents, as the lead sees them', () => {
  it('lists every depth, foreground and background, and counts them', () => {
    const { lead, child, grandchild } = tree();
    foreground(lead, 'one');
    foreground(child, 'two');
    background(grandchild, 'three');
    assert.deepEqual(names(lead), ['one', 'three', 'two']);
    assert.deepEqual(names(child), ['three', 'two'], 'never what is above it');
    assert.equal(lead.summarizeActivity().running.length, 3);
  });

  it('reads one by id: its view, its entry and its output', () => {
    const { lead, grandchild } = tree();
    background(grandchild, 'deep');
    assert.equal(lead.getAgent('deep')?.name, 'deep');
    assert.equal(lead.get('deep')?.taskId, 'deep');
    assert.match(lead.getOutput('deep')!.output, /deep said this/);
    assert.equal(lead.getAgent('nobody'), undefined);
    assert.equal(lead.get('nobody'), null);
    assert.equal(lead.getOutput('nobody'), null);
  });

  it('stops a nested foreground agent, and only that one', () => {
    const { lead, child, grandchild } = tree();
    foreground(child, 'stop-me');
    foreground(grandchild, 'leave-me');
    aborted.length = 0;
    assert.equal(lead.hasForegroundAbort('stop-me'), true);
    assert.equal(lead.abortForeground('stop-me'), true);
    assert.deepEqual(aborted, ['stop-me']);
    assert.equal(lead.getAgent('stop-me')?.status, 'killed');
    assert.equal(lead.getAgent('leave-me')?.status, 'running');
    assert.equal(lead.abortForeground('nobody'), false);
    assert.equal(lead.hasForegroundAbort('nobody'), false);
  });

  it('interrupts and kills a nested background agent', () => {
    const { lead, grandchild } = tree();
    let stops = 0;
    background(grandchild, 'busy', () => { stops++; });
    assert.equal(lead.interruptAgentTurn('busy'), true);
    assert.equal(lead.kill('busy'), true);
    assert.equal(lead.getAgent('busy')?.status, 'killed');
    assert.ok(stops >= 1);
    assert.equal(lead.kill('nobody'), false);
    assert.equal(lead.interruptAgentTurn('nobody'), false);
  });

  it('keeps what finished, and drops what did not, after the agent in between ends', () => {
    const { lead, child, grandchild } = tree();
    foreground(child, 'done');
    child.finishForegroundAgent('done');
    foreground(child, 'cut-short');
    foreground(grandchild, 'deeper');
    grandchild.finishForegroundAgent('deeper');
    background(child, 'behind');
    grandchild.cleanup();
    child.cleanup();
    assert.deepEqual(names(lead), ['behind', 'deeper', 'done']);
    assert.equal(lead.getAgent('behind')?.status, 'killed', 'an ending agent stops its background agents');
    assert.equal(lead.getAgent('done')?.status, 'completed');
  });

  it('still forgets its own foreground agents when nothing lists them', () => {
    const alone = new ProcessManager(dir);
    foreground(alone, 'gone');
    alone.finishForegroundAgent('gone');
    alone.cleanup();
    assert.deepEqual(names(alone), []);
  });
});
