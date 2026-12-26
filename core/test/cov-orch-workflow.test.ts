import { test, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { workflowTool } from '../src/tools/workflow';
import { projectStateDir } from '../src/reference-journal';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-orch-wf-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

function pmFake() {
  const completions: Array<{ status: string }> = [];
  const updates: Array<Record<string, unknown>> = [];
  const pm = {
    flowManager: { createFlow: () => 'f1', addAgent: () => true },
    registerAgent() {},
    updateEntry(_id: string, patch: Record<string, unknown>) { updates.push(patch); },
    emitCompletion(p: { status: string }) { completions.push(p); },
    runningAgentCount: () => 0,
  };
  return { pm, completions, updates };
}

async function waitFor(pred: () => boolean): Promise<void> {
  const t = Date.now();
  while (!pred()) {
    if (Date.now() - t > 5000) throw new Error('timeout');
    await new Promise((r) => setTimeout(r, 5));
  }
}

const script = `export const meta = { name: 'w', description: 'd' }\nreturn await agent('s', { label: 'S' })`;

test('a workflow completes when its tasks directory cannot be created or written', async () => {
  const cwd = fs.mkdtempSync(path.join(root, 'c-'));
  const tasksDir = projectStateDir(cwd, 'tasks');
  fs.mkdirSync(path.dirname(tasksDir), { recursive: true });
  // A regular file where the tasks directory belongs: mkdir and every output write fail.
  fs.writeFileSync(tasksDir, 'not a directory');
  try {
    const { pm, completions, updates } = pmFake();
    const ac = new AbortController();
    const removeMock = mock.method(ac.signal, 'removeEventListener', () => { throw new Error('detached signal'); });
    const r = await workflowTool.execute!(
      { script },
      {
        cwd,
        abortSignal: ac.signal,
        processManager: pm,
        _providerConfig: { provider: 'test' },
        _engineFactory: () => ({
          async *submit() { yield { type: 'text_delta', text: 'agent result' }; },
          shutdown() {},
        }),
      } as never,
    );
    assert.match(r.output, /started in the background/);
    await waitFor(() => completions.length > 0);
    assert.equal(completions[0].status, 'completed');
    assert.ok(updates.some((u) => u.status === 'completed'), 'the agent entry reaches its terminal state');
    assert.ok(removeMock.mock.callCount() >= 1, 'the parent-abort link is undone at the end of the run');
    assert.equal(fs.statSync(tasksDir).isFile(), true);
  } finally {
    fs.rmSync(path.dirname(tasksDir), { recursive: true, force: true });
  }
});
