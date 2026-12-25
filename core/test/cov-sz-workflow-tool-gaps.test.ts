import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { workflowTool } from '../src/tools/workflow.ts';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'sz-wf-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const mk = () => fs.mkdtempSync(path.join(root, 'c-'));

function pmFake() {
  const completions: any[] = [];
  const pm: any = {
    flowManager: { createFlow: () => 'f1', addAgent: () => true },
    registerAgent() {}, updateEntry() {}, emitCompletion(p: any) { completions.push(p); },
    runningAgentCount: () => 0,
  };
  return { pm, completions };
}
const hanging = () => (config: any) => ({
  // eslint-disable-next-line require-yield
  async *submit() {
    await new Promise<void>((_r, rej) => {
      const sig: AbortSignal | undefined = config?.abortController?.signal;
      if (sig?.aborted) return rej(new Error('aborted'));
      sig?.addEventListener('abort', () => rej(new Error('aborted')), { once: true });
    });
  },
  shutdown() {},
});
const ctx = (cwd: string, pm: any, signal: AbortSignal) => ({
  cwd, abortSignal: signal, processManager: pm, _providerConfig: { provider: 'test' }, _engineFactory: hanging(),
}) as any;
async function waitFor(pred: () => boolean): Promise<void> {
  const t = Date.now();
  while (!pred()) { if (Date.now() - t > 5000) throw new Error('timeout'); await new Promise((r) => setTimeout(r, 5)); }
}
const script = `export const meta = { name: 'w', description: 'd' }\nreturn await agent('s', { label: 'S' })`;

test('aborting the parent turn kills a background workflow', async () => {
  const { pm, completions } = pmFake();
  const ac = new AbortController();
  const r = await workflowTool.execute!({ script }, ctx(mk(), pm, ac.signal));
  assert.match(r.output, /started in the background/);
  ac.abort();
  await waitFor(() => completions.length > 0);
  assert.equal(completions[0].status, 'killed');
});

test('an already-aborted parent kills the background run at once', async () => {
  const { pm, completions } = pmFake();
  const ac = new AbortController(); ac.abort();
  await workflowTool.execute!({ script }, ctx(mk(), pm, ac.signal));
  await waitFor(() => completions.length > 0);
  assert.equal(completions[0].status, 'killed');
});

test('an unreadable scriptPath or named workflow is a clean error', async () => {
  const cwd = mk();
  const dirAsScript = path.join(cwd, 'dir.js');
  fs.mkdirSync(dirAsScript);
  const r1 = await workflowTool.execute!({ scriptPath: dirAsScript }, ctx(cwd, null, new AbortController().signal));
  assert.equal(r1.isError, true);
  assert.match(r1.output, /cannot read workflow script/);
  fs.mkdirSync(path.join(cwd, '.ami', 'workflows', 'named.js'), { recursive: true });
  const r2 = await workflowTool.execute!({ name: 'named' }, ctx(cwd, null, new AbortController().signal));
  assert.equal(r2.isError, true);
  assert.match(r2.output, /cannot read workflow script/);
});
