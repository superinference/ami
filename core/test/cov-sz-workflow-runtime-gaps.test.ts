import { test } from 'node:test';
import assert from 'node:assert/strict';
import { executeWorkflow, WorkflowRuntime } from '../src/tools/workflow-runtime.ts';
import { parseWorkflowMeta } from '../src/tools/workflow-runtime-validate-structured-output.ts';

test('a nested workflow that throws still charges its agents and logs to the parent', async () => {
  const handler = async () => 'x';
  const resolver = () => `export const meta = { name: 'c', description: 'd' }\nawait agent('x');\nlog('child ran');\nthrow new Error('child failed');`;
  const body = `export const meta = { name: 'p', description: 'd' }\ntry { await workflow('child'); } catch { }\nreturn 'ok';`;
  const res = await executeWorkflow(body, handler, { workflowResolver: resolver });
  assert.equal(res.result, 'ok');
  assert.equal(res.agentCount, 1);
  assert.ok(res.logs.includes('child ran'));
});

test('skipAgent emits agent-skipped and the agent settles as null', async () => {
  let rt!: WorkflowRuntime;
  const skipped: unknown[] = [];
  rt = new WorkflowRuntime({
    agentHandler: async (_p, _o, id) => { setImmediate(() => rt.skipAgent(id!)); return new Promise(() => {}); },
  });
  rt.on('agent-skipped', (e) => skipped.push(e));
  const ctx = rt.createContext(undefined);
  assert.equal(await ctx.agent('hang', { label: 'L' }), null);
  assert.equal(skipped.length, 1);
});

test('parseWorkflowMeta rejects a non-data meta literal', () => {
  assert.equal(parseWorkflowMeta(`export const meta = { name: foo() }`), null);
  assert.equal(parseWorkflowMeta(`export const meta = { name: 'n', description: 'd' }`)?.name, 'n');
});
