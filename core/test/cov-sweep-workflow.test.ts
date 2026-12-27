/**
 * workflow tool edge arms: agentType lookup with no agents, deny-only scopes,
 * non-Error throws from a sub-engine / script, empty text deltas, usage
 * events without stats, and run-id / resume-key affordances on the
 * background path.
 */
import { test, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { workflowTool } from '../src/tools/workflow.ts';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sweep-wf-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const mk = () => fs.mkdtempSync(path.join(root, 'c-'));

function pmFake() {
  const completions: any[] = [];
  const updates: any[] = [];
  const pm: any = {
    flowManager: { createFlow: () => 'f1', addAgent: () => true },
    registerAgent() {}, updateEntry(_id: string, u: any) { updates.push(u); }, emitCompletion(p: any) { completions.push(p); },
    runningAgentCount: () => 0,
  };
  return { pm, completions, updates };
}

type Ev = Record<string, unknown>;
function factory(events: Ev[], opts: { throwValue?: unknown; seen?: any[] } = {}) {
  return (config: any) => {
    opts.seen?.push(config);
    return {
      async *submit() {
        for (const e of events) yield e;
        if ('throwValue' in opts) throw opts.throwValue;
      },
      shutdown() {},
    };
  };
}

const ctx = (cwd: string, extra: Record<string, unknown>) => ({
  cwd, abortSignal: new AbortController().signal, _providerConfig: { provider: 'test' }, ...extra,
}) as any;

const meta = `export const meta = { name: 'w', description: 'd' }\n`;

async function waitFor(pred: () => boolean): Promise<void> {
  const t = Date.now();
  while (!pred()) { if (Date.now() - t > 5000) throw new Error('timeout'); await new Promise((r) => setTimeout(r, 5)); }
}

test('an unknown agentType with no registered agents lists (none)', async () => {
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p', { agentType: 'ghost' })`, run_in_background: false },
    ctx(mk(), { _engineFactory: factory([]), _skillManager: { getAgent: () => undefined, listAgents: () => [] } }),
  );
  assert.match(r.output, /Available agents: \(none\)/);
});

test('an agentType with only a deny list narrows the tool set', async () => {
  const seen: any[] = [];
  const def = { name: 'rev', systemPrompt: 'sp', tools: [], disallowedTools: ['bash'] };
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p', { agentType: 'rev', disallowedTools: ['grep'] })`, run_in_background: false },
    ctx(mk(), { _engineFactory: factory([{ type: 'text_delta', text: 'ok' }], { seen }), _skillManager: { getAgent: () => def, listAgents: () => [def] } }),
  );
  assert.equal(r.isError, false);
  const names = seen[0].tools.map((t: any) => t.name);
  assert.ok(!names.includes('bash') && !names.includes('grep'));
  assert.ok(names.length > 0);
});

test('a sub-engine throwing a non-Error marks the agent failed with its string form', async () => {
  const { pm, updates } = pmFake();
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p')`, run_in_background: false },
    ctx(mk(), {
      processManager: pm,
      _engineFactory: factory([
        { type: 'text_delta', text: '' },
        { type: 'tool_use_start', toolName: 'bash', input: { command: 'ls -la' } },
        { type: 'usage_update' },
      ], { throwValue: 'plain-string-failure' }),
    }),
  );
  // The runtime settles a failed agent; the workflow itself still completes.
  assert.match(r.output, /Workflow 'w' completed\./);
  assert.ok(updates.some(u => u.progressSummary === 'bash: ls -la'));
  assert.ok(updates.some(u => u.status === 'failed' && u.error === 'plain-string-failure'));
});

test('a foreground script throwing a non-Error with a resume key reports both', async () => {
  const r = await workflowTool.execute!(
    { script: meta + `throw 'raw-throw'`, run_in_background: false, resumeKey: 'rk' },
    ctx(mk(), { _engineFactory: factory([]) }),
  );
  assert.equal(r.isError, true);
  assert.match(r.output, /Error executing workflow: raw-throw\nRe-run with resumeKey 'rk'/);
});

test('a background run with a run id advertises the id and resume hint, and records a non-Error failure', async () => {
  const { pm, completions } = pmFake();
  const cwd = mk();
  const r = await workflowTool.execute!(
    { script: meta + `throw 'bg-raw'`, runId: 'run-sweep' },
    ctx(cwd, { processManager: pm, _engineFactory: factory([]) }),
  );
  assert.match(r.output, /Run id: run-sweep\nRe-run with resumeFromRunId 'run-sweep'/);
  await waitFor(() => completions.length > 0);
  assert.equal(completions[0].status, 'failed');
  const out = fs.readFileSync(completions[0].outputPath, 'utf-8');
  assert.match(out, /Error executing workflow: bg-raw\nRe-run with resumeFromRunId/);
});

test('a per-call deny list with no agentType narrows the full tool set', async () => {
  const seen: any[] = [];
  const r = await workflowTool.execute!(
    { script: meta + `return await agent('p', { disallowedTools: ['grep'] })`, run_in_background: false },
    ctx(mk(), { _engineFactory: factory([{ type: 'text_delta', text: 'ok' }], { seen }) }),
  );
  assert.equal(r.isError, false);
  const names = seen[0].tools.map((t: any) => t.name);
  assert.ok(!names.includes('grep'));
  assert.ok(names.includes('bash'));
});
