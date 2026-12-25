import { test, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { taskTool, resetAgentRegistry } from '../src/tools/task.ts';
import { ProcessManager } from '../src/process-manager.ts';
import type { ToolContext } from '../src/types.ts';

let tmpData: string; let tmpCwd: string; let prev: string | undefined;
before(() => {
  tmpData = fs.mkdtempSync(path.join(os.tmpdir(), 'sz-task-data-'));
  tmpCwd = fs.mkdtempSync(path.join(os.tmpdir(), 'sz-task-cwd-'));
  prev = process.env.SUPERINFERENCE_DATA_DIR;
  process.env.SUPERINFERENCE_DATA_DIR = tmpData;
  resetAgentRegistry();
});
after(() => {
  if (prev === undefined) delete process.env.SUPERINFERENCE_DATA_DIR; else process.env.SUPERINFERENCE_DATA_DIR = prev;
  fs.rmSync(tmpData, { recursive: true, force: true });
  fs.rmSync(tmpCwd, { recursive: true, force: true });
});

test('a graceful shutdown request stops a background agent after the current turn', async () => {
  const pm = new ProcessManager(tmpData);
  let release!: () => void;
  const gate = new Promise<void>((r) => { release = r; });
  let secondTurnStarted = false;
  async function* submit() {
    await gate;
    yield { type: 'text_delta', text: 'first turn' } as never;
    yield { type: 'turn_complete', stats: { totalTokens: 5 } } as never;
    secondTurnStarted = true;
    yield { type: 'text_delta', text: 'SECOND-TURN' } as never;
    yield { type: 'turn_complete' } as never;
  }
  const r = await taskTool.execute({ prompt: 'p', description: 'd', run_in_background: true }, {
    cwd: tmpCwd,
    abortSignal: new AbortController().signal,
    processManager: pm,
    _providerConfig: { baseUrl: 'http://127.0.0.1:9', apiKey: 'k', model: 'test-model' },
    _engineFactory: () => ({ submit, shutdown() {} }),
  } as unknown as ToolContext);
  assert.ok(!r.isError, r.output);
  const id = /Agent started in the background: (\S+)/.exec(r.output)?.[1] as string;
  assert.ok(id, r.output);
  assert.equal(pm.requestShutdown(id), true);
  release();
  const t0 = Date.now();
  while (pm.get(id)?.status === 'running' && Date.now() - t0 < 5000) await new Promise((res) => setTimeout(res, 10));
  const out = fs.readFileSync(pm.get(id)!.outputPath!, 'utf-8');
  assert.match(out, /graceful shutdown requested/);
  assert.doesNotMatch(out, /SECOND-TURN/);
  assert.equal(secondTurnStarted, false);
});
