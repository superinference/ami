import { describe, it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { runReplCode } from '../src/tools/repl-tool';
import { ToolConfirmationService } from '../src/tool-confirmation';
import { lspTool, _lspToolHooks } from '../src/tools/lsp';
import { taskTrackerTool, resetTaskState, getTaskState } from '../src/tools/task-tracker';

afterEach(() => mock.restoreAll());
const context = (cwd: string) => ({ cwd, abortSignal: new AbortController().signal }) as never;

describe('script runner values', () => {
  it('prints values JSON cannot represent and allows tool calls without arguments', async () => {
    const result = await runReplCode('console.log(undefined, () => 1, "s"); await file_read().catch(() => {});', context(process.cwd()), 20_000);
    assert.match(result.output, /undefined \(\) => 1 s/, result.output);
  });
});

describe('stored approvals', () => {
  it('only applies an exact-parameter approval to those parameters', () => {
    const service = new ToolConfirmationService();
    service.approve('bash', { command: 'ls' }, 'once');
    assert.equal(service.isApproved('bash', null), false);
    assert.equal(service.isApproved('bash', { command: 'rm x' }), false);
    assert.equal(service.isApproved('file_read', { command: 'ls' }), false);
    assert.equal(service.isApproved('bash', { command: 'ls' }), true);
  });
});

describe('language server results of the wrong shape', () => {
  const run = async (operation: string, answer: unknown) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-lspshape-'));
    try {
      fs.writeFileSync(path.join(dir, 'a.ts'), 'export const x = 1;\n');
      mock.method(_lspToolHooks, 'getLSPClient', () => new Proxy({}, {
        get: (_t, name) => (name === 'isConnected' || name === 'hasServerFor' ? () => true : name === 'then' ? undefined : async () => answer),
      }) as never);
      return await lspTool.execute({ operation, file_path: path.join(dir, 'a.ts'), line: 1, character: 14 }, context(dir));
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  };

  it('treats non-lists as no results and names the implementation lookup', async () => {
    assert.match((await run('findReferences', 'nonsense')).output, /^No references found/);
    assert.match((await run('incomingCalls', 'nonsense')).output, /^No call hierarchy item found/);
    const found = await run('goToImplementation', { uri: 'file:///a.ts', range: { start: { line: 0, character: 0 }, end: { line: 0, character: 1 } } });
    assert.match(found.output, /^Found 1 implementation:/);
  });
});

describe('internal tasks', () => {
  it('does not count hidden bookkeeping tasks toward the verification reminder', async () => {
    resetTaskState();
    try {
      for (const subject of ['a', 'b', 'c']) await taskTrackerTool.execute({ action: 'create', subject, description: 'd' }, context(process.cwd()));
      getTaskState().get(3)!.metadata = { _internal: true };
      let last = '';
      for (const id of ['1', '2', '3']) last = (await taskTrackerTool.execute({ action: 'update', task_id: id, status: 'completed' }, context(process.cwd()))).output;
      assert.doesNotMatch(last, /none covers verification/);
    } finally { resetTaskState(); }
  });
});
