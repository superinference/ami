/**
 * task_kill against a process manager that offers only the basic operations:
 * every optional capability must be reported as unsupported, never assumed.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { taskKillTool } from '../src/tools/task-kill';
import type { ToolContext } from '../src/types';

type Task = { status: string; command?: string; description?: string; pid?: number; exitCode?: number | null };

function ctx(task: Task | undefined, extra: Record<string, unknown> = {}): ToolContext {
  const processManager = {
    get: () => task,
    kill: () => true,
    ...extra,
  };
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, processManager } as unknown as ToolContext;
}

describe('task_kill with a minimal process manager', () => {
  it('prunes nothing when bulk pruning is unavailable', async () => {
    const r = await taskKillTool.execute({ prune_idle: true }, ctx(undefined));
    assert.match(r.output, /No idle agents to prune/);
    assert.equal(r.metadata?.prunedCount, 0);
  });

  for (const mode of ['interrupt', 'graceful', 'retry', 'skip'] as const) {
    it(`refuses ${mode} when the task kind is unknown`, async () => {
      const r = await taskKillTool.execute({ task_id: 't1', [mode]: true }, ctx({ status: 'running' }));
      assert.equal(r.isError, true);
      assert.match(r.output, /unknown\/running/);
      assert.match(String(r.metadata?.reason), /unsupported/);
      assert.equal(r.metadata?.kind, undefined);
    });

    it(`refuses ${mode} when the manager knows the task is an agent but cannot do it`, async () => {
      const r = await taskKillTool.execute(
        { task_id: 't1', [mode]: true },
        ctx({ status: 'running', description: 'review the diff' }, { taskKind: () => 'agent' }),
      );
      assert.equal(r.isError, true);
      assert.equal(r.metadata?.reason, mode === 'retry' || mode === 'skip' ? `${mode}_unsupported` : 'kill_failed');
    });
  }

  for (const [mode, capability] of [['interrupt', 'interruptAgentTurn'], ['graceful', 'requestShutdown'], ['retry', 'retryAgentTask'], ['skip', 'skipAgentTask']] as const) {
    for (const [name, task, expected] of [
      ['its description', { status: 'running', description: 'review the diff' }, 'review the diff'],
      ['nothing at all', { status: 'running' }, undefined],
    ] as const) {
      it(`${mode} reports a task that has ${name}`, async () => {
        const r = await taskKillTool.execute(
          { task_id: 't1', [mode]: true },
          ctx({ ...task }, { taskKind: () => 'agent', [capability]: () => true }),
        );
        assert.notEqual(r.isError, true, r.output);
        assert.equal(r.metadata?.command, expected);
      });
    }
  }
});
