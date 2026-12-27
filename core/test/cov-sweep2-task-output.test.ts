import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { taskOutputTool } from '../src/tools/task-output';
import type { ToolContext } from '../src/types';

function ctxWith(pm: Record<string, unknown>): ToolContext {
  return { cwd: '/tmp', abortSignal: new AbortController().signal, onStatus: () => {}, processManager: pm } as unknown as ToolContext;
}

describe('task_output remaining arms', () => {
  it('names a named task without a kind as "task <name>" while waiting', async () => {
    let calls = 0;
    const status: string[] = [];
    const ctx = ctxWith({
      displayName: () => 'builder',
      getOutput: () => (++calls < 2
        ? { status: 'running', exitCode: null, elapsedMs: 1000, output: '' }
        : { status: 'completed', exitCode: 0, elapsedMs: 2000, output: 'ok\n' }),
    });
    (ctx as unknown as { onStatus: (s: string) => void }).onStatus = (s) => status.push(s);
    await taskOutputTool.execute!({ task_id: 'bg-9', wait: true, timeout_ms: 5000 }, ctx);
    assert.match(status[0], /^waiting for task builder /);
  });

  it('reports "no new output matching filter" on an empty filtered incremental read', async () => {
    const ctx = ctxWith({
      getOutput: () => ({ status: 'completed', exitCode: 0, elapsedMs: 1, output: 'abc\n' }),
      getOutputTail: () => ({ output: 'nothing here\n', offset: 20 }),
    });
    const r = await taskOutputTool.execute!({ task_id: 'bg-1', wait: false, since_offset: 5, filter: 'zzz' }, ctx);
    assert.match(r.output, /Next offset: 20/);
    assert.match(r.output, /\(no new output matching filter\)/);
  });

  it('shows the truncation note without a log path when the manager has no get()', async () => {
    const ctx = ctxWith({
      getOutput: () => ({ status: 'completed', exitCode: 0, elapsedMs: 1, output: 'tail line\n' }),
      getOutputSize: () => 5000,
    });
    const r = await taskOutputTool.execute!({ task_id: 'bg-1', wait: false }, ctx);
    assert.match(r.output, /Showing 1 lines .* earlier output omitted\.$/m);
    assert.doesNotMatch(r.output, /for the full log/);
  });

  it('reads all stderr lines when tail is 0', async () => {
    const seen: number[] = [];
    const ctx = ctxWith({
      getOutput: () => ({ status: 'completed', exitCode: 0, elapsedMs: 1, output: 'out\n' }),
      getStderr: (_id: string, n: number) => { seen.push(n); return 'warn\n'; },
    });
    const r = await taskOutputTool.execute!({ task_id: 'bg-1', wait: false, tail: 0 }, ctx);
    assert.deepEqual(seen, [0]);
    assert.match(r.output, /--- stderr ---\nwarn/);
  });
});
