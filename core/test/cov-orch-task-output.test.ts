import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { taskOutputTool } from '../src/tools/task-output';
import type { ToolContext } from '../src/types';

describe('task_output — task removed during a blocking wait', () => {
  it('reports that the task disappeared instead of returning stale output', async () => {
    let reads = 0;
    const pm = {
      getOutput: () => {
        reads++;
        return reads === 1 ? { status: 'running', elapsedMs: 0, output: 'partial', exitCode: null } : null;
      },
    };
    const r = await taskOutputTool.execute(
      { task_id: 'gone-1', wait: true, timeout_ms: 5000 },
      { cwd: process.cwd(), abortSignal: new AbortController().signal, processManager: pm } as unknown as ToolContext,
    );
    assert.equal(r.isError, true);
    assert.match(r.output, /background task "gone-1" disappeared while waiting/);
    assert.equal(reads, 2);
  });
});
