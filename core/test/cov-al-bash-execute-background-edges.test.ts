// bash background spawn through a fake process manager: nothing is executed.
import { it } from 'node:test';
import assert from 'node:assert/strict';
import { bashTool } from '../src/tools/bash';
import type { ToolContext } from '../src/types';

it('background spawn without a signal or a known pid, in file mode', async () => {
  const spawned: Array<Record<string, unknown>> = [];
  const processManager = {
    spawn: (_cmd: string, opts: Record<string, unknown>) => { spawned.push(opts); return 'task-1'; },
    get: () => undefined,
  };
  const saved = process.env.AMI_BASH_OUTPUT_FILE_MODE;
  process.env.AMI_BASH_OUTPUT_FILE_MODE = '1';
  try {
    const r = await bashTool.execute({ command: 'true', run_in_background: true }, { cwd: process.cwd(), processManager } as unknown as ToolContext);
    assert.match(r.output, /PID: unknown/);
    assert.equal(spawned.length, 1);
    assert.equal('signal' in spawned[0], false);
    assert.equal(spawned[0].fileMode, true);
  } finally {
    if (saved === undefined) delete process.env.AMI_BASH_OUTPUT_FILE_MODE; else process.env.AMI_BASH_OUTPUT_FILE_MODE = saved;
  }
});
