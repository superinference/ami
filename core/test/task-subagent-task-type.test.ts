import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

// A sub-agent is a helper the parent hands one job to; the parent owns the edits. Run detached, a
// sub-agent took the parent's bug-fix brief ("you edit the repo", "no task_complete before a
// file_edit"): asked to describe a chart, it answered that no edit was applicable.
describe('task tool: a sub-agent runs as a generic task', () => {
  let tmpDir: string;
  beforeEach(() => { resetAgentRegistry(); tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-subtype-')); });
  afterEach(() => fs.rmSync(tmpDir, { recursive: true, force: true }));

  for (const detachedMode of [true, false]) {
    it(`gives the sub-agent taskType generic (detached ${detachedMode})`, async () => {
      const seen: Array<Record<string, unknown>> = [];
      const ctx = {
        cwd: tmpDir,
        abortSignal: new AbortController().signal,
        detachedMode,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
        _engineFactory: (cfg: Record<string, unknown>) => {
          seen.push(cfg);
          return { submit: async function* () { yield { type: 'text_delta', text: 'Thursday, 89.' }; } };
        },
      } as unknown as ToolContext;
      const res = await taskTool.execute({ prompt: 'Describe chart.png', description: 'look' }, ctx);
      assert.ok(!res.isError, res.output);
      assert.equal(seen.length, 1);
      assert.equal(seen[0]!.taskType, 'generic');
      assert.equal(seen[0]!.detachedMode, detachedMode);
    });
  }
});
