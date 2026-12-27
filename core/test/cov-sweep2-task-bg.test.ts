import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { taskTool } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

async function runBg(submit: (p: string) => AsyncIterable<unknown>) {
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'sw2-bg-'));
  const pm = new ProcessManager(tmpDir);
  const summaries: string[] = [];
  const orig = pm.updateEntry.bind(pm);
  pm.updateEntry = ((id: string, patch: Record<string, unknown>) => {
    if (typeof patch.progressSummary === 'string') summaries.push(patch.progressSummary);
    return orig(id, patch as never);
  }) as typeof pm.updateEntry;
  const result = await taskTool.execute!(
    { prompt: 'bg work', run_in_background: true },
    {
      cwd: tmpDir, abortSignal: new AbortController().signal,
      _providerConfig: { baseUrl: 'http://localhost', apiKey: 'k', model: 'm' },
      _engineFactory: ((_cfg: unknown) => ({ submit })) as unknown as ToolContext['_engineFactory'],
      processManager: pm,
    } as ToolContext,
  );
  const taskId = result.output.match(/agent-[a-f0-9]+/)?.[0];
  assert.ok(taskId, result.output);
  const deadline = Date.now() + 5000;
  while (pm.get(taskId)?.status === 'running' && Date.now() < deadline) await new Promise(r => setTimeout(r, 20));
  const entry = pm.get(taskId)!;
  const out = fs.readFileSync(entry.outputPath!, 'utf-8');
  return { pm, entry, out, summaries, cleanup: () => { pm.cleanup(); fs.rmSync(tmpDir, { recursive: true, force: true }); } };
}

describe('background agent drain: remaining event shapes', () => {
  it('summarizes tool calls lacking input, by command, by file path, or by JSON; ignores stat-less usage', async () => {
    async function* submit() {
      yield { type: 'tool_use_start', toolName: 'zz_unknown_a', toolCallId: 'c1' };
      yield { type: 'tool_use_start', toolName: 'zz_unknown_b', toolCallId: 'c2', input: { command: 'make it' } };
      yield { type: 'tool_use_start', toolName: 'zz_unknown_c', toolCallId: 'c3', input: { file_path: 'a/b.txt' } };
      yield { type: 'tool_use_start', toolName: 'zz_unknown_d', toolCallId: 'c4', input: { q: 1 } };
      yield { type: 'usage_update' };
      yield { type: 'text_delta', text: 'finished' };
    }
    const r = await runBg(submit as never);
    try {
      assert.equal(r.entry.status, 'completed');
      const joined = r.summaries.join('\n');
      assert.match(joined, /make it/);
      assert.match(joined, /a\/b\.txt/);
      assert.match(joined, /"q":1/);
    } finally { r.cleanup(); }
  });

  it('writes a non-Error stream failure to the output file by its string form', async () => {
    // eslint-disable-next-line require-yield
    async function* submit() { throw 'stream broke'; }
    const r = await runBg(submit as never);
    try {
      assert.match(r.out, /Agent error: stream broke/);
    } finally { r.cleanup(); }
  });
});
