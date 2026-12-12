/**
 * A named teammate started in the background keeps the team coordination tools
 * (send_message + the shared task list). The background allowlist used to strip
 * them, so such a teammate was told to message its team but could not.
 */
import { describe, it, before, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import { createDefaultTools } from '../src/tools';
import type { ToolContext, ToolDefinition, EngineConfig } from '../src/types';

let dataDir: string;
before(() => {
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-bg-teammate-'));
  process.env.SUPERINFERENCE_DATA_DIR = dataDir;
});
after(() => {
  delete process.env.SUPERINFERENCE_DATA_DIR;
  try { fs.rmSync(dataDir, { recursive: true, force: true }); } catch { /* best-effort */ }
});

async function spawnTools(cwd: string, input: Record<string, unknown>): Promise<string[]> {
  let captured: EngineConfig | undefined;
  async function* submit() { yield { type: 'text_delta', text: 'ok' } as never; }
  await taskTool.execute({ run_in_background: true, prompt: 'work', ...input }, {
    cwd,
    abortSignal: new AbortController().signal,
    _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
    _allTools: createDefaultTools(cwd),
    _engineFactory: (c: EngineConfig) => { captured = c; return { submit, shutdown() {} } as never; },
  } as unknown as ToolContext);
  for (let i = 0; i < 50 && !captured; i++) await new Promise((r) => setTimeout(r, 20));
  assert.ok(captured, 'the sub-agent engine was created');
  return (captured!.tools as ToolDefinition[]).map((t) => t.name);
}

describe('task: background teammates keep their coordination tools', () => {
  it('gives a named background teammate send_message and the task list', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-bg-team-'));
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, {
        cwd: tmp, abortSignal: new AbortController().signal,
        _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      } as unknown as ToolContext);
      const names = await spawnTools(tmp, { name: 'worker', team_name: 'crew' });
      assert.ok(names.includes('send_message'), `send_message offered: ${names.join(',')}`);
      assert.ok(names.includes('task_list'));
      assert.ok(names.includes('task_tracker'));
      assert.ok(!names.includes('task'), 'the background limits still apply (no nested task)');
    } finally {
      resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });

  it('does not add them to an unnamed background agent', async () => {
    const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-bg-solo-'));
    try {
      const names = await spawnTools(tmp, {});
      assert.ok(!names.includes('send_message'));
    } finally {
      resetTeam(); resetAgentRegistry();
      fs.rmSync(tmp, { recursive: true, force: true });
    }
  });
});
