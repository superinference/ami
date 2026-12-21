// A background teammate that is running must be reachable with send_message. The task tool registered it with the process
// manager WITHOUT its abort signal, and isActive() reads a missing signal as "already aborted", so every message to a
// running background teammate was refused as "shutting down (abort in progress)". Two recorded multi-agent demos showed the
// lead failing to steer a working teammate this way.
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { taskTool, resetAgentRegistry } from '../src/tools/task';
import { sendMessageTool, resetAllMailboxes, readDeliveryHold } from '../src/tools/send-message';
import { teamCreateTool, resetTeam } from '../src/tools/team';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext, EngineConfig } from '../src/types';

let tmp: string;
let dataDir: string;
let pm: ProcessManager;
beforeEach(() => {
  resetTeam(); resetAgentRegistry(); resetAllMailboxes();
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-reach-'));
  dataDir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-bg-reach-data-'));
  process.env.SUPERINFERENCE_DATA_DIR = dataDir;
  pm = new ProcessManager(tmp);
});
afterEach(() => {
  pm.cleanup(); resetTeam(); resetAgentRegistry(); resetAllMailboxes();
  delete process.env.SUPERINFERENCE_DATA_DIR;
  fs.rmSync(tmp, { recursive: true, force: true });
  fs.rmSync(dataDir, { recursive: true, force: true });
});

describe('a running background teammate', () => {
  it('is active for the process manager and accepts send_message', async () => {
    let release!: () => void;
    const gate = new Promise<void>((r) => { release = r; });
    async function* submit() { yield { type: 'text_delta', text: 'working' } as never; await gate; yield { type: 'text_delta', text: 'done' } as never; }
    const ctx = {
      cwd: tmp,
      abortSignal: new AbortController().signal,
      processManager: pm,
      _providerConfig: { baseUrl: 'http://x', apiKey: 'k', model: 'm' },
      _engineFactory: (_c: EngineConfig) => ({ submit, shutdown() {} }) as never,
    } as unknown as ToolContext;
    try {
      await teamCreateTool.execute({ team_name: 'crew' }, ctx);
      const started = await taskTool.execute({ prompt: 'work', name: 'worker', team_name: 'crew', run_in_background: true }, ctx);
      const id = /agent-[0-9a-f]+/.exec(String(started.output))?.[0];
      assert.ok(id, `a task id in: ${started.output}`);
      assert.equal(pm.getStatus(id!), 'running');
      assert.equal(pm.isActive(id!), true, 'a running background agent is active, not "aborting"');
      assert.equal(readDeliveryHold('worker', id!, ctx)?.kind === 'blocked', false, 'no "shutting down" hold');
      const sent = await sendMessageTool.execute({ to: 'worker', content: 'one more requirement' }, ctx);
      assert.notEqual(sent.isError, true, String(sent.output));
      assert.doesNotMatch(String(sent.output), /shutting down/);
      pm.kill(id!);
      assert.equal(pm.isActive(id!), false, 'once it is killed it is no longer active');
    } finally {
      release();
    }
  });
});
