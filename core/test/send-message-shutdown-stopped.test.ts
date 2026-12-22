// A lead ending a team sent shutdown_request to two teammates that had already finished their work; both sends
// failed ("cannot send to "dev" — that agent has completed and is no longer running"), so a clean wind-down read as
// an error. Asking a stopped agent to stop asks for what is already true: the request succeeds, says the agent has
// stopped, and queues nothing. Any other message to a stopped agent is still refused.
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { sendMessageTool, resetAllMailboxes, mailboxLength } from '../src/tools/send-message';
import { agentNameRegistry } from '../src/tools/task-agent-registry';
import { resetAgentRegistry } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

let dir: string;
let pm: ProcessManager;
beforeEach(() => {
  resetAllMailboxes();
  resetAgentRegistry();
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-send-stop-'));
  pm = new ProcessManager(dir);
  agentNameRegistry.set('dev', 'agent-dev1');
});
afterEach(() => {
  pm.cleanup();
  resetAllMailboxes();
  resetAgentRegistry();
  fs.rmSync(dir, { recursive: true, force: true });
});

const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal, processManager: pm }) as unknown as ToolContext;
const shutdown = JSON.stringify({ type: 'shutdown_request', reason: 'work is done' });

function background(status: 'completed' | 'failed' | 'killed'): void {
  pm.registerAgent('agent-dev1', { command: 'agent', description: 'dev', outputPath: path.join(dir, 'a.out'), abortFn: () => {}, agentName: 'dev' } as never);
  pm.updateEntry('agent-dev1', { status, exitCode: status === 'completed' ? 0 : 1 });
}

describe('shutdown_request to an agent that has already stopped', () => {
  for (const status of ['completed', 'failed', 'killed'] as const) {
    it(`succeeds for a background agent that has ${status}, and queues nothing`, async () => {
      background(status);
      const res = await sendMessageTool.execute({ to: 'dev', content: shutdown }, ctx());
      assert.notEqual(res.isError, true, String(res.output));
      assert.match(String(res.output), new RegExp(`dev has already stopped \\(${status}\\)`));
      assert.equal(mailboxLength('agent-dev1'), 0);
    });
  }

  it('succeeds for a finished foreground teammate', async () => {
    pm.registerForegroundAbort('agent-dev1', () => {}, { label: 'dev' });
    pm.finishForegroundAgent('agent-dev1');
    const res = await sendMessageTool.execute({ to: 'dev', content: shutdown }, ctx());
    assert.notEqual(res.isError, true, String(res.output));
    assert.match(String(res.output), /already stopped/);
  });

  it('a plain message to a stopped agent is still refused', async () => {
    background('completed');
    const res = await sendMessageTool.execute({ to: 'dev', content: 'one more thing' }, ctx());
    assert.equal(res.isError, true);
    assert.match(String(res.output), /no longer running/);
  });

  it('a running agent still gets the request queued', async () => {
    pm.registerForegroundAbort('agent-dev1', () => {}, { label: 'dev' });
    const res = await sendMessageTool.execute({ to: 'dev', content: shutdown }, ctx());
    assert.notEqual(res.isError, true);
    assert.match(String(res.output), /Shutdown request sent to dev/);
    assert.equal(mailboxLength('agent-dev1'), 1);
  });
});
