// A teammate run in the foreground through the task tool is not a tracked background task, so a message to one that had
// already finished was accepted ("Message sent") and queued into a mailbox nobody would ever drain. In a recorded Teams
// run the lead then had to guess ("the message may not have woken the idle reviewer") and resume it by hand. The refusal
// that already exists for a completed background agent now covers a finished foreground one, and says how to continue.
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { sendMessageTool, readDeliveryHold, resetAllMailboxes, mailboxLength } from '../src/tools/send-message';
import { agentNameRegistry } from '../src/tools/task-agent-registry';
import { resetAgentRegistry } from '../src/tools/task';
import { ProcessManager } from '../src/process-manager';
import type { ToolContext } from '../src/types';

let dir: string;
let pm: ProcessManager;
beforeEach(() => {
  resetAllMailboxes();
  resetAgentRegistry();
  dir = fs.mkdtempSync(path.join(os.tmpdir(), 'si-send-fg-'));
  pm = new ProcessManager(dir);
  agentNameRegistry.set('reviewer', 'agent-fg1');
});
afterEach(() => {
  pm.cleanup();
  resetAllMailboxes();
  resetAgentRegistry();
  fs.rmSync(dir, { recursive: true, force: true });
});

const ctx = (): ToolContext => ({ cwd: dir, abortSignal: new AbortController().signal, processManager: pm }) as unknown as ToolContext;

describe('send_message to a foreground teammate', () => {
  it('refuses a teammate that has finished, names the way back in, and queues nothing', async () => {
    pm.registerForegroundAbort('agent-fg1', () => {}, { label: 'reviewer' });
    pm.finishForegroundAgent('agent-fg1');
    const res = await sendMessageTool.execute({ to: 'reviewer', content: 'please review intervals.py' }, ctx());
    assert.equal(res.isError, true);
    assert.match(String(res.output), /cannot send to "reviewer" — that agent has completed and is no longer running/);
    assert.match(String(res.output), /resume/i, 'says how to continue');
    assert.match(String(res.output), /agent-fg1/, 'names the task id to resume');
    assert.deepEqual(res.metadata?.deliveryHold, { kind: 'unreachable', recipient: 'reviewer' });
    assert.equal(mailboxLength('agent-fg1'), 0, 'nothing is queued for a recipient that will never read it');
  });

  it('still delivers to a foreground teammate that is running', async () => {
    pm.registerForegroundAbort('agent-fg1', () => {}, { label: 'reviewer' });
    const res = await sendMessageTool.execute({ to: 'reviewer', content: 'hello' }, ctx());
    assert.notEqual(res.isError, true);
    assert.equal(mailboxLength('agent-fg1'), 1);
  });

  it('readDeliveryHold reports a finished foreground teammate as unreachable', () => {
    pm.registerForegroundAbort('agent-fg1', () => {});
    pm.finishForegroundAgent('agent-fg1');
    assert.deepEqual(readDeliveryHold('reviewer', 'agent-fg1', ctx()), { kind: 'unreachable', recipient: 'reviewer' });
  });

  it('a resumed teammate (running again under the same id) can be messaged', async () => {
    pm.registerForegroundAbort('agent-fg1', () => {});
    pm.finishForegroundAgent('agent-fg1');
    pm.registerForegroundAbort('agent-fg1', () => {});
    const res = await sendMessageTool.execute({ to: 'reviewer', content: 'again' }, ctx());
    assert.notEqual(res.isError, true);
  });

  it('a background teammate resumed in the foreground can be messaged, and the message waits in its mailbox', async () => {
    pm.registerAgent('agent-fg1', { command: 'agent', description: 'reviewer', outputPath: path.join(dir, 'a.out'), abortFn: () => {}, agentName: 'reviewer' } as never);
    pm.updateEntry('agent-fg1', { status: 'completed', exitCode: 0 });
    await new Promise((r) => setTimeout(r, 5));
    pm.registerForegroundAbort('agent-fg1', () => {}, { name: 'reviewer' });
    const res = await sendMessageTool.execute({ to: 'reviewer', content: 'also check the edge case' }, ctx());
    assert.notEqual(res.isError, true, String(res.output));
    assert.equal(mailboxLength('agent-fg1'), 1);
  });

  it('the refusal for a completed background agent also says how to continue', async () => {
    const bgCtx = { ...ctx(), processManager: { getStatus: () => 'completed', isActive: () => false } } as unknown as ToolContext;
    const res = await sendMessageTool.execute({ to: 'reviewer', content: 'x' }, bgCtx);
    assert.equal(res.isError, true);
    assert.match(String(res.output), /has completed and is no longer running/);
    assert.match(String(res.output), /resume/i);
  });
});
