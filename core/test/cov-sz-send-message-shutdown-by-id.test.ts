import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, hasOutstandingShutdownRequest, isAwaitingPlanApproval, drainMailboxPrioritized, enqueueDirectDelivery, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { agentNameRegistry } from '../src/tools/task-agent-registry';
import type { ToolContext } from '../src/types';

const lead = { cwd: '/tmp', abortSignal: new AbortController().signal } as unknown as ToolContext;
const worker = { cwd: '/tmp', abortSignal: new AbortController().signal, agentId: 'agent-w1' } as unknown as ToolContext;

beforeEach(() => { resetAllMailboxes(); agentNameRegistry.set('worker', 'agent-w1'); });
afterEach(() => { resetAllMailboxes(); agentNameRegistry.delete('worker'); });

describe('send_message — shutdown handshake keyed by the teammate, however it was addressed', () => {
  it('a response from the teammate closes a request that was addressed to its agent id', async () => {
    const req = await sendMessageTool.execute({ to: 'agent-w1', message: JSON.stringify({ type: 'shutdown_request', reason: 'done' }) }, lead);
    assert.match(req.output, /Shutdown request sent/);
    const res = await sendMessageTool.execute({ to: TEAM_LEAD_NAME, message: JSON.stringify({ type: 'shutdown_response', requestId: 'x', approve: false, reason: 'busy' }) }, worker);
    assert.match(res.output, /Shutdown rejected/);
    assert.equal(hasOutstandingShutdownRequest('agent-w1'), false);
    assert.equal(hasOutstandingShutdownRequest('worker'), false);
    const again = await sendMessageTool.execute({ to: 'agent-w1', message: JSON.stringify({ type: 'shutdown_request' }) }, lead);
    assert.match(again.output, /Shutdown request sent/);
    // The same teammate addressed by name is the same outstanding handshake.
    const byName = await sendMessageTool.execute({ to: 'worker', message: JSON.stringify({ type: 'shutdown_request' }) }, lead);
    assert.match(byName.output, /already requested/);
  });
});

describe('send_message — plan approval boundary closed by an id-addressed response', () => {
  it('the lead answering the teammate by agent id unblocks it', async () => {
    await sendMessageTool.execute({ to: TEAM_LEAD_NAME, message: JSON.stringify({ type: 'plan_approval_request', planContent: 'p' }) }, worker);
    assert.equal(isAwaitingPlanApproval('worker'), true);
    const r = await sendMessageTool.execute({ to: 'agent-w1', message: JSON.stringify({ type: 'plan_approval_response', requestId: 'r1', approve: true }) }, lead);
    assert.match(r.output, /Plan approved/);
    assert.equal(isAwaitingPlanApproval('worker'), false);
  });
});

describe('drainMailboxPrioritized — lead and proactive tiers', () => {
  it('orders lead messages, then proactive peer messages, then the rest', () => {
    enqueueDirectDelivery('bob', { from: 'carol', to: 'bob', content: 'plain', timestamp: Date.now() });
    enqueueDirectDelivery('bob', { from: 'dave', to: 'bob', content: 'urgent', timestamp: Date.now(), status: 'proactive' } as never);
    enqueueDirectDelivery('bob', { from: TEAM_LEAD_NAME, to: 'bob', content: 'from lead', timestamp: Date.now() });
    assert.deepEqual(drainMailboxPrioritized('bob').map((m) => m.content), ['from lead', 'urgent', 'plain']);
  });
});
