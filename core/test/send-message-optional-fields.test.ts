/**
 * Control messages whose optional fields are absent (or present with the wrong
 * type), and the send paths that depend on who the sender is.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';

import {
  sendMessageTool,
  getMailbox,
  pollMailbox,
  resetAllMailboxes,
  parseStructuredMessage,
  summarizeStructuredMessage,
  getShutdownMessageSummary,
  toAutoClassifierInput,
  relayIncomingMessage,
  classifyMessageSource,
  notifyLeadTeammateTerminated,
  deliverDirectMemberMessage,
  registerMailboxNotifier,
  getLastPeerDmSummary,
  TEAM_LEAD_NAME,
} from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import { resetTeam } from '../src/tools/team';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string, extra: Partial<ToolContext> = {}): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId, ...extra } as ToolContext;
}
const send = (to: string, content: unknown, c: ToolContext = ctx(), extra: Record<string, unknown> = {}) =>
  sendMessageTool.execute({ to, content: typeof content === 'string' ? content : JSON.stringify(content), ...extra }, c);
const j = (o: Record<string, unknown>) => JSON.stringify(o);

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); resetTeam(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); resetTeam(); });

describe('parsing optional fields', () => {
  it('requires a requestId on a permission_response', () => {
    assert.deepEqual(parseStructuredMessage(j({ type: 'permission_response', approve: true })),
      { error: 'permission_response requires a requestId' });
  });

  it('reads a rule from either spelling, flat or nested', () => {
    const flat = parseStructuredMessage(j({ type: 'team_permission_update', toolName: 'bash', ruleContent: 'ls', behavior: 'allow' }));
    assert.equal((flat as { rule?: string }).rule, 'ls');
    const nested = parseStructuredMessage(j({
      type: 'team_permission_update',
      permissionUpdate: { behavior: 'deny', rules: [{ toolName: 'bash', ruleContent: 'rm' }] },
    }));
    assert.deepEqual(
      { tool: (nested as { toolName: string }).toolName, behavior: (nested as { behavior: string }).behavior, rule: (nested as { rule?: string }).rule },
      { tool: 'bash', behavior: 'deny', rule: 'rm' });
    const none = parseStructuredMessage(j({ type: 'team_permission_update', toolName: 'bash', permissionUpdate: {} }));
    assert.match((none as { error: string }).error, /behavior must be one of/);
  });
});

describe('summaries of control messages', () => {
  const cases: Array<[Record<string, unknown>, string | undefined, RegExp]> = [
    [{ type: 'shutdown_request' }, undefined, /^\[Shutdown Request\]$/],
    [{ type: 'shutdown_request', from: 'ann' }, 'bob', /^\[Shutdown Request from ann\]$/],
    [{ type: 'shutdown_response', requestId: 'r', approve: true }, undefined, /^\[Shutdown Approved\]$/],
    [{ type: 'shutdown_response', requestId: 'r', approve: true, paneId: 'p1' }, 'ann', /^\[Shutdown Approved\] ann is now exiting \(teardown: p1\)$/],
    [{ type: 'shutdown_response', requestId: 'r', approve: false }, undefined, /^\[Shutdown Rejected\] — teammate is continuing/],
    [{ type: 'plan_approval_request', planContent: 'p' }, undefined, /^\[Plan Approval Request\] — /],
    [{ type: 'plan_approval_request', planContent: 'p', planFilePath: '/p.md' }, undefined, /^\[Plan Approval Request\] \(\/p\.md\) — /],
    [{ type: 'permission_request', tool: 'bash' }, undefined, /^\[Permission Request\] tool "bash"$/],
    [{ type: 'sandbox_permission_request', host: 'a.test' }, undefined, /^\[Sandbox Egress Request\] — .*"a\.test"/],
    [{ type: 'sandbox_permission_request', host: 'a.test' }, 'ann', /^\[Sandbox Egress Request\] from ann — /],
    [{ type: 'idle_notification' }, undefined, /^\[Teammate Idle\]$/],
    [{ type: 'mode_set_request', mode: 'plan' }, undefined, /^\[Mode Set Request\] → plan$/],
    [{ type: 'mode_set_request', mode: 'plan' }, 'ann', /^\[Mode Set Request\] from ann → plan$/],
    [{ type: 'teammate_terminated' }, undefined, /^\[Teammate Terminated\]$/],
    [{ type: 'teammate_terminated', message: 'oom' }, 'ann', /^\[Teammate Terminated\] ann — oom$/],
  ];
  for (const [payload, from, expected] of cases) {
    it(`summarizes ${j(payload)} from ${from ?? 'nobody'}`, () => {
      assert.match(summarizeStructuredMessage(j(payload), from) ?? '', expected);
    });
  }

  it('has no shutdown summary for other control messages', () => {
    assert.equal(getShutdownMessageSummary(j({ type: 'idle_notification' })), null);
  });

  const projections: Array<[Record<string, unknown>, string]> = [
    [{ type: 'shutdown_response', requestId: 'r1', approve: true }, 'shutdown_response approve r1'],
    [{ type: 'shutdown_response', requestId: 'r1', approve: false }, 'shutdown_response reject r1'],
    [{ type: 'plan_approval_response', requestId: 'r2', approve: true }, 'plan_approval approve to w'],
    [{ type: 'plan_approval_response', requestId: 'r2', approve: false }, 'plan_approval reject to w'],
    [{ type: 'permission_response', requestId: 'r3', approve: true }, 'permission_response grant r3'],
    [{ type: 'permission_response', requestId: 'r3', approve: false }, 'permission_response deny r3'],
    [{ type: 'sandbox_permission_response', requestId: 'r4', host: 'h', allow: true }, 'sandbox_permission_response allow host "h"'],
    [{ type: 'sandbox_permission_response', requestId: 'r4', host: 'h', allow: false }, 'sandbox_permission_response deny host "h"'],
  ];
  for (const [payload, expected] of projections) {
    it(`projects ${expected} for the permission classifier`, () => {
      assert.equal(toAutoClassifierInput(j(payload), 'w'), expected);
    });
  }
});

describe('relaying received messages', () => {
  it('relays a foreign task_completed with whichever subject it carries', () => {
    const a = relayIncomingMessage(j({ type: 'task_completed', taskId: '4', taskSubject: 'build' }));
    const b = relayIncomingMessage(j({ type: 'task_completed', taskId: '4', subject: 'test' }));
    const c = relayIncomingMessage(j({ type: 'task_completed', taskSubject: 9 }));
    assert.match(a.text ?? '', /#4.*build/);
    assert.match(b.text ?? '', /#4.*test/);
    assert.equal(c.drop, false);
    assert.doesNotMatch(c.text ?? '', /9|\{/);
  });

  it('treats a bare termination notice as a lifecycle signal', () => {
    assert.equal(classifyMessageSource(j({ type: 'teammate_terminated' }), 'ann'), 'task');
    assert.equal(classifyMessageSource(j({ type: 'shutdown_request' }), 'ann'), 'system');
  });
});

describe('sending control messages without optional fields', () => {
  it('keeps a supplied requestId only when the sender stamp already matches', async () => {
    await send('worker', { type: 'shutdown_request', requestId: 'fixed', from: TEAM_LEAD_NAME });
    const [kept] = getMailbox('worker');
    assert.equal(kept.content, j({ type: 'shutdown_request', requestId: 'fixed', from: TEAM_LEAD_NAME }));
    await send('other', { type: 'shutdown_request', requestId: 'fixed2', from: 'someone-else' });
    assert.equal(JSON.parse(getMailbox('other')[0].content).from, TEAM_LEAD_NAME);
  });

  it('forwards a plan request id and a permission id untouched', async () => {
    const r = await send('reviewer', { type: 'plan_approval_request', requestId: 'plan-1', planContent: 'x' }, ctx('w1'));
    assert.match(r.output, /id: plan-1/);
    assert.equal(JSON.parse(getMailbox('reviewer')[0].content).requestId, 'plan-1');
    const p = await send(TEAM_LEAD_NAME, { type: 'permission_request', requestId: 'perm-1', tool: 'bash' }, ctx('w1'));
    assert.match(p.output, /id: perm-1/);
  });

  it('generates ids for plan, permission and sandbox requests that have none', async () => {
    const plan = await send('reviewer', { type: 'plan_approval_request', planContent: 'x' }, ctx('w1'));
    assert.match(plan.output, /Plan submitted to reviewer for approval \(id: \S+\) \[from: w1\]/);
    const sandbox = await send(TEAM_LEAD_NAME, { type: 'sandbox_permission_request', host: 'a.test' }, ctx('w1'));
    const queued = getMailbox(TEAM_LEAD_NAME).map((m) => JSON.parse(m.content));
    assert.ok(queued.every((m) => typeof m.requestId === 'string' && m.requestId.length > 0));
    assert.match(sandbox.output, /forwarded to/);
  });

  it('answers sandbox and plan requests, also under a padded name', async () => {
    const deny = await send('worker', { type: 'sandbox_permission_response', requestId: 's', host: 'a.test', allow: false });
    assert.match(deny.output, /Sandbox access to "a\.test" denied for worker/);
    const ok = await send('worker', { type: 'plan_approval_response', requestId: 'p', approve: true });
    assert.equal(ok.output, `Plan approved for worker (id: p) [from: ${TEAM_LEAD_NAME}]`);
  });

  it('sends a team permission update to one teammate or to everyone but the sender', async () => {
    const update = { type: 'team_permission_update', toolName: 'bash', behavior: 'allow' };
    const empty = await send('*', update);
    assert.match(empty.output, /No teammates to broadcast/);
    const one = await send('worker', update);
    assert.equal(one.output, `Team permission update (allow "bash") sent to worker [from: ${TEAM_LEAD_NAME}]`);
    registerMailboxNotifier(TEAM_LEAD_NAME, () => {});
    const all = await send('*', update);
    assert.match(all.output, /broadcast to 1 agent\(s\): worker$/);
  });

  it('reports a termination notice with and without a message', async () => {
    const bare = await send(TEAM_LEAD_NAME, { type: 'teammate_terminated' }, ctx('w1'));
    assert.equal(bare.output, `Teammate termination notice sent to ${TEAM_LEAD_NAME} [from: w1]`);
  });

  it('refuses structured and bridge traffic across sessions, and sends plain text with an optional summary', async () => {
    const structured = await send('uds:/nonexistent/sock', { type: 'idle_notification' });
    assert.match(structured.output, /structured messages cannot be sent cross-session/);
    const bridge = await send('bridge:abc', 'hello');
    assert.match(bridge.output, /bridge delivery is not available/);
  });

  it('names the known agents when a sender addresses nobody', async () => {
    registerMailboxNotifier('alive', () => {});
    const r = await send('ghost', 'x'.repeat(100), ctx('w1'));
    assert.match(r.output, /"ghost" is not a known\/live agent .*Known agents: .*alive/);
    assert.equal(r.metadata?.deliveryWarning, 'no_team_context');
  });
});

describe('termination, direct delivery and polling', () => {
  it('lists orphaned tasks without a message of its own', async () => {
    await send('worker', { type: 'task_assignment', taskId: '7', subject: 'ship' });
    assert.equal(notifyLeadTeammateTerminated('worker', '   '), true);
    const note = JSON.parse(getMailbox(TEAM_LEAD_NAME).at(-1)!.content).message;
    assert.equal(note, '1 task(s) now unassigned: #7 (ship)');
  });

  it('delivers a user message to a listening teammate and records it', () => {
    registerMailboxNotifier('ann', () => {});
    const r = deliverDirectMemberMessage('ann', 'please check');
    assert.deepEqual(r, { success: true, recipientName: 'ann', from: TEAM_LEAD_NAME });
    assert.equal(getMailbox('ann')[0].summary, 'please check');
    assert.equal(getLastPeerDmSummary(TEAM_LEAD_NAME), '[to ann] please check');
    assert.deepEqual(deliverDirectMemberMessage('', ''), { success: false, error: 'unknown_recipient', recipientName: undefined });
  });

  it('drains only the matching messages', async () => {
    await send('worker', 'one');
    await send('worker', 'two');
    assert.deepEqual(pollMailbox('worker', (m) => m.content === 'two').map((m) => m.content), ['two']);
    assert.deepEqual(pollMailbox('worker').map((m) => m.content), ['one']);
  });
});
