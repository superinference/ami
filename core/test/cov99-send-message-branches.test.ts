import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import {
  sendMessageTool, parseStructuredMessage, getShutdownMessageSummary, relayIncomingMessage, pollMailbox, peekMailbox,
  resetAllMailboxes, subscribeMailbox, notifyMailbox, deliverDirectMemberMessage, notifyLeadTeammateTerminated,
  getOpenTaskAssignments, registerMailboxNotifier, TEAM_LEAD_NAME,
} from '../src/tools/send-message';
import { restoreTeam, resetTeam } from '../src/tools/team';
import { appendToInbox, type FsMailboxLocation } from '../src/tools/mailbox-fs';
import type { ToolContext } from '../src/types';

let tmp = '';
const savedFlag = process.env.AMI_MAILBOX_FS;
const ctx = (extra: Record<string, unknown> = {}) => ({ cwd: tmp, abortSignal: new AbortController().signal, ...extra }) as unknown as ToolContext;
const send = (input: Record<string, unknown>, extra = {}) => sendMessageTool.execute(input, ctx(extra));

beforeEach(() => {
  tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-sendmsg-br-'));
  delete process.env.AMI_MAILBOX_FS;
  resetTeam();
  resetAllMailboxes();
});
afterEach(() => {
  if (savedFlag === undefined) delete process.env.AMI_MAILBOX_FS; else process.env.AMI_MAILBOX_FS = savedFlag;
  resetTeam();
  resetAllMailboxes();
  fs.rmSync(tmp, { recursive: true, force: true });
});

function establishTeam(members: string[] = []): FsMailboxLocation {
  const teamDir = path.join(tmp, '.ami', 'teams', 'alpha');
  fs.mkdirSync(teamDir, { recursive: true });
  restoreTeam({
    name: 'alpha', leadAgentId: 'lead-1', createdAt: new Date().toISOString(),
    members: ['lead', ...members].map((name, i) => ({ name, agentId: i === 0 ? 'lead-1' : `id-${name}`, joinedAt: new Date().toISOString() })),
  }, teamDir);
  return { teamsRoot: path.dirname(teamDir), teamName: 'alpha' };
}

describe('structured message text', () => {
  it('ignores JSON that is not an object', () => {
    for (const raw of ['5', 'null', '"text"']) assert.equal(parseStructuredMessage(raw), null);
  });

  it('summarises a bare shutdown rejection without a sender or reason', () => {
    const summary = getShutdownMessageSummary(JSON.stringify({ type: 'shutdown_response', requestId: 'r', approve: false }));
    assert.match(summary!, /^\[Shutdown Rejected\] — teammate is continuing/);
  });

  it('relays an unsummarisable control message verbatim', () => {
    const content = JSON.stringify({ type: 'mode_set_request' });
    assert.equal(relayIncomingMessage(content).drop, false);
    assert.ok(relayIncomingMessage(content).text);
  });
});

describe('subscriptions and peeking', () => {
  it('stops notifying after unsubscribe and tolerates unsubscribing twice', () => {
    let hits = 0;
    const off = subscribeMailbox('w', () => { hits++; });
    notifyMailbox('w');
    off();
    off();
    notifyMailbox('w');
    assert.equal(hits, 1);
  });

  it('keeps one subscriber when another leaves', () => {
    const seen: string[] = [];
    const offA = subscribeMailbox('w', () => seen.push('a'));
    subscribeMailbox('w', () => seen.push('b'));
    offA();
    notifyMailbox('w');
    assert.deepEqual(seen, ['b']);
  });

  it('peeks without draining', async () => {
    await send({ to: 'worker', content: 'hello' });
    assert.equal(peekMailbox('worker').length, 1);
    assert.equal(peekMailbox('worker').length, 1);
    assert.deepEqual(peekMailbox('nobody'), []);
  });
});

describe('cross-process inbox merge', () => {
  it('returns file arrivals ahead of in-memory messages', async () => {
    process.env.AMI_MAILBOX_FS = '1';
    const loc = establishTeam();
    await send({ to: 'worker', content: 'local one' });
    appendToInbox(loc, 'worker', { id: 'remote', from: 'peer', to: 'worker', content: 'remote one', timestamp: Date.now() });
    assert.deepEqual(pollMailbox('worker').map((m) => m.content), ['remote one', 'local one']);
  });

  it('merges file arrivals with a filtered drain', async () => {
    process.env.AMI_MAILBOX_FS = '1';
    const loc = establishTeam();
    await send({ to: 'worker', content: 'local one' });
    appendToInbox(loc, 'worker', { id: 'remote', from: 'peer', to: 'worker', content: 'remote one', timestamp: Date.now() });
    assert.deepEqual(pollMailbox('worker', () => true).map((m) => m.content), ['remote one', 'local one']);
  });
});

describe('direct member delivery', () => {
  it('rejects blank input, the lead itself and unknown recipients', () => {
    assert.deepEqual(deliverDirectMemberMessage(undefined as never, 'x'), { success: false, error: 'no_team_context', recipientName: undefined });
    assert.equal(deliverDirectMemberMessage('worker', undefined as never).recipientName, 'worker');
    registerMailboxNotifier('someone', () => {});
    assert.equal(deliverDirectMemberMessage(TEAM_LEAD_NAME, 'hi').error, 'unknown_recipient');
    assert.equal(deliverDirectMemberMessage('ghost', 'hi').success, false);
  });

  it('delivers to a rostered member regardless of letter case', () => {
    establishTeam(['Reviewer']);
    const result = deliverDirectMemberMessage('reviewer', 'please look');
    assert.equal(result.success, true);
    assert.equal(pollMailbox('reviewer')[0].content, 'please look');
  });
});

describe('task assignment bookkeeping', () => {
  const assign = (taskId: string, subject: string) => send({ to: 'worker', content: JSON.stringify({ type: 'task_assignment', taskId, subject }) });
  const idle = (done: string) => send({ to: TEAM_LEAD_NAME, from: 'worker', content: JSON.stringify({ type: 'idle_notification', from: 'worker', completedTaskId: done }) });

  it('closes completed tasks and reports the rest as orphaned on termination', async () => {
    await idle('77');
    assert.deepEqual(getOpenTaskAssignments('worker'), []);
    await assign('1', 'first');
    await assign('2', 'second');
    await idle('1');
    assert.deepEqual(getOpenTaskAssignments('worker').map((t) => t.taskId), ['2']);
    await assign('3', '');
    pollMailbox(TEAM_LEAD_NAME);
    assert.equal(notifyLeadTeammateTerminated('worker'), true);
    const notice = pollMailbox(TEAM_LEAD_NAME).map((m) => m.content).join('\n');
    assert.match(notice, /unassigned/);
    await idle('2');
    await idle('3');
  });
});

describe('derived summaries', () => {
  it('falls back to the message body when nothing summarises it', async () => {
    const result = await send({ to: 'worker', content: '   \n  x' });
    assert.notEqual(result.isError, true);
    assert.equal(pollMailbox('worker').length, 1);
  });
});
