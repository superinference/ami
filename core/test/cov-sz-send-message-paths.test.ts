import { describe, it, beforeEach, afterEach, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as net from 'node:net';
import {
  sendMessageTool, resetAllMailboxes, pollMailbox, peekMailbox, enqueueDirectDelivery, getOpenTaskAssignments,
  notifyLeadTeammateIdle, notifyLeadTeammateTerminated, registerMailboxNotifier, deliverDirectMemberMessage,
  MAILBOX_ENTRY_TTL_MS, TEAM_LEAD_NAME,
} from '../src/tools/send-message';
import { agentNameRegistry } from '../src/tools/task-agent-registry';
import { restoreTeam, resetTeam } from '../src/tools/team';
import { appendToInbox } from '../src/tools/mailbox-fs';
import type { ToolContext } from '../src/types';

const sig = new AbortController().signal;
const lead = { cwd: '/tmp', abortSignal: sig } as unknown as ToolContext;
const worker = { cwd: '/tmp', abortSignal: sig, agentId: 'agent-w1' } as unknown as ToolContext;
const send = (input: Record<string, unknown>, c: ToolContext = lead) => sendMessageTool.execute(input, c);
const j = (o: unknown) => JSON.stringify(o);

beforeEach(() => { resetAllMailboxes(); agentNameRegistry.set('worker', 'agent-w1'); });
afterEach(() => { resetAllMailboxes(); agentNameRegistry.delete('worker'); });

describe('send_message — task assignment tracking by teammate name', () => {
  it('an id-addressed assignment is closed by the teammate reporting it done', async () => {
    await send({ to: 'agent-w1', message: j({ type: 'task_assignment', taskId: 't1', subject: 'one' }) });
    await send({ to: 'agent-w1', message: j({ type: 'task_assignment', taskId: 't2', subject: 'two' }) });
    assert.deepEqual(getOpenTaskAssignments('worker').map((t) => t.taskId), ['t1', 't2']);
    await send({ to: TEAM_LEAD_NAME, message: j({ type: 'idle_notification', completedTaskId: 't1' }) }, worker);
    assert.deepEqual(getOpenTaskAssignments('worker').map((t) => t.taskId), ['t2']);
    assert.deepEqual(getOpenTaskAssignments('agent-w1'), []);
  });
});

describe('lead notifications', () => {
  it('idle/terminated notices ignore an empty name and the lead itself', () => {
    for (const fn of [notifyLeadTeammateIdle, notifyLeadTeammateTerminated]) {
      assert.equal(fn(''), false);
      assert.equal(fn('   '), false);
      assert.equal(fn(TEAM_LEAD_NAME.toUpperCase()), false);
    }
    assert.equal(peekMailbox(TEAM_LEAD_NAME).length, 0);
  });

  it('idle notice without a prior peer DM carries no summary', () => {
    assert.equal(notifyLeadTeammateIdle('alice'), true);
    assert.deepEqual(JSON.parse(peekMailbox(TEAM_LEAD_NAME)[0]!.content), { type: 'idle_notification', idleReason: 'available' });
  });

  it('termination notice folds orphaned tasks into the given message, or omits a message entirely', async () => {
    await send({ to: 'bob', message: j({ type: 'task_assignment', taskId: 't9', subject: 'fix' }) });
    assert.equal(notifyLeadTeammateTerminated('bob', ' killed '), true);
    assert.equal(notifyLeadTeammateTerminated('carol'), true);
    const [a, b] = pollMailbox(TEAM_LEAD_NAME).map((m) => JSON.parse(m.content));
    assert.equal(a.message, 'killed — 1 task(s) now unassigned: #t9 (fix)');
    assert.deepEqual(b, { type: 'teammate_terminated' });
  });
});

describe('mailbox TTL prune', () => {
  it('drops an entry older than the TTL when a new one arrives', () => {
    enqueueDirectDelivery('z', { from: 'a', to: 'z', content: 'old', timestamp: Date.now() - MAILBOX_ENTRY_TTL_MS - 1000 });
    enqueueDirectDelivery('z', { from: 'a', to: 'z', content: 'new', timestamp: Date.now() });
    assert.deepEqual(peekMailbox('z').map((m) => m.content), ['new']);
  });
});

describe('send_message — request ids and protocol tags', () => {
  it('keeps a caller request id verbatim only when it already names the trusted sender', async () => {
    await send({ to: 'w2', message: j({ type: 'shutdown_request', requestId: 'r-1', from: TEAM_LEAD_NAME }) });
    await send({ to: 'w3', message: j({ type: 'shutdown_request', requestId: 'r-2', from: 'spoof' }) });
    assert.equal(JSON.parse(peekMailbox('w2')[0]!.content).requestId, 'r-1');
    const w3 = JSON.parse(peekMailbox('w3')[0]!.content);
    assert.equal(w3.requestId, 'r-2');
    assert.equal(w3.from, TEAM_LEAD_NAME);
    const dm = await send({ to: 'w2', message: 'hello' });
    assert.deepEqual((dm.metadata as Record<string, unknown>).deliveryHold, { kind: 'blocked', reason: 'shutdown requested' });
  });

  it('plan, permission and sandbox requests pass a supplied request id through', async () => {
    const plan = await send({ to: TEAM_LEAD_NAME, message: j({ type: 'plan_approval_request', planContent: 'p', requestId: 'pr', planFilePath: '/x/plan.md' }) }, worker);
    assert.match(plan.output, /\(id: pr\) \(\/x\/plan\.md\)/);
    const perm = await send({ to: TEAM_LEAD_NAME, message: j({ type: 'permission_request', tool: 'bash', requestId: 'pq' }) }, worker);
    assert.match(perm.output, /\(id: pq\)/);
    const sb = await send({ to: TEAM_LEAD_NAME, message: j({ type: 'sandbox_permission_request', host: 'h.example', requestId: 'sq' }) }, worker);
    assert.match(sb.output, /\(id: sq\)/);
    const raw = peekMailbox(TEAM_LEAD_NAME).map((m) => JSON.parse(m.content).requestId);
    assert.deepEqual(raw, ['pr', 'pq', 'sq']);
  });

  it('permission responses report edited input and denial feedback', async () => {
    const granted = await send({ to: 'worker', message: j({ type: 'permission_response', requestId: 'p1', approve: true, updatedInput: { a: 1 }, feedback: 'ignored' }) });
    assert.match(granted.output, /^Permission granted with edited input to worker \(id: p1\)/);
    assert.doesNotMatch(granted.output, /ignored/);
    const denied = await send({ to: 'worker', message: j({ type: 'permission_response', requestId: 'p2', approve: false, feedback: 'too risky' }) });
    assert.match(denied.output, /^Permission denied to worker .*: too risky$/);
    const bare = await send({ to: 'worker', message: j({ type: 'permission_response', requestId: 'p3', approve: false }) });
    assert.match(bare.output, /\(id: p3\)[^:]*$/);
  });
});

describe('send_message — broadcast and unknown recipients', () => {
  it('a broadcast skips the sender and carries a proactive status', async () => {
    enqueueDirectDelivery('bob', { from: 'x', to: 'bob', content: 'seed', timestamp: Date.now() });
    enqueueDirectDelivery('worker', { from: 'x', to: 'worker', content: 'seed', timestamp: Date.now() });
    const r = await send({ to: '*', message: 'all hands', status: 'proactive' }, worker);
    assert.equal(r.output, 'Broadcast sent to 1 agent(s): bob');
    assert.deepEqual(r.metadata, { status: 'proactive' });
  });

  it('warns without a known-agents list when nobody else is known', async () => {
    registerMailboxNotifier(TEAM_LEAD_NAME, () => {});
    const r = await send({ to: 'ghost', message: 'hi' });
    assert.match(r.output, /"ghost" is not a known\/live agent — check the name\.\]/);
    assert.doesNotMatch(r.output, /Known agents/);
  });

  it('a plain message without a summary stores the derived preview', async () => {
    await send({ to: 'bob', message: 'please   look at\nthis' });
    assert.equal(peekMailbox('bob')[0]!.summary, 'please look at this');
  });

  it('deliverDirectMemberMessage reaches a registered teammate by name', () => {
    const r = deliverDirectMemberMessage('worker', 'ping');
    assert.equal(r.success, true);
    assert.equal(peekMailbox('agent-w1')[0]!.content, 'ping');
  });
});

describe('send_message — uds peer without a summary', () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-uds-'));
  after(() => fs.rmSync(dir, { recursive: true, force: true }));
  it('delivers and omits the summary tag', async () => {
    const sock = path.join(dir, 's.sock');
    const got: string[] = [];
    const server = net.createServer((c) => { c.on('data', (d) => got.push(String(d))); c.on('end', () => c.end()); });
    await new Promise<void>((r) => server.listen(sock, r));
    try {
      const r = await send({ to: `uds:${sock}`, message: 'over the wire' });
      assert.match(r.output, /^Message delivered to local peer "uds:.*" \[from: main\]/);
    } finally {
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('send_message — fs mailbox transport failures', () => {
  const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-fsmb-'));
  after(() => { resetTeam(); delete process.env.AMI_MAILBOX_FS; fs.rmSync(tmp, { recursive: true, force: true }); });
  it('an unwritable inbox tree never blocks the in-memory send', async () => {
    const teamDir = path.join(tmp, 'teams', 'alpha');
    fs.mkdirSync(teamDir, { recursive: true });
    fs.writeFileSync(path.join(teamDir, 'inboxes'), 'not a dir');
    restoreTeam({ name: 'alpha', leadAgentId: 'l', members: [{ name: 'main', agentId: 'l', joinedAt: new Date().toISOString() }], createdAt: new Date().toISOString() } as never, teamDir);
    process.env.AMI_MAILBOX_FS = '1';
    const r = await send({ to: 'bob', message: 'hi' });
    assert.equal(r.isError, undefined);
    assert.equal(pollMailbox('bob').length, 1);
  });

  it('an inbox that cannot be drained degrades to the in-memory queue', { skip: process.getuid?.() === 0 }, () => {
    const teamDir = path.join(tmp, 'teams', 'beta');
    fs.mkdirSync(teamDir, { recursive: true });
    const loc = { teamsRoot: path.join(tmp, 'teams'), teamName: 'beta' };
    appendToInbox(loc, 'bob', { from: 'peer', to: 'bob', content: 'x', timestamp: Date.now(), id: 'f1' });
    restoreTeam({ name: 'beta', leadAgentId: 'l', members: [{ name: 'main', agentId: 'l', joinedAt: new Date().toISOString() }], createdAt: new Date().toISOString() } as never, teamDir);
    process.env.AMI_MAILBOX_FS = '1';
    const inboxes = path.join(teamDir, 'inboxes');
    fs.chmodSync(inboxes, 0o555);
    try {
      assert.deepEqual(pollMailbox('bob'), []);
    } finally {
      fs.chmodSync(inboxes, 0o755);
    }
  });
});
