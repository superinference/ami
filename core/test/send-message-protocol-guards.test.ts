import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { sendMessageTool, parseStructuredMessage, getShutdownMessageSummary, relayIncomingMessage, pollMailbox, peekMailbox, resetAllMailboxes, notifyMailbox, deliverDirectMemberMessage, notifyLeadTeammateTerminated, getOpenTaskAssignments, registerMailboxNotifier, TEAM_LEAD_NAME } from '../src/tools/send-message';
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


function establishTeam2(members: string[]): void {
  const teamDir = path.join(tmp, '.ami', 'teams', 'alpha');
  fs.mkdirSync(teamDir, { recursive: true });
  restoreTeam({
    name: 'alpha', leadAgentId: 'lead-1', createdAt: new Date().toISOString(),
    members: [TEAM_LEAD, ...members].map((name, i) => ({ name, agentId: i === 0 ? 'lead-1' : `id-${name}`, joinedAt: new Date().toISOString() })),
  }, teamDir);
}
const TEAM_LEAD = 'main';
const worker = { agentId: 'sender' };
const j = (o: Record<string, unknown>) => JSON.stringify(o);

describe('structured protocol messages', () => {
  it('shutdown_response must target the lead and a rejection needs a reason', async () => {
    establishTeam2(['peer']);
    let r = await send({ to: 'peer', content: j({ type: 'shutdown_response', requestId: 'r1', approve: true }) }, worker);
    assert.match(r.output, /shutdown_response must be sent to/);
    r = await send({ to: TEAM_LEAD, content: j({ type: 'shutdown_response', requestId: 'r1', approve: false }) }, worker);
    assert.match(r.output, /reason is required when rejecting/);
    r = await send({ to: TEAM_LEAD, content: j({ type: 'shutdown_response', requestId: 'r1', approve: false, reason: 'busy' }) }, worker);
    assert.equal(r.isError, undefined);
  });

  it('an approved shutdown aborts the sender through the process manager', async () => {
    establishTeam2(['peer']);
    const killed: string[] = [];
    const r = await send({ to: TEAM_LEAD, content: j({ type: 'shutdown_response', requestId: 'r2', approve: true }) }, { ...worker, processManager: { kill: (id: string) => { killed.push(id); return true; }, getStatus: () => undefined } });
    assert.deepEqual(killed, ['sender']);
    assert.match(r.output, /Shutdown approved \(id: r2\)/);
  });

  it('idle_notification must target the lead and carries the last peer DM as its summary', async () => {
    establishTeam2(['peer']);
    let r = await send({ to: 'peer', content: j({ type: 'idle_notification' }) }, worker);
    assert.match(r.output, /idle_notification must be sent to/);
    await send({ to: 'peer', content: 'here is the schema', summary: 'schema handoff' }, worker);
    r = await send({ to: TEAM_LEAD, content: j({ type: 'idle_notification', idleReason: 'available' }) }, worker);
    assert.match(r.output, /Idle notification sent to main \(available\)/);
    assert.match(r.output, /\(summary: /);
  });

  it('mode_set_request is lead-only', async () => {
    establishTeam2(['peer']);
    let r = await send({ to: 'peer', content: j({ type: 'mode_set_request', mode: 'plan' }) }, worker);
    assert.match(r.output, /only the team lead can set a teammate permission mode/);
    r = await send({ to: 'peer', content: j({ type: 'mode_set_request', mode: 'plan' }) }, { agentId: undefined });
    assert.match(r.output, /Permission mode "plan" requested for peer/);
  });

  it('permission_request escalates from a worker with a generated id, never from the lead', async () => {
    establishTeam2(['peer']);
    let r = await send({ to: 'peer', content: j({ type: 'permission_request', tool: 'bash' }) }, { agentId: undefined });
    assert.match(r.output, /the team lead cannot forward a permission request/);
    r = await send({ to: TEAM_LEAD, content: j({ type: 'permission_request', tool: 'bash' }) }, worker);
    assert.match(r.output, /Permission request for "bash" forwarded to main \(id: /);
    const lead = pollMailbox(TEAM_LEAD);
    assert.ok(lead.some((m) => JSON.parse(m.content).requestId), 'the forwarded wire carries the generated request id');
  });

  it('sandbox_permission_request is forwarded to the lead with a generated id', async () => {
    establishTeam2(['peer']);
    const r = await send({ to: TEAM_LEAD, content: j({ type: 'sandbox_permission_request', host: 'example.com' }) }, worker);
    assert.match(r.output, /Sandbox network request for host "example.com" forwarded to main \(id: /);
  });

  it('teammate_terminated must target the lead', async () => {
    establishTeam2(['peer']);
    let r = await send({ to: 'peer', content: j({ type: 'teammate_terminated', message: 'bye' }) }, worker);
    assert.match(r.output, /teammate_terminated must be sent to/);
    r = await send({ to: TEAM_LEAD, content: j({ type: 'teammate_terminated', message: 'done here' }) }, worker);
    assert.match(r.output, /Teammate termination notice sent to main .* — done here/);
  });
});
