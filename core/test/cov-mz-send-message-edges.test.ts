import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  sendMessageTool, resetAllMailboxes, MAX_MAILBOX, MAX_MESSAGE_CHARS, mailboxLength, registerMailboxNotifier,
  mailboxRevision, peekMailbox,
} from '../src/tools/send-message';
import type { ToolContext } from '../src/types';

const ctx = (): ToolContext => ({ cwd: process.cwd() } as ToolContext);
beforeEach(() => resetAllMailboxes());

describe('send_message edge paths', () => {
  it('rejects oversized content', async () => {
    const r = await sendMessageTool.execute({ to: 'bob', content: 'x'.repeat(MAX_MESSAGE_CHARS + 1) }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /too large/);
  });

  it('rejects an unknown status', async () => {
    const r = await sendMessageTool.execute({ to: 'bob', content: 'hi', status: 'urgent' }, ctx());
    assert.equal(r.isError, true);
    assert.match(r.output, /"status" must be one of/);
  });

  it('caps the mailbox at MAX_MAILBOX, dropping the oldest', async () => {
    for (let i = 0; i < MAX_MAILBOX + 2; i++) {
      await sendMessageTool.execute({ to: 'carol', content: `m${i}`, summary: `s${i}` }, ctx());
    }
    assert.equal(mailboxLength('carol'), MAX_MAILBOX);
    assert.equal(peekMailbox('carol')[0].content, 'm2');
  });

  it('a throwing notifier never breaks delivery', async () => {
    registerMailboxNotifier('dave', () => { throw new Error('boom'); });
    const r = await sendMessageTool.execute({ to: 'dave', content: 'hello', status: 'proactive' }, ctx());
    assert.ok(!r.isError);
    assert.equal(mailboxRevision('dave'), 1);
    assert.equal(peekMailbox('dave')[0].status, 'proactive');
  });
});

import { findMember, type TeamFile } from '../src/tools/team-team-member';
describe('team findMember', () => {
  it('resolves direct, deterministic id, and misses', () => {
    const team = { name: 't1', leadAgentId: 'lead', members: [{ name: 'ann', agentId: 'opaque-1' }] } as unknown as TeamFile;
    assert.equal(findMember(team, 'opaque-1')?.name, 'ann');
    assert.equal(findMember(team, 'ann@t1')?.name, 'ann');
    assert.equal(findMember(team, 'ann@other'), undefined);
    assert.equal(findMember(team, 'nobody'), undefined);
  });
});

import { taskKillTool } from '../src/tools/task-kill';
describe('task_kill input validation', () => {
  it('rejects a non-boolean interrupt', async () => {
    const pm = { list: () => [], getStatus: () => undefined } as unknown as ToolContext['processManager'];
    const r = await taskKillTool.execute({ task_id: 't1', interrupt: 'yes' }, { cwd: process.cwd(), processManager: pm } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /"interrupt" must be a boolean/);
  });
});
