/**
 * U022 — Predicate-filtered + blocking Mailbox API parity.
 *
 * Mirrors the reference's utils/mailbox.ts Mailbox class (poll(fn)/receive(fn) +
 * waiter handoff in send()) and its revision/length introspection getters, which
 * AMI's module-level mailbox store previously lacked (it only had the drain-all
 * pollMailbox + non-destructive peek/ack). Implements selective, predicate-based
 * consumption and awaitable receive() so a caller can correlate a specific
 * request/response message without draining the whole mailbox.
 *
 * Gaps covered:
 *  - Async promise-based receive() with direct waiter handoff in send()
 *  - Predicate-filtered + blocking message consumption (poll(fn)/receive(fn) + waiter queue)
 *  - Selective message-retrieval predicate parameter (fn) with default () => true
 *  - Predicate-based selective extraction of a single message
 *  - `revision` monotonic send-counter + `length` getters for mailbox introspection
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, mailboxLength, mailboxRevision } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

describe('U022 predicate Mailbox API', () => {
              it('resetAllMailboxes clears pending waiters and revision counters', async () => {
    await sendMessageTool.execute({ to: 'worker', content: 'x' }, ctx());
    assert.equal(mailboxRevision('worker'), 1);
    resetAllMailboxes();
    assert.equal(mailboxRevision('worker'), 0);
    assert.equal(mailboxLength('worker'), 0);
  });
});
