/**
 * U022 wave-71 additions to the teammate send_message subsystem. Each block maps to
 * a confirmed the reference parity gap:
 *
 *  - Multi-subscriber mailbox change signal (subscribeMailbox) — utils/mailbox.ts
 *    `Mailbox.subscribe` (createSignal), coexisting with AMI's single eager notifier.
 *  - Idempotent graceful-shutdown handshake (hasOutstandingShutdownRequest + guard) —
 *    utils/swarm/backends/InProcessBackend.ts `terminate()` early-return on an already
 *    set `shutdownRequested` flag, resolved by the shutdown_response.
 *  - Two-tier prioritized mailbox drain (drainMailboxPrioritized) —
 *    utils/swarm/inProcessRunner.ts scan order: shutdown_request first, then team-lead
 *    messages, then peer FIFO (anti-starvation).
 *  - toAutoClassifierInput — tools/SendMessageTool/SendMessageTool.ts compact
 *    per-message-type natural-language projection for the permission auto-classifier.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, registerMailboxNotifier, notifyMailbox, drainMailboxPrioritized, hasOutstandingShutdownRequest, purgeMailbox, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

// ---------------------------------------------------------------------------
// Multi-subscriber change signal (subscribe/emit)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Idempotent graceful-shutdown handshake
// ---------------------------------------------------------------------------
describe('U022-w71 idempotent shutdown handshake', () => {
    it('the shutdown_response resolves the handshake so a fresh request can be opened', async () => {
    await sendMessageTool.execute(
      { to: 'worker', content: '{"type":"shutdown_request"}' }, ctx());
    assert.equal(hasOutstandingShutdownRequest('worker'), true);

    // The teammate "worker" rejects (continues working); its response closes the handshake.
    const resp = await sendMessageTool.execute(
      { to: TEAM_LEAD_NAME, content: '{"type":"shutdown_response","requestId":"shutdown-1@worker","approve":false,"reason":"still busy"}' },
      ctx('worker'),
    );
    assert.equal(resp.isError, undefined);
    assert.equal(hasOutstandingShutdownRequest('worker'), false, 'response must clear the outstanding flag');

    // A later shutdown_request to the same teammate is now allowed again.
    const again = await sendMessageTool.execute(
      { to: 'worker', content: '{"type":"shutdown_request"}' }, ctx());
    assert.doesNotMatch(again.output, /idempotent/);
    assert.equal(hasOutstandingShutdownRequest('worker'), true);
  });

  it('purge clears an outstanding shutdown-request flag', async () => {
    await sendMessageTool.execute({ to: 'worker', content: '{"type":"shutdown_request"}' }, ctx());
    assert.equal(hasOutstandingShutdownRequest('worker'), true);
    purgeMailbox('worker');
    assert.equal(hasOutstandingShutdownRequest('worker'), false);
  });
});

// ---------------------------------------------------------------------------
// Two-tier prioritized mailbox drain
// ---------------------------------------------------------------------------
describe('U022-w71 drainMailboxPrioritized (anti-starvation ordering)', () => {
  async function seed(from: string, content: string, agentId?: string) {
    // Each goes to "lead" so we control one mailbox; sender identity varies.
    await sendMessageTool.execute({ to: 'lead', content, summary: 's' }, ctx(agentId));
    return from;
  }

    it('is a no-op-shaped short-circuit for an empty or single-message mailbox', async () => {
    assert.deepEqual(drainMailboxPrioritized('nobody'), []);
    await sendMessageTool.execute({ to: 'solo', content: 'only', summary: 's' }, ctx('p1'));
    const one = drainMailboxPrioritized('solo');
    assert.equal(one.length, 1);
    assert.equal(one[0].content, 'only');
  });

  it('preserves membership — same messages as a raw drain, only reordered', async () => {
    await sendMessageTool.execute({ to: 'lead', content: 'a', summary: 's' }, ctx('p1'));
    await sendMessageTool.execute({ to: 'lead', content: '{"type":"shutdown_request"}' }, ctx('p2'));
    const drained = drainMailboxPrioritized('lead');
    const contents = new Set(drained.map(m => m.content));
    assert.equal(drained.length, 2);
    assert.ok(contents.has('a'));
    assert.ok([...contents].some(c => c.includes('shutdown_request')));
  });
});

// ---------------------------------------------------------------------------
// toAutoClassifierInput
// ---------------------------------------------------------------------------
