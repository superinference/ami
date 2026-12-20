import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, registerMailboxNotifier, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

describe('send_message parity — recipient resolution & self-send', () => {
  beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
  afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

  // -------------------------------------------------------------------------
  // FIX 1: recipient-name normalization (trim). A padded name must resolve to
  // the real teammate, not a dead whitespace-keyed mailbox; " * " must still be
  // recognized as broadcast. RED without the trim: the message is queued under
  // the padded key and the real mailbox stays empty (and " * " is treated as a
  // literal recipient, not a broadcast).
  // -------------------------------------------------------------------------
  describe('FIX 1 — recipient name is trimmed before resolution', () => {
        it('does not warn "unreachable" for a padded name of a live agent', async () => {
      registerMailboxNotifier('worker', () => {});
      const r = await sendMessageTool.execute({ to: ' worker ', content: 'hi' }, ctx());
      // Fix: trimmed 'worker' is reachable → no warning. Revert: ' worker ' is
      // not reachable while a notifier is live → warning appears.
      assert.ok(!r.output.includes('not a known/live agent'), r.output);
    });

      });

  // -------------------------------------------------------------------------
  // FIX 2: self-send guard. Addressing your own identity is a no-op echo; the
  // sender can be named by its trusted name or its raw agentId, and the target
  // resolves to either. RED without the guard: the message is queued into the
  // sender's own mailbox and no error is returned.
  // -------------------------------------------------------------------------
  describe('FIX 2 — cannot send a message to yourself', () => {
            it('rejects a self-send even when addressed with surrounding whitespace', async () => {
      // Combines FIX 1 + FIX 2: the trimmed name equals the sender.
      const r = await sendMessageTool.execute({ to: '  agent-5 ', content: 'loop' }, ctx('agent-5'));
      assert.ok(r.isError, r.output);
      assert.match(r.output, /cannot send a message to yourself/);
    });

        it('does not treat a broadcast as a self-send', async () => {
      await sendMessageTool.execute({ to: 'peer', content: 'seed' }, ctx('agent-5'));
      const r = await sendMessageTool.execute({ to: '*', content: 'all' }, ctx('agent-5'));
      assert.equal(r.isError, undefined);
      assert.match(r.output, /Broadcast sent|No teammates/);
    });
  });
});
