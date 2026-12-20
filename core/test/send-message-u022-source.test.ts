import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, registerMailboxNotifier, classifyMessageSource, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

// ---------------------------------------------------------------------------
// U022 — typed MessageSource classification (parity with the reference's mailbox
// Message.source). Lets a consumer route by origin without re-parsing content.
// ---------------------------------------------------------------------------

describe('classifyMessageSource', () => {
  it('classifies plain text from the lead/main session as "user"', () => {
    assert.equal(classifyMessageSource('hello team', TEAM_LEAD_NAME), 'user');
  });

  it('classifies plain text from a non-lead agent as "teammate"', () => {
    assert.equal(classifyMessageSource('working on it', 'researcher'), 'teammate');
  });

  it('classifies work-lifecycle control messages as "task"', () => {
    assert.equal(
      classifyMessageSource(JSON.stringify({ type: 'task_assignment', taskId: '1', subject: 'do x' }), TEAM_LEAD_NAME),
      'task',
    );
    assert.equal(
      classifyMessageSource(JSON.stringify({ type: 'idle_notification', idleReason: 'available' }), 'worker'),
      'task',
    );
  });

  it('classifies other structured control messages as "system"', () => {
    for (const content of [
      JSON.stringify({ type: 'shutdown_request', requestId: 'r1' }),
      JSON.stringify({ type: 'plan_approval_response', requestId: 'p1', approve: true }),
      JSON.stringify({ type: 'permission_request', requestId: 'x1', tool: 'bash', description: 'rm' }),
      JSON.stringify({ type: 'mode_set_request', mode: 'ask' }),
    ]) {
      assert.equal(classifyMessageSource(content, 'worker'), 'system', content);
    }
  });

  it('treats a malformed structured payload as plain text (falls back by sender)', () => {
    // A recognized discriminator with a bad payload is never enqueued by execute(),
    // but the classifier must not crash on it — it falls back to the sender rule.
    assert.equal(classifyMessageSource('{"type":"mode_set_request"}', 'worker'), 'teammate');
  });
});

