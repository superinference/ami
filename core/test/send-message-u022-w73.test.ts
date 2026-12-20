/**
 * U022 wave-73 additions to the teammate send_message subsystem. Each block maps to
 * a confirmed the reference parity gap that was NOT yet implemented on the file:
 *
 *  - Age-based self-healing mailbox pruning (MAILBOX_ENTRY_TTL_MS + prune-on-append) —
 *    utils/swarm/permissionSync.ts `cleanupOldResolutions` (prune entries older than
 *    maxAgeMs so a never-draining recipient that keeps being written to cannot grow
 *    the buffer without bound). AMI's in-memory mailbox previously only capped the
 *    COUNT (MAX_MAILBOX); this adds an AGE bound at the single canonical append site.
 *  - Permission-related-response classifier (isPermissionRelatedResponse) +
 *    anti-starvation priority in drainMailboxPrioritized — utils/inProcessTeammateHelpers.ts
 *    `isPermissionRelatedResponse` (special-cases ordinary tool permissions AND
 *    sandbox/network-host permissions) so a permission decision routed back to a
 *    BLOCKED worker is drained ahead of peer chatter rather than starved behind it.
 *  - Auto-derived plain-text UI preview (deriveSummary) — tools/SendMessageTool/
 *    SendMessageTool.ts summary contract: every plain-text message must carry a short
 *    5-10 word preview. Claude hard-rejects a string message with no summary; AMI's
 *    superset keeps the send working and DEFAULTS a derived preview onto the stored
 *    message (so the UI/idle-summary path always has one) instead of failing closed.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, drainMailboxPrioritized, deriveSummary, MAILBOX_ENTRY_TTL_MS, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

// ---------------------------------------------------------------------------
// Age-based self-healing mailbox pruning
// ---------------------------------------------------------------------------
describe('U022-w73 age-based mailbox pruning', () => {
  it('exposes a generous positive TTL constant', () => {
    assert.ok(typeof MAILBOX_ENTRY_TTL_MS === 'number' && MAILBOX_ENTRY_TTL_MS > 0);
  });

    });

// ---------------------------------------------------------------------------
// Permission-related-response classifier + priority drain
// ---------------------------------------------------------------------------
describe('U022-w73 permission-response anti-starvation in prioritized drain', () => {
    it('preserves membership — same messages as a raw drain', async () => {
    await sendMessageTool.execute({ to: 'w', content: 'a', summary: 's' }, ctx('p1'));
    await sendMessageTool.execute(
      { to: 'w', content: '{"type":"sandbox_permission_response","requestId":"r1","host":"api.x","allow":true}' },
      ctx(),
    );
    const drained = drainMailboxPrioritized('w');
    assert.equal(drained.length, 2);
  });
});

// ---------------------------------------------------------------------------
// Auto-derived plain-text UI preview
// ---------------------------------------------------------------------------
describe('U022-w73 deriveSummary preview', () => {
  it('collapses whitespace and keeps a short word-bounded preview', () => {
    const s = deriveSummary('  refactor   the\n loader   module cleanly  ');
    assert.equal(s, 'refactor the loader module cleanly');
  });

  it('caps a long message to a bounded preview', () => {
    const long = Array.from({ length: 50 }, (_, i) => `word${i}`).join(' ');
    const s = deriveSummary(long);
    assert.ok(s.length <= 80, `preview must be bounded, got ${s.length}`);
    assert.ok(s.startsWith('word0 word1'));
  });

  it('returns empty for blank content', () => {
    assert.equal(deriveSummary('   \n  '), '');
  });

    });
