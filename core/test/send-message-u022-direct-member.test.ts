/**
 * U022 — user-facing `@agent-name message` direct-message delivery.
 *
 * Parity with the reference's utils/directMemberMessage.ts (sendDirectMemberMessage):
 * the human hands a message straight to a named teammate's mailbox, bypassing the
 * model. `deliverDirectMemberMessage` is the real delivery leg (the pure parser
 * lives in common/src/direct-member-mode.ts). It reuses the canonical in-session
 * transport (enqueue + the mailbox), so a delivered message is drained exactly like
 * a model-sent plain-text DM, classified as a `user` source (sent as the lead).
 *
 * Red-green: `deliverDirectMemberMessage` does not exist before the change (import
 * fails); the result discriminants (success / unknown_recipient / no_team_context)
 * encode the behavior that discriminates the fix from "always queue".
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { deliverDirectMemberMessage, registerMailboxNotifier, pollMailbox, resetAllMailboxes, classifyMessageSource, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { teamCreateTool, resetTeam, registerTeamMember } from '../src/tools/team';
import type { ToolContext } from '../src/types';

describe('U022 deliverDirectMemberMessage — user @name fast path', () => {
  beforeEach(() => { resetTeam(); resetAllMailboxes(); });
  afterEach(() => { resetTeam(); resetAllMailboxes(); });

          it('cannot direct-message the lead/self through this path', () => {
    registerMailboxNotifier('worker', () => {});
    const r = deliverDirectMemberMessage(TEAM_LEAD_NAME, 'note to self');
    assert.equal(r.success, false);
    if (!r.success) assert.equal(r.error, 'unknown_recipient');
  });

    });
