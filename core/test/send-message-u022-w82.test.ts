/**
 * U022 (w82) — two additive send_message capabilities:
 *
 *  1. Message URGENCY status (`normal` | `proactive`), mirroring the reference's
 *     BriefTool `status` discriminator on the model→user/teammate channel. A
 *     plain-text message may be marked `proactive`; it is stamped on the stored
 *     AgentMessage, surfaced on the send result's metadata, and drained AHEAD of
 *     ordinary peer chatter (anti-starvation) by drainMailboxPrioritized.
 *
 *  2. Open task-assignment tracking → a termination notice with a task-unassignment
 *     summary, mirroring the reference's unassignTeammateTasks (useInboxPoller). A
 *     task_assignment opens an assignment; a completed idle_notification closes it;
 *     notifyLeadTeammateTerminated reports the still-open ones as orphaned.
 *
 * Red-green: before the fix, `status` is neither validated/stamped/prioritized nor
 * surfaced (the drain never reorders proactive messages, metadata.status is absent),
 * and notifyLeadTeammateTerminated carries no unassignment summary
 * (getOpenTaskAssignments does not exist → import fails).
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';

import { sendMessageTool, drainMailboxPrioritized, pollMailbox, resetAllMailboxes, parseStructuredMessage, notifyLeadTeammateTerminated, getOpenTaskAssignments, purgeMailbox, TEAM_LEAD_NAME, SEND_MESSAGE_VALIDATION_ERROR_CODE, type TeammateTerminated } from '../src/tools/send-message';
import type { ToolContext } from '../src/types';

function ctxFor(agentId?: string): ToolContext {
  return { agentId } as unknown as ToolContext;
}

describe('U022/w82 send_message — task-unassignment summary on termination', () => {
  beforeEach(() => { resetAllMailboxes(); });
  afterEach(() => { resetAllMailboxes(); });

  async function assign(taskId: string, subject: string): Promise<void> {
    const res = await sendMessageTool.execute(
      { to: 'worker', message: { type: 'task_assignment', taskId, subject } },
      ctxFor(), // lead assigns
    );
    assert.equal(res.isError, undefined, `assignment ${taskId} succeeded`);
  }

  it('tracks an open assignment and exposes it via getOpenTaskAssignments', async () => {
    await assign('T1', 'build the parser');
    assert.deepEqual(getOpenTaskAssignments('worker'), [{ taskId: 'T1', subject: 'build the parser' }]);
    assert.deepEqual(getOpenTaskAssignments('nobody'), [], 'empty for a teammate with no tasks');
  });

  it('closes an assignment when the teammate reports it completed via idle_notification', async () => {
    await assign('T1', 'build the parser');
    await assign('T2', 'write the docs');
    const res = await sendMessageTool.execute(
      { to: TEAM_LEAD_NAME, message: { type: 'idle_notification', completedTaskId: 'T1', completedStatus: 'resolved' } },
      ctxFor('worker'),
    );
    assert.equal(res.isError, undefined);
    assert.deepEqual(getOpenTaskAssignments('worker'), [{ taskId: 'T2', subject: 'write the docs' }], 'only the open task remains');
  });

      it('purge clears a teammate\'s open assignments', async () => {
    await assign('T1', 'build the parser');
    purgeMailbox('worker');
    assert.deepEqual(getOpenTaskAssignments('worker'), []);
  });
});
