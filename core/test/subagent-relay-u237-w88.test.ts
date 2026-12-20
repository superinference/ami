import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { resolveEnableSummarization } from '../src/tools/subagent-relay';

/* ---------------------------------------------------------------- *
 * U237 / w88 — GAP 1: idle-teammate lifecycle state
 *
 * Parity: the reference's TeamCreateTool prompt treats a teammate going idle
 * after a turn as a first-class, NON-error waiting state — an idle teammate can
 * still receive messages and must not be treated as an error or as done/gone.
 * The relay models this with a non-terminal 'idle' state distinct from the
 * terminal 'completed'/'failed' states.
 * ---------------------------------------------------------------- */
/* ---------------------------------------------------------------- *
 * U237 / w88 — GAP 2: spawn-vs-resume invocation accounting +
 * once-per-invocation sparse-edge emission.
 *
 * Parity: the reference's agentContext carries invokingRequestId +
 * invocationKind ('spawn'|'resume') and consumeInvokingRequestId() returns the
 * id EXACTLY ONCE per spawn/resume boundary (a sparse edge), undefined
 * thereafter — so a parent->child invocation graph can be reconstructed and a
 * fresh spawn distinguished from a relay/resume.
 * ---------------------------------------------------------------- */
/* ---------------------------------------------------------------- *
 * U237 / w88 — GAP 3: enableSummarization knob for background/resumed agents.
 *
 * Parity: the reference gates progress-summary generation on
 * enableSummarization = isCoordinatorMode() || isForkSubagentEnabled() ||
 * getSdkAgentProgressSummariesEnabled(). AMI keeps summaries ON by default
 * (superset — never regress) but exposes an explicit disable knob, and the
 * three coordinator/fork/sdk mode flags force-enable regardless.
 * ---------------------------------------------------------------- */
describe('resolveEnableSummarization — progress-summary knob (U237)', () => {
  it('defaults to enabled (AMI superset — summaries on by default)', () => {
    assert.equal(resolveEnableSummarization({}), true);
  });

  it('is disabled by an explicit off/0/false/no', () => {
    assert.equal(resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'off' }), false);
    assert.equal(resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: '0' }), false);
    assert.equal(resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'false' }), false);
    assert.equal(resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'no' }), false);
  });

  it('coordinator / fork / sdk mode flags force-enable even over an explicit off', () => {
    assert.equal(
      resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'off', AMI_COORDINATOR_MODE: '1' }),
      true,
    );
    assert.equal(resolveEnableSummarization({ AMI_FORK_SUBAGENT: '1' }), true);
    assert.equal(resolveEnableSummarization({ AMI_SDK_PROGRESS_SUMMARIES: 'true' }), true);
  });

  it('an explicit on wins over nothing', () => {
    assert.equal(resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'on' }), true);
  });

  it('a disabled knob with mode flags off stays disabled', () => {
    assert.equal(
      resolveEnableSummarization({ AMI_SUBAGENT_SUMMARIES: 'false', AMI_FORK_SUBAGENT: '0' }),
      false,
    );
  });
});
