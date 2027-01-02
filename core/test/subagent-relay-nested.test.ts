import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { mapChildToSubagentEvent } from '../src/tools/subagent-relay-map-child-to-subagent-event';
import type { EngineEvent } from '../src/types';

describe('what an agent relays about its own agents', () => {
  it('goes up unchanged, naming the nested agent and its depth', () => {
    const events: EngineEvent[] = [
      { type: 'subagent_start', nodeId: 'zeta-inner', depth: 2, prompt: 'zeta' },
      { type: 'subagent_progress', nodeId: 'zeta-inner', depth: 2, activity: 'text', detail: 'zeta' },
      { type: 'subagent_result', nodeId: 'zeta-inner', depth: 2, ok: true, summary: 'zeta' },
    ] as EngineEvent[];
    for (const event of events) assert.deepEqual(mapChildToSubagentEvent(event, 'zeta-outer', 1), event);
  });
});
