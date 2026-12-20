import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { TOOL_RESULT_STATES } from '../src/message-display';
import type { ToolResult } from '../src/types';

// ===========================================================================
// U006-w84 — ToolResult `behavior: 'ask'` recoverable-validation render state.
//
// Parity with the reference's FileEditTool `behavior: 'ask' | 'error'` split: a
// recoverable validation failure (fix-and-retry) is classified distinctly from a
// fatal error so a frontend/transcript can present an "ask and retry" affordance
// instead of a hard stop. classifyToolResultState gains an `ask` state that wins
// over a plain `isError` but loses to the cancel/reject/interrupt markers.
// ===========================================================================

describe('U006-w84 — classifyToolResultState: behavior:ask recoverable state', () => {
  it('registers `ask` as a known tool-result state', () => {
    assert.ok(TOOL_RESULT_STATES.includes('ask'));
  });

            });
