import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { mapChildToSubagentEvent, type RelayMessage } from '../src/tools/subagent-relay';
import type { EngineEvent } from '../src/types';

const map = (e: EngineEvent) => mapChildToSubagentEvent(e, 'agent-1', 2);

/* ---------------------------------------------------------------- *
 * mapChildToSubagentEvent — relay-policy parity
 * ---------------------------------------------------------------- */
describe('mapChildToSubagentEvent — parity hardening', () => {
  // FIX 1: error events are surfaced live (previously dropped → returned null).
  it('relays error events as a dedicated error activity', () => {
    const r = map({ type: 'error', error: 'boom failed' });
    assert.ok(r, 'error event must be relayed, not dropped');
    assert.equal(r.type, 'subagent_progress');
    assert.equal(r.type === 'subagent_progress' && r.activity, 'error');
    assert.equal(r.type === 'subagent_progress' && r.detail, '⚠ boom failed');
    assert.equal(r.type === 'subagent_progress' && r.nodeId, 'agent-1');
    assert.equal(r.type === 'subagent_progress' && r.depth, 2);
  });

  it('collapses whitespace inside a relayed error message', () => {
    const r = map({ type: 'error', error: 'line one\n   line two' });
    assert.equal(r?.type === 'subagent_progress' && r.detail, '⚠ line one line two');
  });

  it('drops an empty / whitespace-only error', () => {
    assert.equal(map({ type: 'error', error: '' }), null);
    assert.equal(map({ type: 'error', error: '   \n\t' }), null);
  });

  // FIX 2: whitespace-only text/thinking deltas are dropped (blank roster flicker)
  // while non-whitespace deltas still relay their RAW text (spacing preserved).
  it('drops whitespace-only text/thinking deltas', () => {
    assert.equal(map({ type: 'text_delta', text: '   ' }), null);
    assert.equal(map({ type: 'text_delta', text: '\n\t ' }), null);
    assert.equal(map({ type: 'thinking_delta', text: '  ' }), null);
  });

  it('preserves raw (untrimmed) text for a non-blank delta', () => {
    const r = map({ type: 'text_delta', text: ' hello ' });
    // The drop decision trims, but the relayed detail must keep the original spacing.
    assert.equal(r?.type === 'subagent_progress' && r.detail, ' hello ');
  });
});

/* ---------------------------------------------------------------- *
 * createSubagentRelay — routing / ordering / lifecycle / dead-letters
 * ---------------------------------------------------------------- */
