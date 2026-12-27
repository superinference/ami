import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { MemoryGate } from '../src/superinference/memory-gate';
import type { CriticDecision } from '../src/superinference/types';

const approve = (score: number): CriticDecision => ({ approved: true, score });

describe('MemoryGate records a persistence failure that is not an Error', () => {
  it('keeps the thrown value as the message, with no code prefix', () => {
    const gate = new MemoryGate();
    gate.gate('q', 'r', approve(0.9), 0.5, 1);
    assert.doesNotThrow(() => gate.persistTo({ saveMemory() { throw 'store offline'; } } as never, 'task'));
    assert.equal(gate.getConsolidationStatus().lastError, 'store offline');
  });

  it('an Error without a code is recorded by its message alone', () => {
    const gate = new MemoryGate();
    gate.gate('q', 'r', approve(0.9), 0.5, 1);
    gate.persistTo({ saveMemory() { throw new Error('quota'); } } as never, 'task');
    assert.equal(gate.getConsolidationStatus().lastError, 'quota');
  });
});
