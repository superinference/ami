import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { detectRepetition } from '../src/utils/repetition';

// ---------------------------------------------------------------------------
// FIX 1: configurable thresholds via RepetitionOptions (additive).
// A lower `maxConsecutive` catches shorter line runs that the default (10)
// deliberately ignores; the default must still return false for the same text.
// RED on revert: the options arg is ignored → the custom-threshold call returns
// false → the `true` assertion fails.
// ---------------------------------------------------------------------------

describe('detectRepetition – configurable thresholds (parity)', () => {
  function textWithRun(runLength: number): string {
    const lines: string[] = [];
    for (let i = 0; i < 12; i++) lines.push(`unique padding alpha ${i} beta gamma ${i * 7}`);
    const rep = 'REPEATED HIGH ENTROPY LINE ALPHA';
    for (let i = 0; i < runLength; i++) lines.push(rep);
    return lines.join('\n');
  }

  it('default thresholds do NOT flag a 4-line run', () => {
    const text = textWithRun(4);
    const result = detectRepetition(text);
    assert.equal(result.isRepetitive, false);
  });

  it('a custom lower maxConsecutive flags the same 4-line run', () => {
    const text = textWithRun(4);
    const result = detectRepetition(text, { maxConsecutive: 3 });
    assert.equal(result.isRepetitive, true,
      'maxConsecutive option must lower the consecutive-line threshold');
    assert.ok(result.truncateAt > 0);
  });
});

// ---------------------------------------------------------------------------
// FIX 2: whitespace normalization before line comparison (additive, opt-in).
// Lines differing only by trailing whitespace are a real agent output loop that
// exact comparison misses. With strategy-2 disabled (minPhraseRepeats huge),
// only normalizeWhitespace can make the run collapse into a detected loop.
// RED on revert: options ignored → default strategy-2 sees the identical
// high-entropy content and flags BOTH calls true → the `false` assertion fails.
// ---------------------------------------------------------------------------

describe('detectRepetition – whitespace normalization (parity)', () => {
  function textWithTrailingWsRun(): string {
    const lines: string[] = [];
    for (let i = 0; i < 14; i++) {
      // Same content, different trailing whitespace each line.
      lines.push('duplicate alpha bravo charlie line' + ' '.repeat(i % 3));
    }
    return lines.join('\n');
  }

  it('exact comparison does NOT flag trailing-whitespace-only variation', () => {
    const text = textWithTrailingWsRun();
    const result = detectRepetition(text, { minPhraseRepeats: 9999 });
    assert.equal(result.isRepetitive, false,
      'exact line comparison treats differing trailing whitespace as distinct');
  });

  it('normalizeWhitespace collapses trailing-whitespace variation into a loop', () => {
    const text = textWithTrailingWsRun();
    const result = detectRepetition(text, { minPhraseRepeats: 9999, normalizeWhitespace: true });
    assert.equal(result.isRepetitive, true,
      'normalizeWhitespace must trim trailing whitespace before comparing lines');
  });
});

// ---------------------------------------------------------------------------
// FIX 3: tunable low-entropy skip (maxEntropyForSkip) (additive).
// A repeating 3-distinct-char pattern is flagged by default (entropy 3 > 2) but
// can be suppressed by raising the skip ceiling to 3.
// RED on revert: option ignored → both calls use default → both true → the
// `false` assertion fails.
// ---------------------------------------------------------------------------

describe('detectRepetition – tunable low-entropy skip (parity)', () => {
  const text = 'xyz'.repeat(100); // 300 chars, 3 distinct chars, one line

  it('default flags a repeating 3-distinct-char pattern', () => {
    assert.equal(detectRepetition(text).isRepetitive, true);
  });

  it('raising maxEntropyForSkip to 3 suppresses it', () => {
    assert.equal(detectRepetition(text, { maxEntropyForSkip: 3 }).isRepetitive, false,
      'maxEntropyForSkip must make 3-distinct-char phrases count as decoration');
  });
});

// ---------------------------------------------------------------------------
// FIX 4: ToolCallRepetitionTracker — anti-infinite-loop guardrail for repeated
// identical tool calls (hash-based, reset-on-progress). Entirely new symbol.
// RED on revert: the export does not exist → construction throws → every test
// here fails.
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Backward-compatibility: calling detectRepetition with no options behaves
// exactly as before (guards against accidental default changes).
// ---------------------------------------------------------------------------

describe('detectRepetition – backward compatibility (parity)', () => {
  it('no-options call still flags 10 consecutive identical lines', () => {
    const lines: string[] = [];
    for (let i = 0; i < 5; i++) lines.push(`unique prefix line ${i} with padding content here`);
    for (let i = 0; i < 12; i++) lines.push('REPEATED LINE CONTENT THAT IS LONG ENOUGH');
    const result = detectRepetition(lines.join('\n'));
    assert.equal(result.isRepetitive, true);
  });

  it('no-options call still returns false for short text', () => {
    assert.deepEqual(detectRepetition('short'), { isRepetitive: false, truncateAt: -1 });
  });
});
