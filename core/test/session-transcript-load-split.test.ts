import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  SKIP_PRECOMPACT_THRESHOLD,
  TRANSCRIPT_READ_CHUNK_SIZE,
  readTranscriptForLoad,
} from '../src/session-transcript-load';

describe('session-transcript-load (split module)', () => {
  it('exports the chunked-reader size knobs unchanged', () => {
    assert.equal(TRANSCRIPT_READ_CHUNK_SIZE, 1024 * 1024);
    assert.equal(SKIP_PRECOMPACT_THRESHOLD, 5 * 1024 * 1024);
  });

  it('readTranscriptForLoad returns empty for a missing path', () => {
    const res = readTranscriptForLoad('/nonexistent/session-transcript-load-split.jsonl');
    assert.deepEqual(res, { lines: [], boundaryStartOffset: 0, hasPreservedSegment: false });
  });
});