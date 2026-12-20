import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import type { Message } from '../src/types';

import { extractFilesModified } from '../src/conversation-summary';

// ---------------------------------------------------------------------------
// GAP 1 (functional fix): extractFilesModified must resolve the mutated path
// from `notebook_path` / `path`, not only `file_path`. The real notebook_edit
// tool writes `notebook_path`. RED on old code: the file was never recorded.
// ---------------------------------------------------------------------------
describe('extractFilesModified — notebook_path / path resolution', () => {
  it('records notebook_edit files that use notebook_path (not file_path)', () => {
    const messages: Message[] = [
      { role: 'assistant', content: null, tool_calls: [
        { id: '1', type: 'function', function: { name: 'notebook_edit', arguments: '{"notebook_path":"/tmp/real.ipynb","new_source":"x"}' } },
      ] },
    ];
    const files = extractFilesModified(messages);
    // RED on old implementation (only read file_path): size 0, no entry.
    assert.ok(files.has('/tmp/real.ipynb'));
    assert.equal(files.size, 1);
  });

  it('records a mutating tool that uses the `path` key', () => {
    const messages: Message[] = [
      { role: 'assistant', content: null, tool_calls: [
        { id: '1', type: 'function', function: { name: 'file_write', arguments: '{"path":"/tmp/via-path.ts"}' } },
      ] },
    ];
    const files = extractFilesModified(messages);
    assert.ok(files.has('/tmp/via-path.ts'));
  });

  it('still prefers file_path when present (superset preserved)', () => {
    const messages: Message[] = [
      { role: 'assistant', content: null, tool_calls: [
        { id: '1', type: 'function', function: { name: 'file_edit', arguments: '{"file_path":"/tmp/a.ts","path":"/tmp/other.ts"}' } },
      ] },
    ];
    const files = extractFilesModified(messages);
    assert.ok(files.has('/tmp/a.ts'));
    assert.ok(!files.has('/tmp/other.ts'));
  });

  it('ignores a non-string path value', () => {
    const messages: Message[] = [
      { role: 'assistant', content: null, tool_calls: [
        { id: '1', type: 'function', function: { name: 'file_edit', arguments: '{"file_path":123}' } },
      ] },
    ];
    assert.equal(extractFilesModified(messages).size, 0);
  });
});

// ---------------------------------------------------------------------------
// GAP 2: estimateMessageTokens — per-message token cost for budgeting.
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// GAP 3: dropOrphanedToolResults — remove tool results whose assistant call
// is absent from the window (provider-breaking after truncation).
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// GAP 4: selectRecentWithinBudget — recent-tail selection under a token budget,
// never empty, pinned turns, tool-pair repair at the boundary.
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// GAP 5: buildTruncationMarker — marker string for elided messages.
// ---------------------------------------------------------------------------
