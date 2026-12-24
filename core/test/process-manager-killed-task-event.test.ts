import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  formatBackgroundCompletionNote, formatBackgroundOutputDeltaNote,
} from '../src/process-manager-killed-task-event';

describe('process-manager-killed-task-event', () => {
  it('formatBackgroundCompletionNote uses summary or a built one', () => {
    const withSummary = formatBackgroundCompletionNote({
      taskId: 't1', description: 'ls', status: 'completed', exitCode: 0, summary: 'did it', outputPath: '/o',
    } as never);
    assert.match(withSummary, /"t1" did it\./);
    assert.match(withSummary, /Output file: \/o\./);
    const built = formatBackgroundCompletionNote({
      taskId: 't2', description: 'x', status: 'failed', exitCode: 2,
    } as never);
    assert.doesNotMatch(built, /Output file/);
    assert.match(built, /task_output\(\{ task_id: "t2" \}\)/);
  });

  it('formatBackgroundOutputDeltaNote', () => {
    const plain = formatBackgroundOutputDeltaNote({
      taskId: 't', description: 'd', kind: 'bash', output: 'a\n\n', reset: false, bytesOmitted: 0,
    });
    assert.equal(plain, '[Background task "t" (d) new output:\na]');
    const both = formatBackgroundOutputDeltaNote({
      taskId: 't', description: 'd', kind: 'bash', output: 'b', reset: true, bytesOmitted: 2048,
    });
    assert.match(both, /truncated\/rotated/);
    assert.match(both, /earlier .* of this delta omitted/);
  });
});
