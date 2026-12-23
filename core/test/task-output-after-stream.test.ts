import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { resultAfterStream } from '../src/tools/task-output-after-stream';

describe('resultAfterStream', () => {
  it('a tool that streamed nothing writes its whole result', () => {
    assert.equal(resultAfterStream('all of it', undefined), 'all of it');
    assert.equal(resultAfterStream('all of it', '  \n'), 'all of it');
  });
  it('a result that repeats the stream adds only its tail', () => {
    assert.equal(resultAfterStream('a\nb\nExit code: 1', 'a\nb\n'), 'Exit code: 1');
    assert.equal(resultAfterStream('\na\nb', 'a\nb'), '');
  });
  it('a result that differs from the stream is written whole', () => {
    assert.equal(resultAfterStream('(output truncated)\nb', 'a\nb'), '(output truncated)\nb');
  });
});
