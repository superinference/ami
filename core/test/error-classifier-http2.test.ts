/** A server that closes an HTTP/2 stream to make the client slow down is retried, not reported as an unknown error. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { APICallError } from 'ai';

import { classifyError } from '../src/error-classifier';

const closed = 'Cannot connect to API: Stream closed with error code NGHTTP2_ENHANCE_YOUR_CALM';

describe('closed HTTP/2 streams', () => {
  it('are retried after a delay, whether thrown by the SDK or read back as text', () => {
    const thrown = new APICallError({ message: closed, url: 'https://api.example.com', requestBodyValues: {} });
    for (const error of [thrown, closed, 'Stream closed with error code NGHTTP2_INTERNAL_ERROR', 'ERR_HTTP2_STREAM_ERROR', 'Cannot connect to API: other side closed']) {
      const classified = classifyError(error);
      assert.deepEqual([classified.category, classified.retryable], ['network_error', true], String(error));
      assert.ok((classified.suggestedDelay ?? 0) > 0);
    }
  });

  it('wait longer when the server asked for calm', () => {
    assert.ok(classifyError(closed).suggestedDelay! > classifyError('ECONNRESET').suggestedDelay!);
  });
});
