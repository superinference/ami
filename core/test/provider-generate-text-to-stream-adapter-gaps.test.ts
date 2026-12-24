import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  identifyGateway, isStaleConnectionError, envStreamIdleTimeoutMs, DEFAULT_STREAM_IDLE_TIMEOUT_MS,
  parseMaxTokensContextOverflowError,
} from '../src/provider-generate-text-to-stream-adapter';

describe('provider-generate-text-to-stream-adapter edge paths', () => {
  it('identifyGateway keeps a separator-only Via header verbatim', () => {
    assert.equal(identifyGateway({ Via: ', ' }), 'via:, ');
    assert.equal(identifyGateway({ Via: '1.1 proxy-x' }), 'via:1.1');
  });
  it('isStaleConnectionError ignores non-string non-Error values', () => {
    assert.equal(isStaleConnectionError(42), false);
    assert.equal(isStaleConnectionError('socket ECONNRESET'), true);
  });
  it('envStreamIdleTimeoutMs', () => {
    assert.equal(envStreamIdleTimeoutMs({}), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
    assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: ' ' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
    assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '0' }), undefined);
    assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '500' }), 500);
    assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '-1' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
    assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: 'abc' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
  });
  it('parseMaxTokensContextOverflowError parses the three numbers', () => {
    assert.deepEqual(
      parseMaxTokensContextOverflowError('input length and `max_tokens` exceed context limit: 190000 + 21333 > 200000'),
      { inputTokens: 190000, maxTokens: 21333, contextLimit: 200000 },
    );
    assert.equal(parseMaxTokensContextOverflowError('input length and `max_tokens` exceed context limit: x'), null);
  });
});
