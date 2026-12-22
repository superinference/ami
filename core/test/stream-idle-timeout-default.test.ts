import { it } from 'node:test';
import * as assert from 'node:assert/strict';
import { envStreamIdleTimeoutMs, DEFAULT_STREAM_IDLE_TIMEOUT_MS } from '../src/provider';

it('the stream inactivity watchdog is on by default, set by AMI_STREAM_IDLE_TIMEOUT_MS, and 0 turns it off', () => {
  assert.equal(envStreamIdleTimeoutMs({}), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
  assert.equal(DEFAULT_STREAM_IDLE_TIMEOUT_MS, 180_000);
  assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '45000' }), 45_000);
  assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '0' }), undefined);
  assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: 'soon' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
  assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: '-5' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
  assert.equal(envStreamIdleTimeoutMs({ AMI_STREAM_IDLE_TIMEOUT_MS: ' ' }), DEFAULT_STREAM_IDLE_TIMEOUT_MS);
});
