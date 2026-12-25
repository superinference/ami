import { it } from 'node:test';
import assert from 'node:assert/strict';
import { debugBody, hasPerSessionFile, extractServerMessage } from '../src/logger-http-error-context';

it('debugBody renders a value JSON cannot encode', () => {
  assert.equal(debugBody(undefined), 'undefined');
  assert.equal(debugBody(() => 1).includes('=>'), true);
});

it('hasPerSessionFile: an explicit debug file wins over the session id', () => {
  const sid = process.env.AMI_DEBUG_SESSION_ID;
  const file = process.env.AMI_DEBUG_FILE;
  try {
    process.env.AMI_DEBUG_SESSION_ID = 'sess-1';
    delete process.env.AMI_DEBUG_FILE;
    assert.equal(hasPerSessionFile(), true);
    process.env.AMI_DEBUG_FILE = 'x.log';
    assert.equal(hasPerSessionFile(), false);
  } finally {
    if (sid === undefined) delete process.env.AMI_DEBUG_SESSION_ID; else process.env.AMI_DEBUG_SESSION_ID = sid;
    if (file === undefined) delete process.env.AMI_DEBUG_FILE; else process.env.AMI_DEBUG_FILE = file;
  }
});

it('extractServerMessage: a brace-led body that is not JSON comes back raw', () => {
  assert.equal(extractServerMessage('{not json'), '{not json');
  assert.equal(extractServerMessage('[1,2]'), '[1,2]');
});

import { redactCredentials } from '../src/credential-guard';
it('redactCredentials masks URL userinfo but keeps scheme and host', () => {
  assert.equal(redactCredentials('clone https://user:hunter2pass@example.com/repo'), 'clone https://[REDACTED]@example.com/repo');
  assert.equal(redactCredentials('redis://admin:pw123456@db.local:6379'), 'redis://[REDACTED]@db.local:6379');
});
