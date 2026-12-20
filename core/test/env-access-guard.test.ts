import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { SENSITIVE_ENV_VARS } from '../src/env-access-guard';

describe('SENSITIVE_ENV_VARS', () => {
  it('contains expected entries', () => {
    assert.ok(SENSITIVE_ENV_VARS.has('API_KEY'));
    assert.ok(SENSITIVE_ENV_VARS.has('SECRET_KEY'));
    assert.ok(SENSITIVE_ENV_VARS.has('ACCESS_TOKEN'));
    assert.ok(SENSITIVE_ENV_VARS.has('PRIVATE_KEY'));
    assert.ok(SENSITIVE_ENV_VARS.has('PASSWORD'));
    assert.ok(SENSITIVE_ENV_VARS.has('CREDENTIAL'));
    assert.ok(SENSITIVE_ENV_VARS.has('AUTH_TOKEN'));
    assert.ok(SENSITIVE_ENV_VARS.has('PASSPHRASE'));
  });

  it('has 8 entries', () => {
    assert.equal(SENSITIVE_ENV_VARS.size, 8);
  });

  });

