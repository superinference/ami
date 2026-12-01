import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as barrel from '../src/provider';
import * as resolveChunk from '../src/provider-resolve-model';
import * as fetchChunk from '../src/provider-fetch-instrumentation';

describe('provider resolveModel split wiring', () => {
  it('re-exports resolveModel and fetch helpers from extracted chunks', () => {
    assert.equal(barrel.resolveModel.name, resolveChunk.resolveModel.name);
    assert.equal(barrel.withProxyDispatcher, resolveChunk.withProxyDispatcher);
    assert.equal(barrel.buildRequestIdHeader, fetchChunk.buildRequestIdHeader);
    assert.equal(barrel.NETWORK_ENV_FLAGS, fetchChunk.NETWORK_ENV_FLAGS);
  });
});