import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { McpSessionExpiredError } from '../src/mcp/client';
import {
  compileMcpPolicy,
  getLoggingSafeMcpBaseUrl,
  isHandshakeFailure,
  isTransientConnectError,
  matchMcpPolicy,
  normalizeMcpUrl,
} from '../src/mcp/manager-mcp-policy-compile';

describe('compileMcpPolicy / matchMcpPolicy', () => {
  it('matches serverCommand entries exactly', () => {
    const policy = compileMcpPolicy([{ serverCommand: ['npx', '-y', 'evil'] }]);
    assert.equal(matchMcpPolicy(policy, 'any-name', { command: 'npx', args: ['-y', 'evil'] }), true);
    assert.equal(matchMcpPolicy(policy, 'any-name', { command: 'npx', args: ['-y', 'good'] }), false);
  });

  it('matches pluginSource and marketplace/plugin provenance', () => {
    const policy = compileMcpPolicy([{ pluginSource: 'fmt@market' }, { marketplace: 'm', plugin: 'p' }]);
    assert.equal(matchMcpPolicy(policy, 'srv', { pluginSource: 'fmt@market' }), true);
    assert.equal(matchMcpPolicy(policy, 'srv', { pluginSource: 'p@m' }), true);
    assert.equal(matchMcpPolicy(policy, 'srv', { pluginSource: 'p' }), true);
    assert.equal(matchMcpPolicy(policy, 'srv', { pluginSource: 'other' }), false);
  });

  it('denylist uses case-insensitive name matching when compiled with ci', () => {
    const policy = compileMcpPolicy(['Blocked'], { caseInsensitiveNames: true });
    assert.equal(matchMcpPolicy(policy, 'blocked'), true);
    assert.equal(matchMcpPolicy(policy, 'BLOCKED'), true);
  });
});

describe('getLoggingSafeMcpBaseUrl', () => {
  it('strips query string', () => {
    assert.equal(
      getLoggingSafeMcpBaseUrl({ command: '', transport: 'sse', url: 'https://h/mcp?token=SECRET' }),
      'https://h/mcp',
    );
  });
});

describe('isTransientConnectError / isHandshakeFailure', () => {
  it('session expiry is never transient', () => {
    assert.equal(isTransientConnectError(new McpSessionExpiredError('x')), false);
  });

  it('handshake vs transient classification', () => {
    assert.equal(isHandshakeFailure(new Error('MCP server exited with code 1')), true);
    assert.equal(isHandshakeFailure(new Error('connect ECONNREFUSED')), false);
  });
});

describe('normalizeMcpUrl', () => {
  it('returns null for bare names', () => {
    assert.equal(normalizeMcpUrl('github-mcp'), null);
  });
});
