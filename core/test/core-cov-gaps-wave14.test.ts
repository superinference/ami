/**
 * Wave-14 coverage: mcp/client helper arms that still drag function%.
 */
import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';

import { resolveMcpWebSocketTlsOptions, getMaxMcpOutputTokens, getMaxMcpOutputChars, getMcpConnectTimeout, getMcpUserAgent, getMcpToolHeartbeatIntervalMs, getMcpWsKeepaliveIntervalMs, getMcpHttpKeepaliveIntervalMs, isMcpWsKeepaliveSuppressed, boundMcpResponse, isValidJsonRpcMessage, validateMcpNotificationParams, normalizeIdeSelection, normalizeIdeAtMention, is403RevokedToken, extractUrlElicitations, McpRpcError, McpAuthError, McpSessionExpiredError, DEFAULT_MCP_MAX_RESPONSE_BYTES } from '../src/mcp/client';
import { loadFigSpec, isSafeCommandSpecName, valueFlagsForCommand } from '../src/tools/command-spec-registry';
import { orderSemver, amiUserAgent } from '../src/version';

const ENV_KEYS = [
  'AMI_MCP_MAX_OUTPUT_TOKENS',
  'MCP_MAX_OUTPUT_TOKENS',
  'AMI_MCP_CONNECT_TIMEOUT_MS',
  'MCP_CONNECT_TIMEOUT_MS',
  'AMI_MCP_TOOL_HEARTBEAT_INTERVAL_MS',
  'MCP_TOOL_HEARTBEAT_INTERVAL_MS',
  'AMI_MCP_WS_KEEPALIVE_INTERVAL_MS',
  'MCP_WS_KEEPALIVE_INTERVAL_MS',
  'AMI_MCP_HTTP_KEEPALIVE_INTERVAL_MS',
  'MCP_HTTP_KEEPALIVE_INTERVAL_MS',
  'AMI_REMOTE',
] as const;

afterEach(() => {
  for (const k of ENV_KEYS) delete process.env[k];
});

describe('misc wave14 — command-spec + version residual', () => {
  it('safe-name backslash and orderSemver equal prerelease lengths', async () => {
    assert.equal(isSafeCommandSpecName('a\\b'), false);
    assert.equal(valueFlagsForCommand('true'), undefined);
    assert.equal(await loadFigSpec('../x'), null);
    assert.equal(orderSemver('1.0.0-alpha.1', '1.0.0-alpha.1'), 0);
    assert.ok(amiUserAgent().startsWith('ami/'));
  });
});
