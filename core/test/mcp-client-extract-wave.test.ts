import { describe, it } from 'node:test';
import assert from 'node:assert/strict';

import { boundMcpResponse, validateMcpBufferSize, DEFAULT_MCP_MAX_RESPONSE_BYTES } from '../src/mcp/client-bound-mcp-response';
import {
  classifyMcpTerminalError,
  formatMcpStdioExitMessage,
  isMcpConnectionClosedError,
  isMcpSessionExpiredBody,
} from '../src/mcp/client-mcp-terminal-error';
import { dispatchMcpServerNotification } from '../src/mcp/client-mcp-dispatch-notification';
import { handleMcpServerElicitation } from '../src/mcp/client-mcp-server-inbound-requests';
import type { McpNotificationDispatchHost } from '../src/mcp/client-mcp-dispatch-notification';
import { computeMcpReconnectDelayMs, McpReconnectBackoffSleep } from '../src/mcp/mcp-client-reconnect-timing';
import {
  appendMcpStderrTailLines,
  formatMcpRequestTimeoutMessage,
} from '../src/mcp/mcp-client-request-helpers';

describe('mcp client extract wave', () => {
  it('boundMcpResponse truncates over-budget UTF-8 safely', () => {
    const euro = '\u20ac'.repeat(10);
    const r = boundMcpResponse(euro, 4);
    assert.equal(r.truncated, true);
    assert.ok(r.content.includes('Response truncated'));
  });

  it('validateMcpBufferSize clamps invalid sizes', () => {
    assert.equal(validateMcpBufferSize(undefined), DEFAULT_MCP_MAX_RESPONSE_BYTES);
    assert.equal(validateMcpBufferSize('nope'), DEFAULT_MCP_MAX_RESPONSE_BYTES);
  });

  it('terminal helpers classify errno and session-expiry JSON shapes', () => {
    const te = classifyMcpTerminalError(Object.assign(new Error('x'), { code: 'ECONNRESET' }));
    assert.equal(te.code, 'ECONNRESET');
    assert.ok(isMcpSessionExpiredBody('{"error":{"code":-32001}}'));
    assert.equal(isMcpConnectionClosedError(-32000, 'Connection closed'), true);
    const exit = formatMcpStdioExitMessage(1, null, ['boom']);
    assert.match(exit, /code 1/);
    assert.match(exit, /boom/);
  });

  it('dispatchMcpServerNotification routes list_changed and elicitation', async () => {
    const events: string[] = [];
    let elicitCalls = 0;
    const host = {
      emit: (e: string) => { events.push(e); return true; },
      getRoots: () => [{ uri: 'file:///x' }],
      respondToServerRequest: () => {},
      registerInboundAbort: () => {},
      deleteInboundAbort: () => {},
      abortInboundRequest: () => {},
      invalidateToolsList: () => {},
      invalidateResourcesList: () => {},
      invalidatePromptsList: () => {},
      getProgressCallback: () => undefined,
      onElicitation: async () => {
        elicitCalls += 1;
        return { action: 'decline' };
      },
    } satisfies McpNotificationDispatchHost;

    dispatchMcpServerNotification(host, {
      jsonrpc: '2.0',
      method: 'notifications/tools/list_changed',
    });
    assert.deepEqual(events, ['tools-changed', 'notification']);

    await handleMcpServerElicitation(host, {
      jsonrpc: '2.0',
      id: 3,
      method: 'elicitation/create',
      params: { message: 'hi', requestedSchema: {} },
    });
    assert.equal(elicitCalls, 1);
  });

  it('reconnect timing helpers are bounded and wakeable', async () => {
    const delay = computeMcpReconnectDelayMs(0);
    assert.ok(delay >= 0);
    const sleeper = new McpReconnectBackoffSleep();
    const done = sleeper.sleep(60_000);
    sleeper.wakeEarly();
    await done;
  });

  it('request helper formats tool timeouts and trims stderr tail', () => {
    const msg = formatMcpRequestTimeoutMessage('tools/call', { name: 'x' }, 5000, 'srv');
    assert.match(msg, /srv/);
    assert.match(msg, /5s/);
    const tail: string[] = [];
    appendMcpStderrTailLines(tail, 'a\n\nb\nc', 2);
    assert.deepEqual(tail, ['b', 'c']);
  });
});