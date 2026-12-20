import { describe, it, beforeEach, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as net from 'node:net';
import * as path from 'node:path';
import { sendMessageTool, resetAllMailboxes, registerMailboxNotifier, parseStructuredMessage, generateRequestId, parseRequestId, parseAddress, sendToUdsSocket, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { resetAgentRegistry } from '../src/tools/task';
import type { ToolContext } from '../src/types';

function ctx(agentId?: string): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal, agentId } as ToolContext;
}

beforeEach(() => { resetAllMailboxes(); resetAgentRegistry(); });
afterEach(() => { resetAllMailboxes(); resetAgentRegistry(); });

// ---------------------------------------------------------------------------
// U022-F1: Structured request IDs ({requestType}-{timestamp}@{agentId})
// ---------------------------------------------------------------------------

describe('U022 request-id helpers', () => {
  it('generateRequestId produces a parseable {type}-{timestamp}@{agentId} id', () => {
    const id = generateRequestId('shutdown', 'researcher');
    assert.match(id, /^shutdown-\d+@researcher$/);
    const parsed = parseRequestId(id);
    assert.ok(parsed);
    assert.equal(parsed!.requestType, 'shutdown');
    assert.equal(parsed!.agentId, 'researcher');
    assert.equal(typeof parsed!.timestamp, 'number');
    assert.ok(!Number.isNaN(parsed!.timestamp));
  });

  it('parseRequestId preserves a requestType that itself contains a dash', () => {
    // lastIndexOf('-') splits on the FINAL dash, so a multi-word type survives.
    const parsed = parseRequestId('plan-approval-1700000000000@team-lead@proj');
    assert.ok(parsed);
    assert.equal(parsed!.requestType, 'plan-approval');
    assert.equal(parsed!.timestamp, 1700000000000);
    assert.equal(parsed!.agentId, 'team-lead@proj');
  });

  it('parseRequestId is defensive: null on missing @, missing -, or NaN timestamp', () => {
    assert.equal(parseRequestId('noseparator'), null);        // no '@'
    assert.equal(parseRequestId('nodash@agent'), null);       // prefix has no '-'
    assert.equal(parseRequestId('shutdown-notanumber@a'), null); // NaN timestamp
  });

      it('annotates a shutdown_response output with the parsed request origin', async () => {
    const reqId = generateRequestId('shutdown', 'worker');
    const r = await sendMessageTool.execute(
      { to: TEAM_LEAD_NAME, content: `{"type":"shutdown_response","requestId":"${reqId}","approve":false,"reason":"still busy"}` },
      ctx('agent-9'),
    );
    assert.equal(r.isError, undefined);
    assert.match(r.output, /\[re: shutdown request for worker\]/);
  });

  it('omits the origin annotation for a response whose id is not a structured id', async () => {
    const r = await sendMessageTool.execute(
      { to: TEAM_LEAD_NAME, content: '{"type":"shutdown_response","requestId":"freeform","approve":true}' },
      ctx('agent-9'),
    );
    assert.equal(r.isError, undefined);
    assert.doesNotMatch(r.output, /\[re:/);
  });
});

// ---------------------------------------------------------------------------
// U022-F2: Address schemes (uds:/bridge:/other) + out-of-process UDS delivery
// ---------------------------------------------------------------------------

describe('U022 recipient address schemes', () => {
  it('parseAddress classifies uds:/bridge:/legacy-path/other', () => {
    assert.deepEqual(parseAddress('uds:/tmp/a.sock'), { scheme: 'uds', target: '/tmp/a.sock' });
    assert.deepEqual(parseAddress('bridge:session_123'), { scheme: 'bridge', target: 'session_123' });
    assert.deepEqual(parseAddress('/tmp/legacy.sock'), { scheme: 'uds', target: '/tmp/legacy.sock' });
    assert.deepEqual(parseAddress('worker'), { scheme: 'other', target: 'worker' });
  });

  it('rejects an empty scheme target', async () => {
    const r = await sendMessageTool.execute({ to: 'uds:', content: 'hi' }, ctx());
    assert.ok(r.isError);
    assert.match(r.output, /address target must not be empty/);
  });

  it('refuses to send a structured control message cross-session', async () => {
    const r = await sendMessageTool.execute(
      { to: 'uds:/tmp/x.sock', content: '{"type":"shutdown_request","requestId":"r1"}' },
      ctx(),
    );
    assert.ok(r.isError);
    assert.match(r.output, /cannot be sent cross-session/);
  });

  it('reports a clear boundary for a bridge: target (no transport in this build)', async () => {
    const r = await sendMessageTool.execute({ to: 'bridge:sess_1', content: 'hello' }, ctx());
    assert.ok(r.isError);
    assert.match(r.output, /bridge delivery is not available/);
  });

    it('reports a delivery failure when the UDS peer socket is absent', async () => {
    const r = await sendMessageTool.execute(
      { to: 'uds:/nonexistent/u022/missing.sock', content: 'hi' },
      ctx(),
    );
    assert.ok(r.isError);
    assert.match(r.output, /failed to deliver to local peer/);
  });

  it('sendToUdsSocket rejects on an unreachable socket', async () => {
    await assert.rejects(() => sendToUdsSocket('/nonexistent/u022/none.sock', 'x'));
  });
});

// ---------------------------------------------------------------------------
// U022-F3: Broadcast reaches the full live roster (not just prior mailboxes)
// ---------------------------------------------------------------------------

