/**
 * Move-only split wave: structured protocol parse/summary/relay lives in
 * send-message-structured-protocol.ts; send-message.ts re-exports the same surface.
 * Imports from the chunk directly so coverage attributes lines to the new module.
 *
 * Run: node --import tsx --test test/send-message-structured-protocol-split.test.ts
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  getShutdownMessageSummary,
  isPermissionRelatedResponse,
  isStructuredProtocolMessage,
  parseStructuredMessage,
  relayIncomingMessage,
  summarizeStructuredMessage,
  toAutoClassifierInput,
} from '../src/tools/send-message-structured-protocol';
const __dirname = path.dirname(fileURLToPath(import.meta.url));
const CHUNK = path.resolve(__dirname, '../src/tools/send-message-structured-protocol.ts');

describe('send-message structured-protocol split', () => {
  it('chunk carries the split marker and stays under the 500-line wave budget', () => {
    const src = fs.readFileSync(CHUNK, 'utf8');
    assert.match(src, /^\/\/ Split from send-message\.ts by scripts\/split-module\.mjs/);
    const lines = src.split('\n').length;
    assert.ok(lines <= 500, `chunk is ${lines} lines (max 500)`);
  });

  it('parseStructuredMessage exposes nested team_permission_update from permissionUpdate.rules', () => {
    const raw = JSON.stringify({
      type: 'team_permission_update',
      permissionUpdate: {
        behavior: 'allow',
        rules: [{ toolName: 'bash', ruleContent: 'safe only' }],
      },
    });
    const parsed = parseStructuredMessage(raw);
    assert.ok(parsed && !('error' in parsed));
    assert.equal(parsed.type, 'team_permission_update');
    if (parsed.type !== 'team_permission_update') return;
    assert.equal(parsed.toolName, 'bash');
    assert.equal(parsed.behavior, 'allow');
    assert.equal(parsed.rule, 'safe only');
  });

  it('toAutoClassifierInput falls back to plain-text projection when parsing fails', () => {
    assert.equal(toAutoClassifierInput('hello world', 'peer'), 'to peer: hello world');
    assert.equal(
      toAutoClassifierInput('{"type":"shutdown_response"}', 'peer'),
      'to peer: {"type":"shutdown_response"}',
    );
  });

  it('summarizeStructuredMessage includes permission_request arg projection', () => {
    const content = JSON.stringify({
      type: 'permission_request',
      tool: 'bash',
      description: 'run tests',
      input: { command: 'npm test' },
    });
    const summary = summarizeStructuredMessage(content, 'worker');
    assert.ok(summary?.includes('bash'));
    assert.ok(summary?.includes('args:'));
  });

  it('isPermissionRelatedResponse is true only for permission/sandbox responses', () => {
    const perm = '{"type":"permission_response","requestId":"p1","approve":true}';
    const sandbox = '{"type":"sandbox_permission_response","requestId":"s1","host":"x.example","allow":true}';
    const plan = '{"type":"plan_approval_response","requestId":"a1","approve":true}';
    assert.equal(isPermissionRelatedResponse(perm), true);
    assert.equal(isPermissionRelatedResponse(sandbox), true);
    assert.equal(isPermissionRelatedResponse(plan), false);
    assert.equal(isStructuredProtocolMessage('not json'), false);
    assert.equal(isStructuredProtocolMessage('{"type":"unknown_thing"}'), false);
  });

  it('getShutdownMessageSummary weaves teardown hints on approved shutdown', () => {
    const content = JSON.stringify({
      type: 'shutdown_response',
      requestId: 'r9',
      approve: true,
      paneId: 'pane-1',
      backendType: 'tmux',
    });
    const summary = getShutdownMessageSummary(content, 'worker');
    assert.ok(summary?.includes('Shutdown Approved'));
    assert.ok(summary?.includes('teardown'));
  });
});