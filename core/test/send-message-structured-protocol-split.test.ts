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
import { getShutdownMessageSummary, isStructuredProtocolMessage, parseStructuredMessage, relayIncomingMessage, summarizeStructuredMessage } from '../src/tools/send-message-structured-protocol';
import { resolveCoreSrcSubdir } from './resolve-core-src-path';

const CHUNK = resolveCoreSrcSubdir('tools', 'send-message-structured-protocol.ts');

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