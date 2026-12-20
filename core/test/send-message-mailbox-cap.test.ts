import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { sendMessageTool, resetAllMailboxes, MAX_MAILBOX } from '../src/tools/send-message';
import type { ToolContext } from '../src/types';

function ctx(): ToolContext {
  return { cwd: process.cwd(), abortSignal: new AbortController().signal };
}

beforeEach(() => {
  resetAllMailboxes();
});

describe('send_message — bounded mailbox (appendCapped / MAX_MAILBOX)', () => {
  it('exposes a positive integer cap', () => {
    assert.ok(Number.isInteger(MAX_MAILBOX));
    assert.ok(MAX_MAILBOX > 0);
  });

    });
