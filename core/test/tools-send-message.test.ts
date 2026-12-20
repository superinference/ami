import { describe, it, beforeEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { sendMessageTool } from '../src/tools/send-message';
import { clearMailbox, resetAllMailboxes, registerMailboxNotifier, unregisterMailboxNotifier } from '../src/tools/send-message';
import type { ToolContext } from '../src/types';

function ctx(): ToolContext {
  return {
    cwd: process.cwd(),
    abortSignal: new AbortController().signal,
  };
}

beforeEach(() => {
  resetAllMailboxes();
});

// ---------------------------------------------------------------------------
// Tool definition
// ---------------------------------------------------------------------------

describe('sendMessageTool – definition', () => {
  it('has the correct name', () => {
    assert.equal(sendMessageTool.name, 'send_message');
  });

  it('is not read-only', () => {
    assert.equal(sendMessageTool.isReadOnly, false);
  });

  it('requires to and content', () => {
    assert.ok(sendMessageTool.inputSchema.required?.includes('to'));
    assert.ok(sendMessageTool.inputSchema.required?.includes('content'));
  });
});

// ---------------------------------------------------------------------------
// Validation
// ---------------------------------------------------------------------------

describe('sendMessageTool – validation', () => {
  it('rejects empty to', async () => {
    const result = await sendMessageTool.execute({ to: '', content: 'hi' }, ctx());
    assert.ok(result.isError);
    assert.ok(result.output.includes('"to"'));
  });

  it('rejects empty content', async () => {
    const result = await sendMessageTool.execute({ to: 'agent-1', content: '' }, ctx());
    assert.ok(result.isError);
    assert.ok(result.output.includes('"content"'));
  });
});

// ---------------------------------------------------------------------------
// Functionality
// ---------------------------------------------------------------------------

describe('eager-delivery notifiers (F3)', () => {
  beforeEach(() => resetAllMailboxes());

    it('does not fire after unregister', async () => {
    let fired = 0;
    registerMailboxNotifier('agent-x', () => { fired++; });
    unregisterMailboxNotifier('agent-x');
    await sendMessageTool.execute!({ to: 'agent-x', content: 'hi' }, ctx());
    assert.equal(fired, 0);
  });

      it('resetAllMailboxes clears notifiers', async () => {
    let fired = 0;
    registerMailboxNotifier('agent-x', () => { fired++; });
    resetAllMailboxes();
    await sendMessageTool.execute!({ to: 'agent-x', content: 'hi' }, ctx());
    assert.equal(fired, 0);
  });
});
