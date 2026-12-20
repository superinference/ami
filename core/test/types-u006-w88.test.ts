/**
 * U006 (w88) — core/core/src/types.ts parity additions (building-block layer).
 *
 * Each block covers one confirmed parity gap targeting types.ts, as a self-contained
 * typed schema field + a pure (non-display) helper/validator, plus the one live-wired
 * win (worktree human-friendly activity labels through the real tool-activity
 * resolver). Mirrors the established U006 pattern (types-u006-w86.test.ts).
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import type {
  EngineEvent,
  ToolResult,
  ToolDefinition,
  SystemMessage,
  SummarizeMetadata,
  SystemMessageKind,
} from '../src/types';
import {
  describeToolActivity,
  createActivityDescriptionResolver,
} from '../src/tools/tool-activity-class';
import { enterWorktreeTool } from '../src/tools/enter-worktree';
import { exitWorktreeTool } from '../src/tools/exit-worktree';

// ---------------------------------------------------------------------------
// Gap: toolInputSummary on the user_question event (PromptDialog titleRight)
// ---------------------------------------------------------------------------
describe('user_question toolInputSummary', () => {
  it('is carried on the user_question event type', () => {
    const ev: EngineEvent = {
      type: 'user_question',
      toolCallId: 't1',
      question: 'Proceed?',
      options: [],
      allowFreeText: false,
      toolInputSummary: 'rm -rf build/',
    };
    assert.equal(ev.type === 'user_question' ? ev.toolInputSummary : undefined, 'rm -rf build/');
  });

  });

// ---------------------------------------------------------------------------
// Gap: structured shell progress fields (elapsedSeconds/totalLines) + 2s reveal
// ---------------------------------------------------------------------------
describe('tool_use_progress structured fields + slow-reveal threshold', () => {
  it('carries elapsedSeconds/totalLines on the tool_use_progress event', () => {
    const ev: EngineEvent = {
      type: 'tool_use_progress',
      toolCallId: 't1',
      data: 'installing…',
      elapsedSeconds: 63,
      totalLines: 240,
    };
    assert.equal(ev.type === 'tool_use_progress' ? ev.totalLines : undefined, 240);
  });

    });

// ---------------------------------------------------------------------------
// Gap: dedicated last_tool_name + summary fields on subagent progress
// ---------------------------------------------------------------------------
describe('subagent_progress summary + lastToolName', () => {
  it('carries both the mid-turn summary and lastToolName fields', () => {
    const ev: EngineEvent = {
      type: 'subagent_progress',
      nodeId: 'n1',
      depth: 1,
      activity: 'tool',
      detail: 'running bash',
      lastToolName: 'bash',
      summary: 'Investigating the failing test suite',
    };
    if (ev.type !== 'subagent_progress') throw new Error('unreachable');
    assert.equal(ev.lastToolName, 'bash');
    assert.equal(ev.summary, 'Investigating the failing test suite');
  });
});

// ---------------------------------------------------------------------------
// Gap: ToolResult.sentAt emit timestamp (optional-for-replay invariant)
// ---------------------------------------------------------------------------
describe('ToolResult.sentAt + resolveSentAt', () => {
        it('is an optional field — a pre-sentAt result still type-checks and renders', () => {
    const legacy: ToolResult = { output: 'ok' };
    assert.equal(legacy.sentAt, undefined);
  });
});

// ---------------------------------------------------------------------------
// Gap: decoupled model-receipt vs user-facing payload on ToolResult
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap: per-tool renderGroupedToolUse opt-in on ToolDefinition
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap: SystemMessage 'suggestion' subtype (createSystemMessage subtype)
// ---------------------------------------------------------------------------
describe("SystemMessage 'suggestion' kind", () => {
    it('SystemMessageKind is a valid literal', () => {
    const k: SystemMessageKind = 'suggestion';
    assert.equal(k, 'suggestion');
  });
});

// ---------------------------------------------------------------------------
// Gap: requireCanUseTool forked-agent override
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap: persisted summarizeMetadata on the compaction summary marker
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Gap: human-friendly worktree progress labels — LIVE-WIRED through the real
// activity resolver that task.ts uses (createActivityDescriptionResolver).
// ---------------------------------------------------------------------------
describe('worktree human-friendly activity labels (live-wired)', () => {
  it('describeToolActivity labels enter_worktree / exit_worktree', () => {
    assert.equal(describeToolActivity('enter_worktree', {}), 'Creating worktree');
    assert.equal(describeToolActivity('enter_worktree', { name: 'feature-x' }), 'Creating worktree feature-x');
    assert.equal(describeToolActivity('exit_worktree', {}), 'Exiting worktree');
    assert.equal(describeToolActivity('exit_worktree', { action: 'merge' }), 'Exiting worktree (merge)');
  });

  it('is reached through createActivityDescriptionResolver with the real tools', () => {
    const resolve = createActivityDescriptionResolver([enterWorktreeTool, exitWorktreeTool]);
    assert.equal(resolve('enter_worktree', { description: 'build the thing' }), 'Creating worktree build the thing');
    assert.equal(resolve('exit_worktree', { action: 'keep' }), 'Exiting worktree (keep)');
  });
});
