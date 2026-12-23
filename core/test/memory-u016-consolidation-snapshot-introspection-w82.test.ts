/**
 * U016 (wave 82) — parity gaps:
 *   1. CONSOLIDATION prompt — PRIORITIZED signal gathering that names the dated
 *      daily-log stream (`logs/YYYY/MM/YYYY-MM-DD.md`) as the primary, cheapest
 *      source before the expensive JSONL transcript grep (parity with the reference's
 *      services/autoDream/consolidationPrompt.ts:L31-40 priority-ordered gather).
 *   2. AGENT-MEMORY SNAPSHOT lifecycle introspection — a no-PII `agent_memory_snapshot`
 *      diagnostic ({ action, scope }) emitted when the drift check decides to
 *      initialize / prompt-update, and when a sync marker is saved (parity with
 *      the reference's snapshot-sync `logForDebugging` lines,
 *      tools/AgentTool/agentMemorySnapshot.ts:L74-76,L154-159,L169-171).
 *
 * Run: cd core/core && node --import tsx --test test/memory-u016-consolidation-snapshot-introspection-w82.test.ts
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import { buildConsolidationPrompt } from '../src/memory-consolidation';
import { getAgentMemoryDir } from '../src/memory';

describe('U016-w82 — consolidation prompt prioritized daily-log stream', () => {
  it('names the dated daily-log path as a prioritized signal before the transcript grep', () => {
    const p = buildConsolidationPrompt('/mem/root', '/t/dir');
    // The dated daily-log stream is surfaced (rooted at the memory dir).
    assert.ok(p.includes('/mem/root/logs/YYYY/MM/YYYY-MM-DD.md'), 'daily-log path present');
    assert.ok(/priority order/i.test(p), 'gather is described as priority-ordered');
    // Priority order: the daily-log stream must be introduced BEFORE the JSONL grep.
    const logIdx = p.indexOf('/mem/root/logs/YYYY/MM/YYYY-MM-DD.md');
    const grepIdx = p.indexOf("--include=\"*.jsonl\"");
    assert.ok(logIdx > -1 && grepIdx > -1 && logIdx < grepIdx, 'daily logs come before transcript grep');
    // Still embeds the transcript dir (regression lock on the existing knob).
    assert.ok(p.includes('/t/dir'));
  });
});

