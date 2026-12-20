import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { consolidationLockPath, readLastConsolidatedAt, recordConsolidation, buildConsolidationPrompt } from '../src/memory-consolidation';
import { getAgentMemoryDir } from '../src/memory';

/**
 * U016 / wave-75 — background memory-consolidation primitives
 * (AutoDreamConfig + defaults/validation, mtime-is-timestamp consolidation lock,
 * due-gate, consolidation-prompt builder) and per-agent memory snapshot
 * staleness detection (schema-validated corruption-tolerant JSON read +
 * three-state drift algorithm). Parity with the reference's
 * services/autoDream/{autoDream,consolidationLock,consolidationPrompt}.ts and
 * tools/AgentTool/agentMemorySnapshot.ts.
 */

let tmpDir: string;

beforeEach(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mem-w75-'));
  // A `.git` dir makes canonicalGitRoot resolve deterministically to tmpDir.
  fs.mkdirSync(path.join(tmpDir, '.git'), { recursive: true });
});

afterEach(() => {
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe('consolidation lock (mtime IS lastConsolidatedAt; body is PID)', () => {
  it('readLastConsolidatedAt returns 0 when no lock exists', () => {
    assert.equal(readLastConsolidatedAt(tmpDir), 0);
  });

              it('recordConsolidation stamps even with no prior lock and creates the dir', () => {
    const sub = path.join(tmpDir, 'nested', 'memory');
    recordConsolidation(sub);
    assert.ok(fs.existsSync(consolidationLockPath(sub)));
    assert.ok(readLastConsolidatedAt(sub) > 0);
  });
});

describe('buildConsolidationPrompt (parameterized: memoryRoot, transcriptDir, extra)', () => {
  it('embeds both paths and omits the extra section by default', () => {
    const p = buildConsolidationPrompt('/mem/root', '/t/dir');
    assert.ok(p.includes('/mem/root'));
    assert.ok(p.includes('/t/dir'));
    assert.ok(p.includes('MEMORY.md'));
    assert.ok(p.includes('200 lines'));
    assert.ok(!p.includes('## Additional context'));
  });

  it('appends the optional extra additional-context block', () => {
    const p = buildConsolidationPrompt('/m', '/t', 'focus on the build failure');
    assert.ok(p.includes('## Additional context'));
    assert.ok(p.includes('focus on the build failure'));
  });
});

