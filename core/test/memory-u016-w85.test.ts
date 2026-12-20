/**
 * U016 (wave 85) — memory.ts / memory-consolidation.ts parity gaps:
 *
 *   1. CONSOLIDATION LIVE PROGRESS / INTROSPECTION (parity: the reference's
 *      DreamDetailDialog + DreamTaskState — components/tasks/DreamDetailDialog.tsx):
 *      a ticking elapsed timer, a `reviewing N sessions · M files touched` summary,
 *      a running/completed/error status, and a per-turn transcript with tool counts.
 *      Implemented as `ConsolidationProgress` + create/record/seal/format/snapshot
 *      helpers, wired into `beginConsolidationRun` / `abortConsolidationRun`.
 *
 *   2. TEAM-MEMORY WRITE DETECTION -> SYNC NOTIFICATION (parity: the reference's
 *      sessionFileAccessHooks.ts PostToolUse path — Edit/Write ONLY on an
 *      isTeamMemFile path calls teamMemWatcher.notifyTeamMemoryWrite()):
 *      `MemoryManager.notifyTeamMemoryWrite(tool, path)` emits a `teamMemoryWrite`
 *      hook event only for file_edit/file_write on a team file when enabled.
 *
 *   3/4. ASYNC, PARALLEL, CANCELLABLE HEADER SCAN (parity: the reference's
 *      scanMemoryFiles(dir, signal) — memdir/memoryScan.ts): AbortSignal threaded
 *      into the scan + per-file parallel reads via Promise.allSettled with per-file
 *      graceful failure. Implemented as `MemoryManager.scanMemoryHeadersAsync`.
 *
 * Run: cd core/core && node --import tsx --test test/memory-u016-w85.test.ts
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

import { MemoryManager } from '../src/memory';
function mkTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

// ───────────────────────── Gap 1: consolidation live progress ─────────────────────────

// ───────────────────────── Gap 2: team-memory write notification ─────────────────────────

describe('U016-w85 — team-memory write detection -> sync notification', () => {
  let cwdDir: string;
  let memDir: string;
  const savedMemEnv = process.env.AMI_MEMORY_DIR;
  const savedTeamEnv = process.env.AMI_ENABLE_TEAM_MEMORY;

  beforeEach(() => {
    cwdDir = mkTmp('si-mem-w85-cwd-');
    memDir = mkTmp('si-mem-w85-store-');
    process.env.AMI_MEMORY_DIR = memDir;
    process.env.AMI_ENABLE_TEAM_MEMORY = '1';
  });
  afterEach(() => {
    for (const d of [cwdDir, memDir]) {
      try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ }
    }
    if (savedMemEnv === undefined) delete process.env.AMI_MEMORY_DIR;
    else process.env.AMI_MEMORY_DIR = savedMemEnv;
    if (savedTeamEnv === undefined) delete process.env.AMI_ENABLE_TEAM_MEMORY;
    else process.env.AMI_ENABLE_TEAM_MEMORY = savedTeamEnv;
  });

  function teamFile(mgr: MemoryManager, name: string): string {
    return path.join(mgr.getTeamMemoryDir(), name);
  }

  it('fires the teamMemoryWrite hook for file_edit AND file_write on a team file', () => {
    const mgr = new MemoryManager(cwdDir);
    const events: Array<{ event: string; data: any }> = [];
    mgr.setHookCallback((event, data) => events.push({ event, data }));

    const tf = teamFile(mgr, 'shared.md');
    assert.equal(mgr.notifyTeamMemoryWrite('file_edit', tf), true, 'edit fires');
    assert.equal(mgr.notifyTeamMemoryWrite('file_write', tf), true, 'write fires');

    assert.equal(events.length, 2);
    for (const e of events) {
      assert.equal(e.event, 'teamMemoryWrite');
      assert.equal(e.data.filePath, tf);
      assert.equal(e.data.scope, 'team');
      assert.ok(/^Team \(/.test(e.data.location), 'location names the team store');
    }
  });

  it('does NOT fire for file_read (Edit/Write-only parity) or non-team paths', () => {
    const mgr = new MemoryManager(cwdDir);
    const events: string[] = [];
    mgr.setHookCallback((event) => events.push(event));

    const tf = teamFile(mgr, 'shared.md');
    assert.equal(mgr.notifyTeamMemoryWrite('file_read', tf), false, 'read never notifies');
    assert.equal(mgr.notifyTeamMemoryWrite('grep', tf), false, 'search never notifies');
    // A mutation outside the team store (e.g. a personal memory / project file).
    assert.equal(
      mgr.notifyTeamMemoryWrite('file_edit', path.join(cwdDir, 'src', 'a.ts')),
      false,
      'non-team path never notifies',
    );
    assert.equal(events.length, 0, 'no hook fired');
  });

  it('is gated by the team-memory feature flag', () => {
    delete process.env.AMI_ENABLE_TEAM_MEMORY;
    const mgr = new MemoryManager(cwdDir);
    let fired = false;
    mgr.setHookCallback(() => { fired = true; });
    const tf = teamFile(mgr, 'shared.md');
    assert.equal(mgr.notifyTeamMemoryWrite('file_edit', tf), false, 'disabled → no notify');
    assert.equal(fired, false);
    // Explicit env override re-enables it without touching process.env.
    assert.equal(
      mgr.notifyTeamMemoryWrite('file_edit', tf, { AMI_ENABLE_TEAM_MEMORY: '1' }),
      true,
      'explicit env arg honored',
    );
    assert.equal(fired, true);
  });

  it('returns true without throwing when no hook callback is registered', () => {
    const mgr = new MemoryManager(cwdDir);
    const tf = teamFile(mgr, 'shared.md');
    assert.equal(mgr.notifyTeamMemoryWrite('file_edit', tf), true);
  });
});

// ───────────────────────── Gaps 3 & 4: async parallel cancellable scan ─────────────────────────

describe('U016-w85 — scanMemoryHeadersAsync (parallel + abortable)', () => {
  let cwdDir: string;
  let memDir: string;
  const savedMemEnv = process.env.AMI_MEMORY_DIR;

  beforeEach(() => {
    cwdDir = mkTmp('si-mem-w85a-cwd-');
    memDir = mkTmp('si-mem-w85a-store-');
    process.env.AMI_MEMORY_DIR = memDir;
  });
  afterEach(() => {
    for (const d of [cwdDir, memDir]) {
      try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ }
    }
    if (savedMemEnv === undefined) delete process.env.AMI_MEMORY_DIR;
    else process.env.AMI_MEMORY_DIR = savedMemEnv;
  });

  function writeMem(name: string, frontmatter: Record<string, string>, body = 'body'): void {
    const fm = Object.entries(frontmatter).map(([k, v]) => `${k}: ${v}`).join('\n');
    fs.writeFileSync(path.join(memDir, name), `---\n${fm}\n---\n${body}\n`);
  }

  it('returns the SAME headers as the sync scan (shape parity)', async () => {
    writeMem('a.md', { name: 'Alpha', description: 'first', type: 'project' });
    writeMem('b.md', { name: 'Beta', description: 'second', type: 'user' });
    const mgr = new MemoryManager(cwdDir);
    const sync = mgr.scanMemoryHeaders();
    const async_ = await mgr.scanMemoryHeadersAsync();
    const norm = (h: typeof sync) =>
      [...h].map(x => ({ name: x.name, description: x.description, memoryType: x.memoryType, bytes: x.bytes }))
        .sort((p, q) => p.name.localeCompare(q.name));
    assert.deepEqual(norm(async_), norm(sync));
    assert.equal(async_.length, 2);
    // Excludes MEMORY.md index and the team subtree (same filter).
    writeMem('MEMORY.md', { name: 'idx' });
    fs.mkdirSync(path.join(memDir, 'team'), { recursive: true });
    writeMem('team/shared.md', { name: 'Shared' });
    const after = await mgr.scanMemoryHeadersAsync();
    assert.deepEqual(after.map(h => h.name).sort(), ['Alpha', 'Beta']);
  });

  it('reads in parallel and survives one unreadable file (per-file graceful failure)', async () => {
    writeMem('good1.md', { name: 'Good1' });
    writeMem('good2.md', { name: 'Good2' });
    // A directory named like a .md entry: stat says not-a-file → skipped, scan continues.
    fs.mkdirSync(path.join(memDir, 'notafile.md'));
    const mgr = new MemoryManager(cwdDir);
    const headers = await mgr.scanMemoryHeadersAsync();
    assert.deepEqual(headers.map(h => h.name).sort(), ['Good1', 'Good2']);
  });

  it('threads an AbortSignal: a pre-aborted scan drops all in-flight reads', async () => {
    writeMem('a.md', { name: 'Alpha' });
    writeMem('b.md', { name: 'Beta' });
    const mgr = new MemoryManager(cwdDir);
    const ac = new AbortController();
    ac.abort();
    const headers = await mgr.scanMemoryHeadersAsync(ac.signal);
    assert.deepEqual(headers, [], 'aborted scan yields no headers (all reads dropped)');
  });

  it('returns [] when the memory dir does not exist (graceful readdir failure)', async () => {
    fs.rmSync(memDir, { recursive: true, force: true });
    const mgr = new MemoryManager(cwdDir);
    assert.deepEqual(await mgr.scanMemoryHeadersAsync(), []);
  });
});
