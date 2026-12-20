import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { CONSOLIDATION_DEBUG_COMPONENT, consolidationLockPath, recordConsolidation, readLastConsolidatedAt, type ConsolidationRunParams } from '../src/memory-consolidation';
import { CONSOLIDATION_TASK_TYPE } from '../src/memory-consolidation-build-consolidation-prompt';

/**
 * U239 / wave-81 — background memory-consolidation ("dream") RUN descriptor and
 * namespaced debug introspection. Parity with the reference's
 * tasks/DreamTask/DreamTask.ts (registerDreamTask opts:
 * sessionsReviewing / priorMtime / abortController; type:'dream' discriminator;
 * isDreamTask guard) and services/autoDream/consolidationLock.ts ([autoDream]-
 * namespaced human-readable skip/delay diagnostics).
 */

let tmpDir: string;

beforeEach(() => {
  tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mem-w81-'));
});

afterEach(() => {
  fs.rmSync(tmpDir, { recursive: true, force: true });
});

describe('isDreamTask guard + task-type discriminator (gap: dream TaskType)', () => {
  it('exposes the canonical dream task-type and debug component names', () => {
    assert.equal(CONSOLIDATION_TASK_TYPE, 'dream');
    assert.equal(CONSOLIDATION_DEBUG_COMPONENT, 'autoDream');
  });

  });

describe('Namespaced [autoDream] debug introspection (gap: skip/delay diagnostics)', () => {
      it('recordConsolidation reports a write failure', () => {
    // Make the memory-dir parent a FILE so mkdir/write fails (ENOTDIR).
    const asFile = path.join(tmpDir, 'notadir');
    fs.writeFileSync(asFile, 'x');
    const lines: string[] = [];
    recordConsolidation(path.join(asFile, 'sub'), (m) => lines.push(m));
    assert.equal(lines.length, 1);
    assert.match(lines[0], /^recordConsolidation write failed: /);
  });

  });
