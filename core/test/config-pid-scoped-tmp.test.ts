import { describe, it, before, after, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import { mock } from 'node:test';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { spawn, type ChildProcess } from 'child_process';
import { safeWriteConfig, fsHooks } from '../src/config';

/**
 * U010 — PID-scoped runtime namespace for config atomic writes.
 *
 * Parity target: the reference's getSwarmSocketName() embeds process.pid so concurrent
 * instances never clobber one shared ephemeral runtime path. AMI's config writer
 * now does the same for its atomic-write scratch file, and the crash-recovery
 * sweep reclaims a dead instance's orphan while leaving a LIVE concurrent
 * instance's in-flight temp untouched.
 *
 * RED on revert: before the fix, safeWriteConfig used a fixed `<target>.tmp`
 * (collides between instances) and cleanupStaleConfigTmp only ever looked at that
 * single fixed name — so it could neither recover a PID-scoped orphan nor skip a
 * live concurrent writer.
 */
describe('config PID-scoped atomic-write temp', () => {
  const dirs: string[] = [];
  function mkTmp(): string {
    const d = fs.mkdtempSync(path.join(os.tmpdir(), 'cfg-pid-'));
    dirs.push(d);
    return d;
  }
  afterEach(() => mock.restoreAll());
  after(() => {
    for (const d of dirs) { try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* */ } }
  });

  it('writes through a PID-scoped scratch path, not a fixed <target>.tmp', () => {
    const dir = mkTmp();
    const fp = path.join(dir, 'config.json');
    const renamed: string[] = [];
    const real = fs.renameSync;
    mock.method(fsHooks, 'renameSync', (from: string, to: string) => {
      renamed.push(from);
      return real(from, to);
    });
    safeWriteConfig(fp, { model: 'opus' });
    // The scratch file that was renamed over the target must carry THIS pid, not
    // the fixed collision-prone name.
    assert.equal(renamed.length, 1);
    assert.equal(renamed[0], `${fp}.${process.pid}.tmp`);
    assert.notEqual(renamed[0], `${fp}.tmp`);
    assert.deepEqual(JSON.parse(fs.readFileSync(fp, 'utf-8')), { model: 'opus' });
  });

        });

