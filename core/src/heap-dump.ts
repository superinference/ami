/**
 * Auto heap-dump guard.
 *
 * PARITY (additive): the reference's `heapDumpService` captures a V8 heap snapshot the
 * first time process RSS crosses a high-water threshold (its `auto-1.5GB` trigger) so a
 * leaking long-running session leaves a post-mortem artifact to analyse — not just a log
 * line. AMI previously had NO memory-warning path at all; this is the building block that
 * the engine turn-loop invokes when `heapDumpOnMemoryWarning` is enabled.
 *
 * The guard is a self-contained core primitive (no engine/UI dependency): every side
 * effect (reading RSS, writing the snapshot, naming the file, the clock) is injectable so
 * it is fully deterministic under test, and it fires AT MOST ONCE per instance (matching
 * the reference's one-shot capture — repeatedly snapshotting a process that is already over the
 * line would only make the pressure worse).
 */
import { writeHeapSnapshot } from 'node:v8';
import * as path from 'node:path';
import * as os from 'node:os';

/** Injectable side effects for {@link HeapDumpGuard} (deterministic tests). */
export interface HeapDumpDeps {
  /** Current resident-set-size in bytes. Default: `process.memoryUsage().rss`. */
  rss?: () => number;
  /** Write a heap snapshot to `file` and return the path actually written.
   *  Default: V8's `writeHeapSnapshot`. */
  writeSnapshot?: (file: string) => string;
  /** Directory the snapshot is written to. Default: `os.tmpdir()`. */
  dir?: () => string;
  /** Monotonic-ish timestamp used in the snapshot filename. Default: `Date.now`. */
  now?: () => number;
}

