// Split from memory.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as fsp from 'fs/promises';

/** Per-file upper bound when scanning the memory dir: a single runaway file must
 *  not be slurped whole into the context/scan. */
export const MAX_MEMORY_FILE_BYTES = 256 * 1024;

/**
 * Read only the first `maxLines` lines of a file via a BOUNDED byte read (open +
 * single `readSync` of a fixed window), never loading the whole file. Backs the
 * header-only {@link MemoryManager.scanMemoryHeaders} so a frontmatter scan over
 * many memories can't be forced to slurp a runaway body. A YAML frontmatter block
 * is tiny, so a generous byte window comfortably contains `maxLines` lines; the
 * window is clamped to {@link MAX_MEMORY_FILE_BYTES} and the result trimmed to
 * `maxLines`. The fd is always closed, even on a partial/failed read.
 */
export function readFileHeadBounded(filePath: string, maxLines: number): string {
  // ~512 bytes/line is a generous upper bound for a frontmatter line; cap the
  // whole window so even a pathological single-line file can't blow the read.
  const windowBytes = Math.min(MAX_MEMORY_FILE_BYTES, Math.max(4096, maxLines * 512));
  const fd = fs.openSync(filePath, 'r');
  try {
    const buf = Buffer.allocUnsafe(windowBytes);
    const bytesRead = fs.readSync(fd, buf, 0, windowBytes, 0);
    return buf.toString('utf-8', 0, bytesRead).split('\n').slice(0, maxLines).join('\n');
  } finally {
    fs.closeSync(fd);
  }
}

/**
 * Async sibling of {@link readFileHeadBounded}: read the bounded frontmatter
 * window via `fs/promises` so many memory headers can be read concurrently, and
 * forward an optional {@link AbortSignal} so a slow/large scan is cancellable
 * mid-flight (parity: the reference's `readFileInRange(..., signal)` used by
 * `scanMemoryFiles`). The signal is checked once the handle is open (the point a
 * large read would block); the handle is always closed, even on abort/failure.
 */
export async function readFileHeadBoundedAsync(
  filePath: string,
  maxLines: number,
  signal?: AbortSignal,
): Promise<string> {
  const windowBytes = Math.min(MAX_MEMORY_FILE_BYTES, Math.max(4096, maxLines * 512));
  const fh = await fsp.open(filePath, 'r');
  try {
    signal?.throwIfAborted();
    const buf = Buffer.allocUnsafe(windowBytes);
    const { bytesRead } = await fh.read(buf, 0, windowBytes, 0);
    return buf.toString('utf-8', 0, bytesRead).split('\n').slice(0, maxLines).join('\n');
  } finally {
    await fh.close();
  }
}
