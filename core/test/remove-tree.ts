import * as fs from 'node:fs';

/**
 * Delete a test's folder, waiting out a program in it that is still exiting: Windows keeps an
 * executable locked for a moment afterwards, and `rmSync` then fails with EPERM.
 */
export function removeTree(dir: string, waitMs = 15_000): void {
  const deadline = Date.now() + waitMs;
  for (;;) {
    try {
      fs.rmSync(dir, { recursive: true, force: true });
      return;
    } catch (err) {
      const code = (err as NodeJS.ErrnoException).code ?? '';
      if (!['EPERM', 'EBUSY', 'ENOTEMPTY'].includes(code) || Date.now() >= deadline) throw err;
      Atomics.wait(new Int32Array(new SharedArrayBuffer(4)), 0, 0, 100);
    }
  }
}
