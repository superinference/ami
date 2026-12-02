// Split from memory.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as path from 'path';
import { INSTRUCTION_FILES } from './memory-memory-diagnostic';
import { logUnexpectedReadError } from './memory-truncate-entrypoint-content';

/**
 * Find the highest-priority instruction file in a directory.
 * Returns the absolute path if found, null otherwise.
 */
export function findInstructionFileInDir(
  dir: string,
  statSync: typeof fs.statSync = fs.statSync,
): string | null {
  for (const filename of INSTRUCTION_FILES) {
    const filePath = path.join(dir, filename);
    try {
      if (statSync(filePath).isFile()) {
        return filePath;
      }
    } catch (err) {
      // ENOENT/ENOTDIR (this candidate just isn't present) is the normal case;
      // an EACCES/EIO on a candidate that DOES exist is surfaced rather than
      // silently making the file undiscoverable (parity: errno-aware reads).
      logUnexpectedReadError(err, filePath);
    }
  }
  return null;
}