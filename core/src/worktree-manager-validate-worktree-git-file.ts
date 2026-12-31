// Split from worktree-manager.ts by scripts/split-module.mjs (move-only; verified by scripts/verify-split.mjs).
import * as fs from 'fs';
import * as path from 'path';
import { isWithin } from './worktree-manager-parse-pr-reference';
import { linkDirectory } from './utils/path';

/** Extract a Node errno string (e.g. 'EACCES') from a thrown fs error, or ''. */
export function errnoCodeOf(err: unknown): string {
  return (err && typeof err === 'object' && typeof (err as { code?: unknown }).code === 'string')
    ? (err as { code: string }).code
    : '';
}

/**
 * Symlink large shared directories (default `node_modules`) from the source repo
 * into a new worktree so each worktree reuses one install.
 *
 * Returns the list of human-readable WARNINGS for dirs that failed with an
 * UNEXPECTED error, so the caller can surface them instead of leaving a silent
 * failure (parity with the reference's symlinkDirectories, utils/worktree.ts:L109-L136).
 * Benign cases are NOT warnings: ENOENT (source missing) and EEXIST (target
 * already present) are expected races and stay silent; any other errno
 * (EACCES/EPERM permission denied, ENOSYS on a filesystem that forbids symlinks)
 * is collected so a genuine failure is debuggable. Each dir is still guarded by
 * the path-traversal containment check on both roots.
 */
export function symlinkLargeDirectories(sourceCwd: string, worktreePath: string, dirs: string[] = ['node_modules']): string[] {
  const warnings: string[] = [];
  for (const dir of dirs) {
    const source = path.join(sourceCwd, dir);
    const target = path.join(worktreePath, dir);
    // Path-traversal guard: a poisoned dir name must not escape either root.
    if (!isWithin(sourceCwd, source) || !isWithin(worktreePath, target)) continue;
    try {
      if (fs.existsSync(source) && !fs.existsSync(target)) {
        linkDirectory(source, target);
      }
    } catch (err: unknown) {
      const code = errnoCodeOf(err);
      // ENOENT/EEXIST are benign races; surface anything else so an EACCES/EPERM/
      // ENOSYS failure is not indistinguishable from the benign case.
      if (code !== 'ENOENT' && code !== 'EEXIST') {
        // fs.symlinkSync / existsSync failures always carry an errno code.
        warnings.push(`could not symlink ${dir}: ${code}`);
      }
    }
  }
  return warnings;
}

export function copyDirRecursive(src: string, dest: string): void {
  fs.mkdirSync(dest, { recursive: true });
  for (const entry of fs.readdirSync(src, { withFileTypes: true })) {
    const srcPath = path.join(src, entry.name);
    const destPath = path.join(dest, entry.name);
    if (entry.isDirectory()) {
      copyDirRecursive(srcPath, destPath);
    } else {
      fs.copyFileSync(srcPath, destPath);
    }
  }
}
