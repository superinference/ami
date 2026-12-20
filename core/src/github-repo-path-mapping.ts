
import { loadGlobalConfig, saveGlobalConfig } from './config';
import { detectCurrentRepository } from './detect-repository';
import { log } from './logger';
import { canonicalGitRoot } from './reference-journal';

/**
 * Persistent GitHub-repo -> local-clone-path registry with MRU ordering.
 *
 * Parity with the reference's `githubRepoPathMapping.ts`: AMI maintains a global-config
 * map (`githubRepoPaths`) keyed by the lowercased `owner/repo` -> a most-recently-used
 * list of that repo's known local clone roots. The clone a repo was most recently used
 * from is always first, so a repo-scoped feature can resolve "where on disk is a clone
 * of owner/repo?" without re-scanning the filesystem.
 *
 * The stored path is canonicalized so the same clone always maps to one entry — reusing
 * AMI's established project-identity canonicalizer {@link canonicalGitRoot}, which already
 * performs the steps the reference's helper does inline (git-root resolution, symlink realpath,
 * NFC Unicode normalization) PLUS AMI's superset of mapping every linked worktree of a
 * repo to its single canonical main-worktree root. The repo KEY is lowercased for
 * case-insensitive matching.
 *
 * Divergence from the reference (intentional, §0c): the reference wraps each helper in a
 * try/catch because its `findGitRoot`/`realpath`/`getRemoteUrlForDir` THROW. AMI's
 * dependencies are all total/fail-soft (they return null/defaults on any error), so no
 * redundant outer catch is needed — the fire-and-forget startup contract is upheld by
 * those callees, not by a wrapper that could never fire.
 */

/** Lowercase the `owner/repo` repo key so matching is case-insensitive (parity). */
function repoKeyFor(repo: string): string {
  return repo.toLowerCase();
}

/** Read the whole repo->paths map from the global config, or `{}` when none exists. */
function readRegistry(): Record<string, string[]> {
  return loadGlobalConfig()?.githubRepoPaths ?? {};
}

/**
 * Update the GitHub-repo path mapping for `cwd` (default `process.cwd()`), promoting the
 * current canonical clone root to the FRONT of its repo's MRU list. Intended as
 * fire-and-forget startup work: it detects the current github.com repository and stores
 * its canonical git root.
 *
 * Algorithm (parity with the reference's `updateGithubRepoPathMapping`):
 *   - no github.com repo at `cwd` → no-op;
 *   - the canonical path is already at index 0 → short-circuit (no write);
 *   - otherwise remove any existing occurrence and prepend, so the most-recently-used
 *     clone is always first.
 */
export async function updateGithubRepoPathMapping(cwd: string = process.cwd()): Promise<void> {
  const repo = detectCurrentRepository(cwd);
  if (!repo) {
    log('github-repo-path-mapping', 'Not in a GitHub repository, skipping path mapping update');
    return;
  }

  // Canonical clone root: git-root (not an arbitrary subdirectory) + realpath + NFC,
  // via the shared project-identity canonicalizer (no duplicate git-root logic).
  const currentPath = canonicalGitRoot(cwd);
  const repoKey = repoKeyFor(repo);

  const existingPaths = readRegistry()[repoKey] ?? [];
  if (existingPaths[0] === currentPath) {
    // Already at the front — nothing to do.
    log('github-repo-path-mapping', `Path ${currentPath} already tracked for repo ${repoKey}`);
    return;
  }

  // Remove if present elsewhere (to promote to front), then prepend.
  const withoutCurrent = existingPaths.filter(p => p !== currentPath);
  const updatedPaths = [currentPath, ...withoutCurrent];

  saveGlobalConfig(current => ({
    ...current,
    githubRepoPaths: {
      ...current.githubRepoPaths,
      [repoKey]: updatedPaths,
    },
  }));

  log('github-repo-path-mapping', `Added ${currentPath} to tracked paths for repo ${repoKey}`);
}

