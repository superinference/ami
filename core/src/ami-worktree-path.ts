/**
 * The part of a path inside one of AMI's worktrees (`<project>/.ami/worktrees/<name>/<rest>` → `<rest>`), or null when
 * the path is not inside one. A worktree is a checkout of the project, so the sensitive-path checks judge `<rest>` as
 * they would a project path: its `.git` and its own `.ami/` stay sensitive, its source files do not. Backslashes count
 * as separators; the worktree folder itself (no `<rest>`) is not inside it.
 */
export function pathWithinAmiWorktree(p: string): string | null {
  const m = /(?:^|\/)\.ami\/worktrees\/[^/]+\/(.+)$/.exec(p.replace(/\\/g, '/'));
  return m ? m[1]! : null;
}
