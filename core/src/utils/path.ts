import * as path from 'path';
import * as os from 'os';
import * as fs from 'fs';
import { maybePosixToWindows } from './windows-paths';

/**
 * Dependency-injection seam for the host platform. The containment check folds
 * case on case-insensitive filesystems (Windows, macOS); production reads the
 * real `process.platform`, tests override it to exercise the win32/darwin arms
 * deterministically on any host.
 *
 * [FUNCTIONAL CHANGE] New seam so case-insensitive boundary comparison is
 * testable without running on Windows/macOS.
 */
export const _pathHooks: { platform: NodeJS.Platform } = { platform: process.platform };

/**
 * Normalize a path for a case-insensitive containment comparison on filesystems
 * that are case-insensitive (Windows NTFS, macOS HFS+/APFS default): the whole
 * path is lower-cased so `C:\Users\Foo` and `c:\users\foo` — or `/Users/Foo` and
 * `/users/foo` — compare equal. On case-sensitive platforms (Linux) the path is
 * returned unchanged. Lower-casing the entire path subsumes the reference's
 * Windows drive-letter upper-casing (both make `c:` and `C:` match) while also
 * matching the reference's macOS `normalizeCaseForComparison` fold.
 *
 * [FUNCTIONAL CHANGE] New helper — case-insensitive path containment parity.
 */
export function normalizeCaseForComparison(p: string): string {
  const plat = _pathHooks.platform;
  if (plat === 'win32' || plat === 'darwin') {
    return p.toLowerCase();
  }
  return p;
}

/**
 * Resolves `~` to the user's home directory, resolves relative paths against
 * the provided cwd, and normalizes the result.
 *
 * Hardening (the reference path-utility parity, all additive):
 *   - `cwd` is optional and defaults to `process.cwd()`.
 *   - Non-string arguments are rejected with a descriptive `TypeError`.
 *   - NUL bytes in either argument are rejected (a `\0` can truncate a path at
 *     the C/syscall boundary and slip past the lexical safety check).
 *   - Empty / whitespace-only input short-circuits to the normalized cwd.
 *   - The returned path is Unicode NFC-normalized so the containment boundary
 *     is canonical (visually-identical paths compare equal).
 *
 * @throws {TypeError} if `filePath` or `cwd` is not a string
 * @throws {Error} if `filePath` or `cwd` contains a NUL byte
 */
export function expandPath(filePath: string, cwd: string = process.cwd()): string {
  // Input validation: reject non-string arguments with a descriptive TypeError.
  if (typeof filePath !== 'string') {
    throw new TypeError(`Path must be a string, received ${typeof filePath}`);
  }
  if (typeof cwd !== 'string') {
    throw new TypeError(`cwd must be a string, received ${typeof cwd}`);
  }

  // Security: reject NUL bytes before any resolution. A NUL truncates the path
  // at the syscall boundary, so "/safe\0/../../etc/passwd" would pass a lexical
  // descendant check while the kernel opens "/safe".
  if (filePath.includes('\0') || cwd.includes('\0')) {
    throw new Error('Path contains null bytes');
  }

  // Empty / whitespace-only paths resolve to the normalized cwd.
  const trimmed = filePath.trim();
  if (trimmed === '') {
    return path.normalize(cwd).normalize('NFC');
  }

  let resolved = trimmed;

  // Expand leading ~ to the home directory
  if (resolved === '~' || resolved.startsWith('~/') || resolved.startsWith('~\\')) {
    resolved = path.join(userHomeDir(), resolved.slice(1));
  }

  // On Windows, convert POSIX-style drive paths (e.g. `/c/Users/...` from Git
  // Bash / MSYS2 / Cygwin) to native form (`C:\Users\...`) so the absolute
  // check below and all downstream fs calls see a real native path. No-op on
  // other platforms and on non-drive paths.
  resolved = maybePosixToWindows(resolved);

  // Resolve relative paths against cwd
  if (!path.isAbsolute(resolved)) {
    resolved = path.resolve(cwd, resolved);
  }

  // NFC-normalize so the containment boundary is Unicode-canonical.
  return path.normalize(resolved).normalize('NFC');
}

/**
 * Resolve an already-expanded path to its real (symlink-canonical) location and
 * return it Unicode NFC-normalized, so a permission/boundary comparison is made
 * against a canonical form.
 *
 * On an NFD-storing filesystem (e.g. macOS) `fs.realpathSync` reports the
 * decomposed on-disk spelling of a name; without re-normalizing to NFC the same
 * file has a different byte string than an NFC-stored cwd/rule, so an
 * in-workspace file is judged outside the workspace and an NFD-spelled path can
 * evade an NFC deny/allow rule. Mirrors the reference's
 * `fs.realpathSync(path).normalize('NFC')` in getPathsForPermissionCheck.
 *
 * A path that does not yet exist (a write target) cannot be realpath-resolved, so
 * the already-expanded input (which `expandPath` returns NFC-normalized) is
 * returned unchanged.
 *
 * [FUNCTIONAL CHANGE] New exported helper — NFC canonicalization of realpath
 * output for permission checks. The `realpath` parameter is a dependency-
 * injection seam for tests; it defaults to `fs.realpathSync`.
 */
export function realpathNFC(
  expandedPath: string,
  realpath: (p: string) => string = fs.realpathSync,
): string {
  try {
    return realpath(expandedPath).normalize('NFC');
  } catch {
    // Not-yet-existing path (write target) — keep the already-NFC input.
    return expandedPath;
  }
}

/**
 * Rejects path inputs whose spelling is interpreted literally at validation time
 * but re-expanded differently by the shell at execution time — a TOCTOU gap the
 * file tools must close before trusting a model-supplied path:
 *
 *   - Unresolved tilde-expansion variants (`~user`, `~+`, `~-`, `~N`). `expandPath`
 *     only resolves bare `~`, `~/` and `~\`; anything else that still starts with
 *     `~` is left literal and resolved relative to cwd (`<cwd>/~root/...`) while a
 *     shell would expand it to a different real path (`~root` → `/var/root`,
 *     `~+` → `$PWD`, `~-` → `$OLDPWD`).
 *   - Shell-expansion syntax: `$VAR`/`${VAR}`/`$(cmd)` (Unix), `%VAR%` (Windows),
 *     or a leading `=` (zsh equals-expansion, e.g. `=rg` → `/usr/bin/rg`).
 *
 * Returns a human-readable reason string when the path must be rejected, or
 * `null` when it is safe to resolve. Mirrors the reference's `validatePath` tilde-
 * variant / shell-expansion guards (permissions/pathValidation.ts).
 *
 * [FUNCTIONAL CHANGE] New exported validator consumed by the file-tool path
 * guard (`tool-utils.validateFilePath`).
 */
export function validatePathExpansionSafety(filePath: string): string | null {
  if (typeof filePath !== 'string') return null;
  // A tilde that is NOT the bare `~`, `~/…` or `~\…` form expandPath handles.
  if (/^~[^/\\]/.test(filePath)) {
    return 'Tilde expansion variants (~user, ~+, ~-) in paths are not allowed; specify an explicit path.';
  }
  if (filePath.includes('$') || filePath.includes('%') || filePath.startsWith('=')) {
    return 'Shell expansion syntax ($, %, or a leading =) in paths is not allowed; specify an explicit path.';
  }
  return null;
}

// ---------------------------------------------------------------------------
// FUNCTIONAL PARITY ADDITIONS (additive superset — the reference path display /
// containment parity). None of the above behavior is removed; the helpers below
// are new public API plus a hardening of the shared containment check.
// ---------------------------------------------------------------------------

/**
 * Whether `target` lies outside `folder`, comparing the two paths as written. On
 * Windows a target on another drive has no relative path: `relative` returns it
 * whole, which is outside too.
 */
export function leavesFolder(folder: string, target: string, p: typeof path.posix = path): boolean {
  const rel = p.relative(folder, target);
  return p.isAbsolute(rel) || rel.split(p.sep)[0] === '..';
}

/**
 * Link `link` to the directory `target` (absolute). On Windows a directory
 * symlink needs administrator rights or Developer Mode and a junction needs
 * neither; only a network share, which a junction cannot point at, takes a
 * symlink. Other systems ignore the type.
 */
export function linkDirectory(
  target: string,
  link: string,
  symlink: (target: string, link: string, type: 'dir' | 'junction') => void = fs.symlinkSync,
): void {
  symlink(target, link, target.startsWith('\\\\') ? 'dir' : 'junction');
}

/**
 * Strip a single trailing path separator (POSIX `/` or Windows `\`) from a
 * path, but never strip the separator off a filesystem root (`/`, `C:\`).
 * Used to normalize boundary comparisons so a caller-supplied `cwd` of
 * `/a/b/` behaves identically to `/a/b`.
 *
 * [FUNCTIONAL CHANGE] New exported helper.
 */
export function stripTrailingSep(p: string): string {
  // Do not strip the separator that belongs to a root like "/" or "C:\" (an
  // empty path is its own root too).
  const parsed = path.parse(p);
  if (p === parsed.root) return p;
  if ((p.endsWith('/') || p.endsWith('\\')) && p.slice(0, -1) !== parsed.root.replace(/[/\\]$/, '')) {
    return p.slice(0, -1);
  }
  return p;
}

/**
 * Checks whether `child` is the same as or a descendant of `parent`.
 * Both paths are expected to be normalized absolute paths.
 *
 * [FUNCTIONAL CHANGE] Hardened: a `parent` carrying a trailing separator
 * (e.g. a cwd of `/home/user/project/`) is now treated the same as one
 * without it, so an otherwise-equal child is correctly recognized as inside
 * the boundary. Previously `isDescendant('/a/b', '/a/b/')` returned false.
 */
function isDescendant(child: string, parent: string): boolean {
  // Case-fold both sides on case-insensitive filesystems so a path whose casing
  // (including the Windows drive letter) differs from the recorded boundary is
  // still recognized as inside it — otherwise a genuinely-contained path is
  // spuriously rejected on Windows/macOS and mis-drives permission/scope checks.
  const normalizedParent = normalizeCaseForComparison(stripTrailingSep(parent));
  const normalizedChild = normalizeCaseForComparison(stripTrailingSep(child));
  // Ensure trailing separator so "/home/user2" is not matched by "/home/user"
  const parentPrefix = normalizedParent.endsWith(path.sep)
    ? normalizedParent
    : normalizedParent + path.sep;
  return normalizedChild === normalizedParent || normalizedChild.startsWith(parentPrefix);
}

/**
 * Public containment check: returns true when `childPath` is the same as, or
 * nested inside, `parentPath`. Both arguments are expanded (so `~` and
 * relative inputs are resolved against `cwd`) before comparison, making this
 * safe to call on raw user-supplied paths.
 *
 * [FUNCTIONAL CHANGE] New exported helper (exposes the previously-private
 * containment primitive and tolerates trailing separators / tilde / relative
 * inputs). Mirrors the reference's workspace-containment checks.
 */
export function isPathWithin(childPath: string, parentPath: string, cwd: string = process.cwd()): boolean {
  const resolvedChild = expandPath(childPath, cwd);
  const resolvedParent = expandPath(parentPath, cwd);
  return isDescendant(resolvedChild, resolvedParent);
}

/**
 * Symmetric path-overlap check: returns true when `a` and `b` refer to the same
 * path, or when EITHER one is nested inside the other — i.e. they share a common
 * subtree. Unlike {@link isPathWithin} (a one-directional "child inside parent"
 * test), this is direction-agnostic: `pathsOverlap('/a/b', '/a')` and
 * `pathsOverlap('/a', '/a/b')` are both true. A filesystem root (`/`, `C:\`) is
 * treated as overlapping every path on its volume, since the root contains
 * everything (covered naturally by the containment check — the root is an
 * ancestor of all absolute paths).
 *
 * Both inputs are expanded (`~`, relative, trailing-separator and NFC handled by
 * {@link expandPath}) and the comparison is boundary-safe and case-folded on
 * case-insensitive filesystems via the shared {@link isDescendant} primitive, so
 * `/a/bc` does NOT overlap `/a/b` (no shared subtree) while `/a/b/c` does.
 *
 * Mirrors the reference's `pathsOverlap` (utils/plugins/orphanedPluginFilter.ts)
 * — the prefix/equality/root/win32-case overlap test — but reuses AMI's canonical
 * containment helper (which also folds case on macOS) instead of a second
 * normalize/prefix implementation.
 *
 * [FUNCTIONAL CHANGE] New exported helper — symmetric, root- and case-aware path
 * overlap primitive.
 */
export function pathsOverlap(a: string, b: string, cwd: string = process.cwd()): boolean {
  const ra = expandPath(a, cwd);
  const rb = expandPath(b, cwd);
  return isDescendant(ra, rb) || isDescendant(rb, ra);
}

/**
 * The user's home directory for building user-scope paths (`~/.ami/...`). An empty HOME counts as unset, then
 * USERPROFILE, then the OS account's home: never an empty string, which `path.join` would turn into a path relative
 * to the current directory, so a "user" file would silently land in the project.
 */
export function userHomeDir(env: NodeJS.ProcessEnv = process.env): string {
  return env.HOME || env.USERPROFILE || accountHomeDir();
}

/** The process's home, else the OS account's from the password database: os.homedir() hands back an empty HOME as
 *  it is, and only then is the password database consulted. */
function accountHomeDir(): string {
  const processHome = os.homedir();
  if (processHome) return processHome;
  try {
    return os.userInfo().homedir;
  } catch {
    return processHome; // no passwd entry for this uid
  }
}

/**
 * Abbreviates an absolute path that lives under the user's home directory to
 * tilde form for display: `/home/user/x` -> `~/x`, and the home directory
 * itself -> `~`. Paths outside home are returned unchanged. A trailing
 * separator on the input is preserved.
 *
 * [FUNCTIONAL CHANGE] New exported helper — tilde-display abbreviation parity
 * with the reference's path rendering.
 */
export function abbreviateHome(filePath: string, home: string = userHomeDir()): string {
  const normalizedHome = stripTrailingSep(path.normalize(home).normalize('NFC'));
  const hadTrailing = /[/\\]$/.test(filePath);
  const normalized = path.normalize(filePath).normalize('NFC');
  const bare = stripTrailingSep(normalized);

  if (bare === normalizedHome) {
    return hadTrailing && normalized !== bare ? '~' + path.sep : '~';
  }

  const homePrefix = normalizedHome.endsWith(path.sep) ? normalizedHome : normalizedHome + path.sep;
  if (bare.startsWith(homePrefix)) {
    const rest = bare.slice(homePrefix.length);
    const abbreviated = '~' + path.sep + rest;
    return hadTrailing && normalized !== bare ? abbreviated + path.sep : abbreviated;
  }

  return filePath;
}

