import { execFileSync } from 'child_process';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';

/**
 * Centralized ripgrep binary resolution shared by the grep and glob tools, plus a
 * cached availability self-test. Mirrors the reference's `utils/ripgrep.ts`
 * (getRipgrepConfig / getRipgrepStatus / testRipgrepOnFirstUse), adapted to AMI:
 * AMI ships no bundled ripgrep: "builtin" means an operator-configured binary path
 * (AMI_RIPGREP_PATH) or the copy AMI installed for itself under `~/.ami/bin`, and "system"
 * means the PATH-resolved `rg`.
 */

/** Env knob: when falsy, never use an operator-configured binary — force system `rg`. */
export const USE_BUILTIN_RIPGREP_ENV = 'USE_BUILTIN_RIPGREP';
/** Env knob: an explicit ripgrep binary path to prefer (the AMI "builtin" slot). */
export const RIPGREP_PATH_ENV = 'AMI_RIPGREP_PATH';

/**
 * Directory AMI keeps tools it installed for itself (`~/.ami/bin`). Nothing here is
 * ever on the user's PATH; search resolves a binary from it only when no `rg` is on PATH.
 */
export function managedBinDir(homeDir: string = os.homedir()): string {
  return path.join(homeDir, '.ami', 'bin');
}

/** Full path of the AMI-managed ripgrep binary (it may not exist yet). */
export function managedRipgrepPath(
  homeDir: string = os.homedir(),
  platform: NodeJS.Platform = process.platform,
): string {
  return path.join(managedBinDir(homeDir), platform === 'win32' ? 'rg.exe' : 'rg');
}

const onPathCache = new Map<string, boolean>();

/**
 * True when an executable file named `cmd` is reachable through `env.PATH`. Scans the
 * directories itself rather than spawning, so a shell FUNCTION or alias named `rg` (which
 * a child process cannot run) does not count as ripgrep being installed. Cached per PATH
 * value; {@link resetRipgrepStatus} clears it.
 */
export function isOnPath(
  cmd: string,
  env: NodeJS.ProcessEnv = process.env,
  platform: NodeJS.Platform = process.platform,
): boolean {
  const raw = env.PATH ?? env.Path ?? '';
  const key = `${platform}\0${cmd}\0${raw}`;
  const hit = onPathCache.get(key);
  if (hit !== undefined) return hit;
  const names = platform === 'win32' ? [`${cmd}.exe`, `${cmd}.cmd`, cmd] : [cmd];
  let found = false;
  for (const dir of raw.split(platform === 'win32' ? ';' : ':')) {
    if (!dir) continue;
    for (const name of names) {
      try {
        const full = path.join(dir, name);
        if (!fs.statSync(full).isFile()) continue;
        if (platform !== 'win32') fs.accessSync(full, fs.constants.X_OK);
        found = true;
        break;
      } catch { /* not here */ }
    }
    if (found) break;
  }
  onPathCache.set(key, found);
  return found;
}

export const RIPGREP_MODES = ['system', 'builtin', 'config'] as const;
export type RipgrepMode = (typeof RIPGREP_MODES)[number];

/** A config-level ripgrep override (from `sandbox.ripgrep` in settings): an explicit
 *  binary plus optional extra flags, taking precedence over the env waterfall. */
export interface RipgrepOverride {
  command: string;
  args?: string[];
  /** The argv[0] the child should see, independent of the spawned binary path.
   *  Mirrors the reference's `sandbox.ripgrep.argv0`: a multi-call / busybox-style
   *  binary (one executable dispatching on argv[0]) needs argv[0]==='rg' to behave
   *  as ripgrep even when `command` is the wrapper path. Omitted → the OS default
   *  (argv[0] === the spawned path). */
  argv0?: string;
}

export interface RipgrepConfig {
  mode: RipgrepMode;
  /** The command to spawn: either the bare name `rg` or an operator-configured path. */
  command: string;
  /** Extra flags prepended to every invocation (from a config-level override). */
  args?: string[];
  /** Explicit argv[0] for the spawned child (from `sandbox.ripgrep.argv0`), passed
   *  through to the spawn/execFile `argv0` option so a multi-call ripgrep binary is
   *  dispatched correctly. Only ever set alongside a `config`-mode `command`. */
  argv0?: string;
}

/**
 * True unless the env value is an explicit falsy literal ("0"/"false"/"no"/"off",
 * case-insensitive). Unset/empty defaults TRUE, matching the reference's
 * USE_BUILTIN_RIPGREP default-on behavior.
 */
function useBuiltinDefaultTrue(raw: string | undefined): boolean {
  const v = (raw ?? '').trim().toLowerCase();
  if (v === '') return true;
  return v !== '0' && v !== 'false' && v !== 'no' && v !== 'off';
}

/**
 * Resolve which ripgrep binary the search tools should spawn.
 *
 * - A config-level `override` (from `sandbox.ripgrep`) with a non-empty `command`
 *   WINS over everything → mode `config`, carrying its optional extra `args` and
 *   optional explicit `argv0` (for multi-call ripgrep binaries).
 * - `USE_BUILTIN_RIPGREP` truthy (default) AND `AMI_RIPGREP_PATH` set → the
 *   configured path, mode `builtin`.
 * - No `rg` on PATH but an AMI-installed copy exists at `~/.ami/bin/rg` → that
 *   path, mode `builtin` (see ripgrep-install.ts).
 * - Otherwise → the bare name `rg`, mode `system`.
 *
 * SECURITY: when falling back we return the bare command name `rg` (never a
 * relative path) so the OS resolves it via PATH and a planted `./rg` in the cwd
 * cannot be executed (PATH-hijack protection, mirroring the reference).
 */
export function resolveRipgrepConfig(
  env: NodeJS.ProcessEnv = process.env,
  override?: RipgrepOverride,
): RipgrepConfig {
  const overrideCommand = (override?.command ?? '').trim();
  if (overrideCommand) {
    const args = (override?.args ?? []).map((a) => a.trim()).filter((a) => a !== '');
    const argv0 = (override?.argv0 ?? '').trim();
    const config: RipgrepConfig = { mode: 'config', command: overrideCommand };
    if (args.length) config.args = args;
    if (argv0) config.argv0 = argv0;
    return config;
  }
  const useBuiltin = useBuiltinDefaultTrue(env[USE_BUILTIN_RIPGREP_ENV]);
  const configured = (env[RIPGREP_PATH_ENV] ?? '').trim();
  if (useBuiltin && configured) {
    return { mode: 'builtin', command: configured };
  }
  // No operator override and no `rg` on PATH: use the copy AMI installed for itself
  // (`~/.ami/bin/rg`, see ripgrep-install.ts), when it exists. A PATH `rg` always wins.
  if (useBuiltin && !isOnPath('rg', env)) {
    const home = env.HOME ?? env.USERPROFILE;
    const managed = managedRipgrepPath(home || os.homedir());
    try {
      if (fs.statSync(managed).isFile()) return { mode: 'builtin', command: managed };
    } catch { /* not installed */ }
  }
  return { mode: 'system', command: 'rg' };
}

/**
 * Indirection seam for the version probe so tests can simulate a working / broken /
 * missing ripgrep without spawning a real binary. Production uses `execFileSync`.
 */
export const ripgrepHooks: { execFileSync: typeof execFileSync } = { execFileSync };

// Cached availability status (singleton), keyed by the resolved command so a config
// change (e.g. AMI_RIPGREP_PATH set at runtime) re-probes instead of serving a stale
// result. Mirrors the reference's `ripgrepStatus` singleton + `testRipgrepOnFirstUse`.
let ripgrepStatus: { working: boolean; lastTested: number; config: RipgrepConfig } | null = null;

/** Clear the cached probe result (used by tests and after a config change). */
export function resetRipgrepStatus(): void {
  ripgrepStatus = null;
  onPathCache.clear();
}

/**
 * Report ripgrep status WITHOUT probing: the resolved mode + binary path and the
 * last cached working flag (`null` when never tested). Mirrors the reference's
 * `getRipgrepStatus()` "return config immediately, working if available".
 */
export function getRipgrepStatus(env: NodeJS.ProcessEnv = process.env): {
  mode: RipgrepMode;
  path: string;
  working: boolean | null;
} {
  const config = resolveRipgrepConfig(env);
  const working = ripgrepStatus && ripgrepStatus.config.command === config.command
    ? ripgrepStatus.working
    : null;
  return { mode: config.mode, path: config.command, working };
}

/**
 * Functionally probe ripgrep (`<rg> --version`) and cache the result. A second call
 * returns the cache unless the resolved binary changed. "Working" requires a clean
 * exit AND version output that starts with `ripgrep ` (a wrong binary on PATH that
 * exits 0 but is not ripgrep is reported as not working). Mirrors the reference's
 * `testRipgrepOnFirstUse`.
 */
export function probeRipgrep(env: NodeJS.ProcessEnv = process.env): boolean {
  const config = resolveRipgrepConfig(env);
  if (ripgrepStatus && ripgrepStatus.config.command === config.command) {
    return ripgrepStatus.working;
  }
  let working = false;
  try {
    // `encoding: 'utf8'` makes execFileSync return a string (not a Buffer).
    const out = ripgrepHooks.execFileSync(config.command, ['--version'], {
      timeout: 5000,
      encoding: 'utf8',
    });
    working = typeof out === 'string' && out.startsWith('ripgrep ');
  } catch {
    working = false;
  }
  ripgrepStatus = { working, lastTested: Date.now(), config };
  return working;
}
