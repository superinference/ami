// Split from config.ts by hand extraction (wave).
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV, ManagedConfigError, isWorldWritable, managedOverrideUntrustedAllowed } from './config-strip-jsonc-comments';
import { errorMessage } from './credential-guard';
import { fsHooks } from './config-fs-hooks';
import type { ProjectConfig } from './config';

/**
 * Platform(+PROGRAMDATA)-keyed memo of the managed-config DEVICE-DEFAULT path, so
 * the platform switch + join runs once per platform instead of on every resolve
 * (parity: the reference's lodash-memoized `getManagedFilePath`). Keyed by platform (and, on
 * Windows, the PROGRAMDATA that feeds the path) rather than memoized unconditionally,
 * so a forced different `process.platform` / `PROGRAMDATA` still resolves correctly.
 */
const managedPathCache = new Map<string, string>();
/**
 * The OS-conventional device-level managed-config path (no env override), memoized per
 * platform. See {@link managedPathCache}. {@link getManagedConfigPath} applies the
 * `SUPERINFERENCE_MANAGED_CONFIG` override first, then falls back here.
 */
function getManagedConfigDefaultPath(): string {
  const key = process.platform === 'win32'
    ? `win32|${process.env.PROGRAMDATA || ''}`
    : String(process.platform);
  const hit = managedPathCache.get(key);
  if (hit !== undefined) return hit;
  let resolved: string;
  switch (process.platform) {
    case 'darwin':
      resolved = '/Library/Application Support/SuperInference/config.json';
      break;
    case 'win32':
      resolved = path.join(process.env.PROGRAMDATA || 'C:\\ProgramData', 'SuperInference', 'config.json');
      break;
    default:
      resolved = '/etc/superinference/config.json';
  }
  managedPathCache.set(key, resolved);
  return resolved;
}
/**
 * The managed-config base file path. An explicit `SUPERINFERENCE_MANAGED_CONFIG`
 * env var always wins (testing / non-standard deployments); otherwise the default
 * is PLATFORM-SPECIFIC so an enterprise policy lands in the OS-conventional
 * machine-wide location an administrator actually writes to — mirroring the reference
 * Code's `getManagedFilePath` platform switch:
 *
 *   - macOS   → `/Library/Application Support/SuperInference/config.json`
 *   - Windows → `%PROGRAMDATA%\SuperInference\config.json` (falls back to the
 *               conventional `C:\ProgramData` when PROGRAMDATA is unset)
 *   - Linux/other → `/etc/superinference/config.json`
 *
 * Previously this was hardcoded to the Linux `/etc` path on every platform, so a
 * managed policy deployed to the macOS/Windows convention was never read.
 */
export function getManagedConfigPath(): string {
  const override = process.env.SUPERINFERENCE_MANAGED_CONFIG;
  if (override) return override;
  // The OS-conventional device-level path is memoized per platform (see
  // {@link getManagedConfigDefaultPath}) so the switch + join runs once per process.
  return getManagedConfigDefaultPath();
}

/**
 * Build the ORDERED list of candidate managed-config sources, highest-priority
 * first. {@link loadManagedConfig} reads the first candidate that exists on disk,
 * so an org pushing BOTH a device-level profile and a per-user override has the
 * per-user one win — mirroring the reference's `getMacOSPlistPaths()` per-user >
 * device-level ordering (AMI previously resolved exactly ONE managed path with no
 * precedence).
 *
 *   - An explicit `SUPERINFERENCE_MANAGED_CONFIG` env var is authoritative: the
 *     single candidate (testing / non-standard deployments), unchanged from before.
 *   - macOS → per-user `/Library/Managed Preferences/<user>/SuperInference/config.json`
 *     (highest), then device-level `/Library/Managed Preferences/SuperInference/config.json`,
 *     then the legacy `/Library/Application Support/SuperInference/config.json`
 *     ({@link getManagedConfigPath}) as a back-compat device fallback. Username
 *     resolution is wrapped so a failed `os.userInfo()` (some sandboxes throw) still
 *     yields the device-level candidates. Parity: the reference's per-user > device plist order.
 *   - Windows / Linux → the single {@link getManagedConfigPath} default (ProgramData /
 *     `/etc`); there is no second native tier to layer, so the list has one entry.
 *
 * {@link getManagedConfigPath} (used for the drop-in dir, the managed `permissions.json`
 * location, and diagnostics) is unchanged — it remains the device-level default and is
 * always the LAST candidate, so this function is a pure additive superset.
 */
export function getManagedConfigPaths(
  deps: { userInfo?: () => { username: string } } = {},
): string[] {
  const override = process.env.SUPERINFERENCE_MANAGED_CONFIG;
  if (override) return [override];
  const deviceDefault = getManagedConfigPath();
  if (process.platform !== 'darwin') return [deviceDefault];
  const candidates: string[] = [];
  try {
    // Injectable so tests can drive the uid-less-sandbox throw without mocking
    // the non-configurable `os.userInfo` ESM export.
    const username = (deps.userInfo ?? (() => os.userInfo()))().username;
    if (username) {
      candidates.push(`/Library/Managed Preferences/${username}/SuperInference/config.json`);
    }
  } catch {
    // os.userInfo() can throw in a uid-less sandbox — fall through to the device paths.
  }
  candidates.push('/Library/Managed Preferences/SuperInference/config.json');
  // Deduplicate: the legacy Application Support default is appended last unless an
  // earlier candidate already named it (so the list never carries a repeat).
  if (!candidates.includes(deviceDefault)) candidates.push(deviceDefault);
  return candidates;
}

/**
 * The managed drop-in directory (`<managedBase>/config.d`). Admins can layer
 * additional managed policy as individual `*.json` files here instead of editing
 * one monolithic file (parity: the reference's managed-settings.d/ drop-ins).
 */
export function getManagedDropInDir(): string {
  return path.join(path.dirname(getManagedConfigPath()), 'config.d');
}

/**
 * Decide whether a managed `config.d/` directory entry is eligible to be read as a
 * policy fragment. Parity: the reference's managed-settings.d enumeration guard, which
 * defensively skips anything that is not a regular file or a symlink, does not end in
 * `.json`, or is a dotfile. AMI previously filtered ONLY on the `.json` suffix, so a
 * hidden sidecar/editor-swap file (`.10-team.json.swp` is excluded by suffix, but a
 * `.hidden.json` dotfile was NOT) could be read as policy, and a `*.json` NAMED entry
 * that is actually a directory / FIFO / socket / device slipped past the suffix filter
 * — a FIFO is the dangerous case: `readFileSync` on it BLOCKS indefinitely waiting for
 * a writer (a trivial DoS if an attacker can plant one in the drop-in dir).
 *
 * Eligibility (all must hold):
 *   - the name is NOT a dotfile (does not start with `.`);
 *   - the name ends in `.json`;
 *   - the on-disk TYPE is a regular file or a symlink (never a dir/FIFO/socket/device).
 *
 * `lstatSync` is used so the type decision does not follow a symlink — a symlinked
 * fragment is still enumerated here but is refused later by {@link assertTrustedManagedFile}
 * (AMI refuses symlinked managed sources outright), matching AMI's stricter trust stance
 * while keeping the reference's enumeration shape. When the stat seam cannot report a type (a
 * minimal test stub without `isFile`), the entry falls back to eligible — the per-file
 * read + trust check downstream still fails closed on a genuinely bad entry.
 */
export function isEligibleManagedDropIn(name: string, dir: string): boolean {
  if (name.startsWith('.') || !name.endsWith('.json')) return false;
  let st: fs.Stats;
  try {
    st = fsHooks.lstatSync(path.join(dir, name));
  } catch {
    // Unreadable/vanished between readdir and lstat — treat as absent.
    return false;
  }
  if (typeof st.isFile !== 'function') return true;
  return st.isFile() || st.isSymbolicLink();
}

export function clearManagedPathCache(): void { managedPathCache.clear(); }
