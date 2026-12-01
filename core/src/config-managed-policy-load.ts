// Split from config.ts by hand extraction (wave).
import * as fs from 'fs';
import * as path from 'path';
import { log as coreLog } from './logger';
import { readNativeManagedPolicy } from './managed-policy-source';
import { errorMessage } from './credential-guard';
import { JSON_SYNTAX_RECOVERY_HINT, MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV, ManagedConfigError, describeJsonType, isWorldWritable, managedOverrideUntrustedAllowed, mergeManagedLayer } from './config-strip-jsonc-comments';
import { salvageManagedConfig } from './config-validate-project-config-values';
import { parseJsonc } from './config-parse-jsonc';
import { fsHooks } from './config-fs-hooks';
import { getManagedConfigPaths, isEligibleManagedDropIn } from './config-managed-policy-paths';
import type { ProjectConfig } from './config';
import type { ManagedConfigCacheEntry } from './config-strip-jsonc-comments';

function assertTrustedManagedFile(configPath: string, relocatable = false): void {
  let stats: fs.Stats;
  try {
    stats = fsHooks.lstatSync(configPath);
  } catch (err) {
    throw new ManagedConfigError(`Managed config at ${configPath} could not be inspected: ${errorMessage(err)}`);
  }
  if (stats.isSymbolicLink()) {
    throw new ManagedConfigError(`Managed config at ${configPath} is a symlink; refusing to follow a redirected managed-policy source.`);
  }
  // POSIX mode bits / ownership are only meaningful where the platform models uid/gid.
  const getuid = process.getuid;
  if (typeof getuid !== 'function') return;
  if (isWorldWritable(stats.mode)) {
    throw new ManagedConfigError(`Managed config at ${configPath} is world-writable; refusing an untrusted managed-policy source (chmod o-w it).`);
  }
  // Stricter, admin-grade ownership trust for a user-relocatable override path (skippable
  // via the explicit opt-out seam). The fixed device-default path does not carry this — it
  // already lives in an admin-only OS location. A non-numeric uid (an exotic filesystem
  // that does not report ownership) is treated as indeterminate, not as a violation.
  if (!relocatable || managedOverrideUntrustedAllowed()) return;
  if (typeof stats.uid === 'number' && stats.uid !== 0 && stats.uid !== getuid.call(process)) {
    throw new ManagedConfigError(`Relocated managed config at ${configPath} (via SUPERINFERENCE_MANAGED_CONFIG) is owned by uid ${stats.uid} — refusing an override owned by neither root nor the current user (set ${MANAGED_CONFIG_ALLOW_UNTRUSTED_ENV}=1 to opt out).`);
  }
}

/**
 * Read + JSON-parse a managed file, failing closed on an untrusted source, an
 * unreadable file, a JSON syntax error, or a non-object payload. A present-but-
 * valid file is value-SALVAGED ({@link salvageManagedConfig}): each individual
 * field whose value is invalid is dropped (logged) while the valid remainder is
 * kept, so one bad enum/typed field never rejects the whole enterprise policy.
 */
function parseManagedFile(configPath: string, relocatable = false): ProjectConfig {
  // Tamper-resistance: refuse a symlinked or group/world-writable managed-policy
  // file before trusting its contents (fail-closed on an untrusted source). A
  // user-relocatable override path additionally enforces admin-grade ownership.
  assertTrustedManagedFile(configPath, relocatable);
  let raw: string;
  try {
    raw = fsHooks.readFileSync(configPath, 'utf-8') as string;
  } catch (err) {
    // An unreadable present file (EACCES/EIO) must fail closed, not be ignored.
    throw new ManagedConfigError(`Managed config at ${configPath} could not be read: ${errorMessage(err)}`);
  }
  let parsed: unknown;
  try {
    parsed = parseJsonc(raw);
  } catch (err) {
    // A broken enterprise policy must fail closed, with the SAME actionable JSON
    // syntax-recovery hint AMI surfaces for user/project config (one shared source)
    // instead of a bare parser message. Parity: the reference's root-level JSON syntax tip.
    throw new ManagedConfigError(`Managed config at ${configPath} failed to parse: ${errorMessage(err)}. ${JSON_SYNTAX_RECOVERY_HINT}`);
  }
  // Managed policy must be a JSON object — an array/primitive at the root is a
  // malformed policy, not an empty one; fail closed rather than cast it blindly.
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new ManagedConfigError(`Managed config at ${configPath} is not a JSON object (got ${describeJsonType(parsed)}).`);
  }
  // Per-field salvage: drop invalid individual values, keep the valid remainder.
  return salvageManagedConfig(parsed as ProjectConfig, configPath);
}
let managedConfigCache: ManagedConfigCacheEntry | null = null;

/**
 * Drop the memoized managed-config result so the next {@link loadManagedConfig} re-reads
 * from disk + OS-native policy. Fanned out from {@link resetConfigCache} on every config
 * write; the AMI analog of the reference's `clearMdmSettingsCache`.
 */
export function clearManagedConfigCache(): void {
  managedConfigCache = null;
}

/**
 * A cheap file-identity signature over EVERY managed-config input, or `null` when the
 * read is UNCACHEABLE (a present source whose identity cannot be stat'd — the fs-mocked
 * test path). Folds in, for each candidate, its absence or `mtime:size`, and for each
 * candidate directory's `config.d/` the sorted eligible entries + their identities, so
 * any on-disk change to the base policy OR a drop-in changes the signature. The OS-native
 * MDM/registry layer has no file identity and is deliberately excluded here — it is
 * covered by the explicit {@link clearManagedConfigCache} hook instead.
 */
function computeManagedConfigSignature(candidates: string[]): string | null {
  const parts: string[] = [];
  const seenDirs = new Set<string>();
  for (const candidate of candidates) {
    if (!fsHooks.existsSync(candidate)) {
      parts.push(`${candidate}=A`);
    } else {
      let st: fs.Stats;
      try {
        st = fsHooks.statSync(candidate);
      } catch {
        // Present but unstattable (the fs-mocked test path): not safely cacheable.
        return null;
      }
      // Fold in mode + ownership, not just mtime/size: the trust gate
      // ({@link assertTrustedManagedFile}) rejects a world-writable or foreign-owned
      // source, and a `chmod`/`chown` changes NEITHER mtime nor size — so a bare
      // mtime+size identity would serve a now-untrusted file from cache and skip the
      // re-check. Including mode/uid/gid forces a fresh trust evaluation on any such change.
      parts.push(`${candidate}=${st.mtimeMs}:${st.size}:${st.mode}:${st.uid}:${st.gid}`);
    }
    // Fold in the candidate's `config.d/` drop-in dir (dedup across shared parents):
    // which dir is ACTIVE depends on parsed content, so cover every candidate's dir —
    // over-invalidation is harmless; a stale snapshot is not.
    const dropInDir = path.join(path.dirname(candidate), 'config.d');
    if (seenDirs.has(dropInDir)) continue;
    seenDirs.add(dropInDir);
    if (!fsHooks.existsSync(dropInDir)) {
      parts.push(`${dropInDir}/=A`);
      continue;
    }
    let entries: string[];
    try {
      entries = (fsHooks.readdirSync(dropInDir) as string[])
        .filter(name => isEligibleManagedDropIn(name, dropInDir))
        .sort();
    } catch {
      return null;
    }
    for (const name of entries) {
      const dropInPath = path.join(dropInDir, name);
      try {
        const st = fsHooks.statSync(dropInPath);
        parts.push(`${dropInPath}=${st.mtimeMs}:${st.size}:${st.mode}:${st.uid}:${st.gid}`);
      } catch {
        return null;
      }
    }
  }
  return parts.join('|');
}

export function loadManagedConfig(): ProjectConfig | null {
  const candidates = getManagedConfigPaths();
  const signature = computeManagedConfigSignature(candidates);
  if (signature !== null && managedConfigCache !== null && managedConfigCache.signature === signature) {
    const cached = managedConfigCache.config;
    return cached === null ? null : structuredClone(cached);
  }
  const merged = loadManagedConfigUncached(candidates);
  if (signature !== null) {
    managedConfigCache = { signature, config: merged };
    return merged === null ? null : structuredClone(merged);
  }
  // Uncacheable read (couldn't stat a present source — e.g. under fs mocks): do not
  // leave a now-potentially-stale entry from a prior cacheable call behind either.
  managedConfigCache = null;
  return merged;
}

/**
 * Read + merge the managed-config layers from disk and OS-native policy WITHOUT the
 * {@link managedConfigCache} memo. {@link loadManagedConfig} wraps this with the
 * identity-keyed cache; this is also the fail-closed path used when the read is not
 * safely cacheable.
 */
function loadManagedConfigUncached(candidates: string[]): ProjectConfig | null {
  const started = Date.now();
  // Resolve the ACTIVE managed source: the first ordered candidate that exists on
  // disk (per-user > device-level on macOS), falling back to the device-level
  // default when none is present. This gives priority-ordered multi-path MDM
  // resolution instead of reading exactly one fixed path. Parity: the reference's
  // getMacOSPlistPaths highest-priority-first source selection.
  // When the active source came from the USER-settable SUPERINFERENCE_MANAGED_CONFIG
  // override (rather than a fixed OS-conventional device path), it is user-relocatable and
  // must clear the stricter admin-grade trust bar (not group-writable, owned by root or
  // self) before its policy is honored. The override also owns its drop-in dir, so those
  // layers are relocatable too.
  const relocatable = !!process.env.SUPERINFERENCE_MANAGED_CONFIG;
  // Select the ACTIVE base source: the first candidate that exists AND parses to a
  // NON-EMPTY policy. A present-but-EMPTY (key-less `{}`) higher-priority source does
  // NOT shadow a populated lower-priority one — it transparently falls through to the
  // next candidate. When every present source is empty, the highest-priority present
  // one is kept as the base (so its own `config.d/` drop-ins still apply); when none
  // exist, the device default is the base (merged stays null). Parity: the reference's
  // consumeRawReadResult first-non-empty-source-wins chain (an empty higher source
  // falls through to a populated lower one) layered on top of getMacOSPlistPaths'
  // highest-priority-first ordering.
  let configPath = candidates[candidates.length - 1]!;
  let merged: ProjectConfig | null = null;
  let haveEmptyFallback = false;
  for (const candidate of candidates) {
    if (!fsHooks.existsSync(candidate)) continue;
    const parsed = parseManagedFile(candidate, relocatable);
    if (Object.keys(parsed).length > 0) {
      configPath = candidate;
      merged = parsed;
      break;
    }
    // A present-but-empty source: remember the FIRST one as the fallback base (so a
    // chain of only-empty sources still resolves a base + its drop-in dir), but keep
    // scanning for a populated lower-priority source that should win outright.
    if (!haveEmptyFallback) {
      configPath = candidate;
      merged = parsed;
      haveEmptyFallback = true;
    }
  }

  // Layer `<activeBase>/config.d/*.json` drop-ins alphabetically (last file wins)
  // over the base. The drop-in dir is resolved from the ACTIVE source's directory
  // (not the fixed default) so a per-user managed source carries its own drop-ins.
  const dropInDir = path.join(path.dirname(configPath), 'config.d');
  let entries: string[] = [];
  try {
    if (fsHooks.existsSync(dropInDir)) {
      entries = (fsHooks.readdirSync(dropInDir) as string[])
        .filter(name => isEligibleManagedDropIn(name, dropInDir))
        .sort();
    }
  } catch {
    entries = [];
  }
  for (const name of entries) {
    const dropInPath = path.join(dropInDir, name);
    // A `config.d/*.json` drop-in is an AUTHORITATIVE managed-policy layer, so it
    // enforces the SAME strict trust as the base managed file: {@link parseManagedFile}
    // fails closed on a symlink-redirected, world-writable, or (for a relocatable
    // override) foreign-owned source, on an unreadable file, and on a JSON syntax
    // error / non-object payload. A broken or untrusted drop-in therefore FAILS CLOSED
    // (propagates {@link ManagedConfigError}) exactly like the base — a security-bearing
    // managed policy that cannot be honored must NEVER be silently dropped (fail-open),
    // whether it lives in the base file or a drop-in. Per-field invalid VALUES are still
    // salvaged inside parseManagedFile (one bad enum never rejects the whole policy); it
    // is only an untrusted/unreadable/unparseable drop-in that fails the load closed.
    const dropIn = parseManagedFile(dropInPath, relocatable);
    merged = merged === null ? dropIn : mergeManagedLayer(merged, dropIn);
  }
  // OS-NATIVE managed policy (macOS configuration profile / Windows Group Policy) is
  // the strongest trust anchor — an admin-only OS store (/Library/Managed Preferences
  // plist, HKLM\SOFTWARE\Policies) an end user cannot redirect. When present it wins
  // over the file-based managed layer (merged LAST). The read is timeout-bounded and
  // never-throwing (see managed-policy-source.ts), so a broken policy source can never
  // stall or fail the loader; a malformed/non-object payload is simply ignored. Each
  // valid field is value-SALVAGED like a file-based managed source. Parity: the reference's
  // native-MDM (plutil / reg query) acquisition taking precedence over file settings.
  const native = readNativeManagedPolicy();
  if (native) {
    let parsed: unknown;
    try {
      parsed = parseJsonc(native.raw);
    } catch {
      parsed = undefined;
    }
    if (parsed !== null && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const salvaged = salvageManagedConfig(parsed as ProjectConfig, native.source);
      merged = merged === null ? salvaged : mergeManagedLayer(merged, salvaged);
      coreLog('config', `applied native managed policy from ${native.source} (${Object.keys(salvaged).length} key(s))`);
    }
  }
  // Success breadcrumb: unlike the per-tier loadConfigFile ("loaded <path>"),
  // loadManagedConfig was previously silent on success, so an operator had no way to
  // confirm an enterprise policy was actually picked up or which keys it contributed.
  // Log the path + contributing key count (no values — the policy may be sensitive)
  // so a managed deployment is diagnosable. Parity: the reference's "MDM settings found: …".
  if (merged !== null) {
    // Introspection: name the ACTIVE path, the contributing key count (no values —
    // the policy may be sensitive), the drop-in count, AND the elapsed read time so a
    // slow managed source (e.g. an NFS mount) is diagnosable. Parity: the reference's
    // "MDM settings load completed in <N>ms" + "MDM settings found: …" breadcrumbs.
    coreLog('config', `loaded managed config ${configPath} (${Object.keys(merged).length} key(s)${entries.length > 0 ? `, ${entries.length} drop-in(s)` : ''}) in ${Date.now() - started}ms`);
  }
  return merged;
}
