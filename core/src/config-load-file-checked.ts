// Split from config.ts by hand extraction (wave).
import * as path from 'path';
import { log as coreLog } from './logger';
import { errorMessage } from './credential-guard';
import { getErrnoCode } from './utils/errno';
import { describeJsonType, JSON_SYNTAX_RECOVERY_HINT, ManagedConfigError, getConfigSourceName } from './config-strip-jsonc-comments';
import { getManagedConfigPath } from './config-managed-policy-paths';
import type { ConfigSource } from './config-strip-jsonc-comments';
import { formatConfigValueIssues } from './config-config-diagnostic';
import type { ConfigDiagnostic } from './config-config-diagnostic';
import { FLAG_SETTINGS_ENV, configDiagnosticIdentity, isSpecialFileStats, isUncConfigPath, validateProjectConfigValues } from './config-validate-project-config-values';
import { findMostRecentConfigBackup } from './config-resolve-tool-output-max-chars';
import { parseJsonc } from './config-parse-jsonc';
import { fsHooks } from './config-fs-hooks';
import { loadManagedConfig } from './config-managed-policy-load';
import {
  detectIntendedConfigKeys,
  findUnknownConfigKeys,
  suggestKnownConfigKey,
} from './config-known-keys';
import type { ProjectConfig } from './config';

/**
 * Back up a corrupt config file so the user's content is never silently lost.
 * Returns the backup path (a fresh one, or an existing byte-identical one), or
 * null if the backup itself failed.
 *
 * CONTENT-DEDUP: a corrupt config is commonly re-read many times in one session
 * (the project/local/global waterfall, repeated `/doctor` sweeps, a watcher echo),
 * and each read would otherwise spawn another `.corrupt-<ts>` quarantine copy of
 * the SAME broken bytes — a backup storm. Before writing, the existing
 * `<file>.corrupt-*` quarantines are scanned; when one already holds byte-identical
 * content, that existing path is returned and NO new file is written. Parity:
 * the reference's corrupted-config quarantine skips the copy when an existing
 * corrupted backup is byte-identical (content dedup).
 */
export function backupCorruptConfig(configPath: string, content: string): string | null {
  try {
    // Dedup against an existing quarantine of the identical broken bytes.
    const existing = findIdenticalCorruptBackup(configPath, content);
    if (existing) return existing;
    const stamp = new Date().toISOString().replace(/[:.]/g, '-');
    const backupPath = `${configPath}.corrupt-${stamp}`;
    fsHooks.writeFileSync(backupPath, content, 'utf-8');
    return backupPath;
  } catch {
    return null;
  }
}

/**
 * The newest existing `<file>.corrupt-*` quarantine whose on-disk bytes are
 * IDENTICAL to `content`, or null when none match. Used by
 * {@link backupCorruptConfig} to avoid re-quarantining the same broken file.
 */
function findIdenticalCorruptBackup(configPath: string, content: string): string | null {
  try {
    const dir = path.dirname(configPath);
    const base = path.basename(configPath);
    const candidates = (fsHooks.readdirSync(dir) as string[])
      .filter(e => e.startsWith(`${base}.corrupt-`))
      .sort()
      .reverse();
    for (const name of candidates) {
      const full = path.join(dir, name);
      try {
        if ((fsHooks.readFileSync(full, 'utf-8') as string) === content) return full;
      } catch { /* unreadable candidate — skip it */ }
    }
  } catch { /* unreadable dir — fall through to a fresh write */ }
  return null;
}

/**
 * Find the most recent `<config>.corrupt-*` backup next to `configPath`, or null.
 * Timestamps are ISO-8601 (`-`-escaped), so lexical sort is chronological.
 */
export function findMostRecentBackup(configPath: string): string | null {
  try {
    const dir = path.dirname(configPath);
    const base = path.basename(configPath);
    const backups = (fsHooks.readdirSync(dir) as string[])
      .filter(e => e.startsWith(`${base}.corrupt-`))
      .sort();
    if (backups.length === 0) return null;
    return path.join(dir, backups[backups.length - 1]!);
  } catch {
    return null;
  }
}

/**
 * Load the `--settings <file>` flag-tier config (parity: the reference's `flagSettings`
 * SETTING_SOURCES layer), from the absolute path bridged onto {@link
 * FLAG_SETTINGS_ENV}. The flag file layers ABOVE local/project/user and BELOW
 * managed policy (see {@link mergeConfigs}). Returns null when unset/blank or the
 * file is absent/corrupt — a bad flag file never crashes startup; managed-only
 * keys it carries are ignored (the merge omits them). Reuses the canonical
 * {@link loadConfigFileChecked} loader (no parallel parse path).
 */
export function loadFlagSettingsConfig(env: NodeJS.ProcessEnv = process.env): ProjectConfig | null {
  const raw = env[FLAG_SETTINGS_ENV];
  if (!raw || raw.trim() === '') return null;
  return loadConfigFileChecked(raw.trim()).config;
}

/**
 * Load a config file, distinguishing three outcomes:
 *  - file absent / unreadable → `{ config: null }` (no diagnostic);
 *  - present but corrupt (bad JSON / not an object) → `{ config: null, diagnostic }`,
 *    and the corrupt file is backed up so it is not lost;
 *  - valid → `{ config }`.
 */
export function loadConfigFileChecked(configPath: string): { config: ProjectConfig | null; diagnostic?: ConfigDiagnostic } {
  let raw: string;
  // Path-safety guard (parity: the reference's safeResolvePath): refuse a UNC path before any
  // filesystem access (it would force a network round-trip), and skip a special file
  // (FIFO/socket/device) whose `readFileSync` could BLOCK forever on a FIFO. Both are
  // treated as "no config here" — a config is always a regular local file.
  if (isUncConfigPath(configPath)) return { config: null };
  try {
    const st = fsHooks.statSync(configPath);
    if (isSpecialFileStats(st)) return { config: null };
  } catch {
    // Absent / broken symlink / not inspectable — fall through to the normal
    // existsSync+read path below, which resolves it to a plain absent/unreadable result.
  }
  try {
    if (!fsHooks.existsSync(configPath)) return { config: null };
    raw = fsHooks.readFileSync(configPath, 'utf-8') as string;
  } catch (err) {
    // ENOENT (missing file / broken symlink) and ENOTDIR (a path component is not a
    // directory) genuinely mean "no config here" — expected, not a problem, so they
    // resolve to a plain absent result with no diagnostic. Any OTHER read error
    // (EACCES permissions, EIO) means the file is PRESENT but could not be read;
    // surfacing that as an `unreadable` diagnostic stops a real-but-unreadable config
    // from being silently mistaken for "no config" (which would let a lower/empty
    // layer quietly take effect). Parity: the reference's handleFileSystemError — ENOENT is
    // a debug-level non-event, every other code is a tracked error. Classify via the
    // canonical {@link getErrnoCode} accessor (core/src/utils/errno.ts) — the single
    // source for the `err.code` cast — rather than an ad-hoc inline cast, so every fs
    // catch block agrees on how an errno is read.
    const code = getErrnoCode(err);
    if (code === 'ENOENT' || code === 'ENOTDIR') return { config: null };
    const message = errorMessage(err);
    coreLog('config', `unreadable config at ${configPath}: ${message}`);
    return { config: null, diagnostic: { path: configPath, kind: 'unreadable', message } };
  }
  // Parse via the canonical JSONC pipeline (BOM strip + comment strip + trailing-comma
  // tolerance + memoized JSON.parse). The ORIGINAL bytes are retained in `raw` so a
  // corrupt-file backup preserves exactly what was on disk.
  let parsed: unknown;
  try {
    parsed = parseJsonc(raw);
  } catch (err) {
    const backupPath = backupCorruptConfig(configPath, raw) ?? undefined;
    // Append actionable recovery guidance so the user learns HOW to fix the malformed
    // file, not merely that the parse failed (parity: the reference's JSON syntax-error tip).
    const message = `${errorMessage(err)}. ${JSON_SYNTAX_RECOVERY_HINT}`;
    // Point the user at the most recent known-GOOD pre-write snapshot (`.backup-*`),
    // if any, with a copy-pasteable restore command (parity: the reference's `cp` restore
    // hint). Distinct from `backupPath`, which quarantines the CORRUPT bytes.
    const good = findMostRecentConfigBackup(configPath);
    const restoreHint = good ? `cp "${good}" "${configPath}"` : undefined;
    // The whole file is skipped — surface which recognized knobs the user was trying to
    // set so a security-bearing setting (e.g. safeMode) doesn't silently fail open.
    const intendedKeys = detectIntendedConfigKeys(raw);
    coreLog('config', `corrupt config at ${configPath}: ${message}${backupPath ? ` (backed up to ${backupPath})` : ''}${restoreHint ? ` [restore: ${restoreHint}]` : ''}${intendedKeys.length > 0 ? ` [lost: ${intendedKeys.join(', ')}]` : ''}`);
    return { config: null, diagnostic: { path: configPath, kind: 'parse-error', message, backupPath, restoreHint, ...(intendedKeys.length > 0 ? { intendedKeys } : {}) } };
  }
  if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed)) {
    const message = `Expected a JSON object, got ${describeJsonType(parsed)}`;
    // A non-object root is skipped entirely too — report the keys it tried to set.
    const intendedKeys = detectIntendedConfigKeys(raw);
    coreLog('config', `invalid config at ${configPath}: ${message}${intendedKeys.length > 0 ? ` [lost: ${intendedKeys.join(', ')}]` : ''}`);
    return { config: null, diagnostic: { path: configPath, kind: 'not-object', message, ...(intendedKeys.length > 0 ? { intendedKeys } : {}) } };
  }
  const config = parsed as ProjectConfig;
  // The file is a valid JSON object, but individual VALUES may still be invalid
  // (bad enum, out-of-range number). Surface those per-field rather than silently
  // accepting them — the valid parts still load (validation is advisory).
  const issues = validateProjectConfigValues(config);
  if (issues.length > 0) {
    const message = `${issues.length} invalid config value(s): ${formatConfigValueIssues(issues)}`;
    coreLog('config', `invalid value(s) in ${configPath}: ${message}`);
    return { config, diagnostic: { path: configPath, kind: 'invalid-value', message, issues } };
  }
  // The file is a valid JSON object with valid values, but may still carry
  // unrecognized top-level keys (a typo like "modle", or a stale key). Surface those
  // as an advisory `unknown-key` diagnostic so misspellings don't silently take no
  // effect — the config still loads (unknown keys are ignored, never fatal). Parity:
  // the reference warns on unrecognized settings keys.
  const unknownKeys = findUnknownConfigKeys(config);
  if (unknownKeys.length > 0) {
    // Attach a "did you mean X?" near-match suggestion per unknown key so a typo
    // (e.g. "modle") is self-correctable, not merely flagged. Parity: the reference's
    // ValidationErrorsList actionable-fix suggestion for an unrecognized key.
    const described = unknownKeys.map(k => {
      const suggestion = suggestKnownConfigKey(k);
      return suggestion ? `${k} (did you mean "${suggestion}"?)` : k;
    });
    const message = `${unknownKeys.length} unknown config key(s): ${described.join(', ')}`;
    coreLog('config', `unknown key(s) in ${configPath}: ${message}`);
    return { config, diagnostic: { path: configPath, kind: 'unknown-key', message, unknownKeys } };
  }
  coreLog('config', `loaded ${configPath}`);
  return { config };
}

/** Uncached tier read — used by the identity cache and {@link ConfigService} watcher. */
export function loadConfigFile(configPath: string): ProjectConfig | null {
  return loadConfigFileChecked(configPath).config;
}

/**
 * Collect config diagnostics across every config tier under `cwd` (project,
 * local, global). A missing file is not a diagnostic; a corrupt one is, with a
 * pointer to its backup (fresh or most-recent) so the user can recover it.
 *
 * Multi-source dedup (parity: the reference's loadSettingsFromDisk seenFiles/seenErrors):
 * two tiers can resolve to the SAME physical file — most commonly when AMI is run
 * from the home directory, where the `project` path (`<cwd>/.ami/config.json`) and
 * the `global` path (`<home>/.ami/config.json`) are one and the same. Each resolved
 * path is therefore loaded/diagnosed at most ONCE (first tier wins), and an identical
 * diagnostic arriving from an overlapping source is suppressed by identity — so a
 * single broken file is never reported twice.
 */
export function collectConfigDiagnostics(cwd: string): ConfigDiagnostic[] {
  const home = process.env.HOME || process.env.USERPROFILE || '';
  // Each probed path is tagged with its config LAYER so a diagnostic names its
  // provenance ("project" / "project, gitignored" / "user") rather than leaving the
  // user to infer it from a bare path. Parity: the reference's per-source settings validation.
  const paths: Array<{ path: string; source: ConfigSource }> = [
    { path: path.join(cwd, '.ami', 'config.json'), source: 'project' },
    { path: path.join(cwd, '.ami', 'config.local.json'), source: 'local' },
    ...(home ? [{ path: path.join(home, '.ami', 'config.json'), source: 'global' as const }] : []),
  ];
  const diagnostics: ConfigDiagnostic[] = [];
  // Dedup by RESOLVED absolute path (same file reached via two tiers is parsed once)
  // and by diagnostic IDENTITY (the exact same problem is never surfaced twice).
  const seenFiles = new Set<string>();
  const seenErrors = new Set<string>();
  const pushUnique = (d: ConfigDiagnostic): void => {
    const id = configDiagnosticIdentity(d);
    if (seenErrors.has(id)) return;
    seenErrors.add(id);
    diagnostics.push(d);
  };
  for (const { path: p, source } of paths) {
    const resolved = path.resolve(p);
    if (seenFiles.has(resolved)) continue;
    seenFiles.add(resolved);
    const { diagnostic } = loadConfigFileChecked(p);
    if (diagnostic) {
      pushUnique({ ...diagnostic, source, sourceName: getConfigSourceName(source), backupPath: diagnostic.backupPath ?? findMostRecentBackup(p) ?? undefined });
    }
  }
  // Managed/enterprise tier (fail-open VISIBILITY): a broken managed policy fails
  // CLOSED at load (an untrusted source — symlink redirect / world-writable file —
  // an unreadable file, a JSON syntax error, or a non-object payload all throw
  // {@link ManagedConfigError}), so it is normally invisible to /doctor. Surface it
  // HERE alongside the user/project/local diagnostics so an invalid security-bearing
  // policy file is reported across EVERY source, never silently ignored. Parity:
  // the reference's buildInstallationHealthDiagnostics aggregating invalid settings across
  // managed + user + project + local. A clean/absent managed policy adds nothing.
  try {
    loadManagedConfig();
  } catch (err) {
    if (err instanceof ManagedConfigError) {
      pushUnique({ path: getManagedConfigPath(), kind: 'unreadable', message: err.message, source: 'managed', sourceName: getConfigSourceName('managed') });
    }
  }
  return diagnostics;
}