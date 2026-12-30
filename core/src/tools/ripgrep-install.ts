import { execFileSync } from 'child_process';
import { systemTar } from '../utils/system-tar';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import * as zlib from 'zlib';
import { describePrerequisite, recordPrerequisite, ripgrepInstallHint, type PrerequisiteInput } from '../prerequisites';
import {
  isOnPath,
  managedBinDir,
  managedRipgrepPath,
  resolveRipgrepConfig,
  type RipgrepConfig,
  type RipgrepOverride,
} from './ripgrep-config';
import { userHomeDir } from '../utils/path';

/**
 * Installs ripgrep for AMI when the machine has none, so search is fast out of the box.
 *
 * Without `rg` the search tools fall back to `grep`, then to a JavaScript tree walk,
 * which on a real repository takes seconds per query. Rather than ask the user to
 * install a tool, AMI downloads the official release into `~/.ami/bin` (never on
 * PATH, no sudo, nothing outside AMI's own directory) the first time a search needs it.
 *
 * Safety: one pinned version; the archive's SHA-256 is compared with the value pinned
 * below before anything is extracted; the extracted binary must answer
 * `--version` as ripgrep before it replaces anything. Policy: the engine factory turns it
 * on by default (DEFAULT_RIPGREP_AUTO_INSTALL); `ripgrepAutoInstall: false` (config) or
 * `AMI_RIPGREP_AUTO_INSTALL=0` (env) turns it off. Without a host decision it stays off.
 */

/** The one release AMI installs. Bumping it means updating every asset hash below. */
export const MANAGED_RIPGREP_VERSION = '14.1.1';
export const RIPGREP_AUTO_INSTALL_ENV = 'AMI_RIPGREP_AUTO_INSTALL';
/** Seconds to wait for the download before giving up and using the slower fallback. */
export const RIPGREP_DOWNLOAD_TIMEOUT_MS = 60_000;
/** Refuse an archive larger than this (the real ones are 1.7–2.6 MB). */
const MAX_ARCHIVE_BYTES = 16 * 1024 * 1024;
/** After a failed install (offline, blocked), do not retry for this long. */
export const RIPGREP_INSTALL_RETRY_MS = 6 * 60 * 60 * 1000;

export interface RipgrepAsset {
  /** Release file name. */
  file: string;
  /** Lowercase hex SHA-256 of that file (verified against the project's published sums). */
  sha256: string;
}

const RELEASE = (file: string): string =>
  `https://github.com/BurntSushi/ripgrep/releases/download/${MANAGED_RIPGREP_VERSION}/${file}`;

/** Pinned assets by `<platform>-<arch>` (Node's names). */
export const RIPGREP_ASSETS: Readonly<Record<string, RipgrepAsset>> = {
  'linux-x64': {
    file: `ripgrep-${MANAGED_RIPGREP_VERSION}-x86_64-unknown-linux-musl.tar.gz`,
    sha256: '4cf9f2741e6c465ffdb7c26f38056a59e2a2544b51f7cc128ef28337eeae4d8e',
  },
  'linux-arm64': {
    file: `ripgrep-${MANAGED_RIPGREP_VERSION}-aarch64-unknown-linux-gnu.tar.gz`,
    sha256: 'c827481c4ff4ea10c9dc7a4022c8de5db34a5737cb74484d62eb94a95841ab2f',
  },
  'darwin-x64': {
    file: `ripgrep-${MANAGED_RIPGREP_VERSION}-x86_64-apple-darwin.tar.gz`,
    sha256: 'fc87e78f7cb3fea12d69072e7ef3b21509754717b746368fd40d88963630e2b3',
  },
  'darwin-arm64': {
    file: `ripgrep-${MANAGED_RIPGREP_VERSION}-aarch64-apple-darwin.tar.gz`,
    sha256: '24ad76777745fbff131c8fbc466742b011f925bfa4fffa2ded6def23b5b937be',
  },
  'win32-x64': {
    file: `ripgrep-${MANAGED_RIPGREP_VERSION}-x86_64-pc-windows-msvc.zip`,
    sha256: 'd0f534024c42afd6cb4d38907c25cd2b249b79bbe6cc1dbee8e3e37c2b6e25a1',
  },
};

/** The asset for a platform/arch, or `undefined` when AMI has none pinned for it. */
export function ripgrepAssetFor(
  platform: NodeJS.Platform = process.platform,
  arch: string = process.arch,
  assets: Readonly<Record<string, RipgrepAsset>> = ripgrepInstallHooks.assets(),
): RipgrepAsset | undefined {
  return assets[`${platform}-${arch}`];
}

/** Test seams: the network, the extractor, and the host's identity. */
export const ripgrepInstallHooks: {
  fetch: (url: string, init?: { signal?: AbortSignal }) => Promise<{ ok: boolean; status: number; arrayBuffer(): Promise<ArrayBuffer> }>;
  execFileSync: typeof execFileSync;
  platform: () => NodeJS.Platform;
  arch: () => string;
  homedir: () => string;
  now: () => number;
  assets: () => Readonly<Record<string, RipgrepAsset>>;
  releaseUrl: (file: string) => string;
} = {
  fetch: (url, init) => fetch(url, init),
  execFileSync,
  platform: () => process.platform,
  arch: () => process.arch,
  homedir: () => userHomeDir(),
  now: () => Date.now(),
  assets: () => RIPGREP_ASSETS,
  releaseUrl: RELEASE,
};

/** The product default the host applies when the user has not set `ripgrepAutoInstall`. */
export const DEFAULT_RIPGREP_AUTO_INSTALL = true;

let configuredPolicy: boolean | undefined;

/**
 * The host's decision (`ripgrepAutoInstall` from settings, or {@link DEFAULT_RIPGREP_AUTO_INSTALL}).
 * Installing software is a host policy: until a host calls this, the search tools never
 * download anything, so tests and library users of the tools stay offline.
 */
export function setRipgrepAutoInstall(value: unknown): void {
  configuredPolicy = typeof value === 'boolean' ? value : undefined;
}

/**
 * Whether ripgrep may be installed. Order: the `AMI_RIPGREP_AUTO_INSTALL` env override,
 * then the host's setting; with neither, nothing is installed.
 */
export function resolveRipgrepAutoInstall(
  env: NodeJS.ProcessEnv = process.env,
  configured: boolean | undefined = configuredPolicy,
): boolean {
  const raw = (env[RIPGREP_AUTO_INSTALL_ENV] ?? '').trim().toLowerCase();
  if (['0', 'false', 'no', 'off', 'never'].includes(raw)) return false;
  if (['1', 'true', 'yes', 'on', 'always'].includes(raw)) return true;
  return configured ?? false;
}

export type EnsureRipgrepResult =
  | { ok: true; path: string; installed: boolean }
  | { ok: false; reason: string };

let inflight: Promise<EnsureRipgrepResult> | null = null;
let settled: EnsureRipgrepResult | null = null;
let noteDelivered = false;
let problemNoteDelivered = false;

/** Forget the per-process outcome (tests; also after the policy changes). */
export function resetRipgrepInstallState(): void {
  inflight = null;
  settled = null;
  noteDelivered = false;
  problemNoteDelivered = false;
}

const RIPGREP_ID = 'ripgrep';

function ripgrepStatus(state: PrerequisiteInput['state'], reason?: string): PrerequisiteInput {
  return {
    id: RIPGREP_ID,
    label: 'ripgrep',
    state,
    ...(reason ? { reason } : {}),
    ...(state === 'failed' || state === 'declined' || state === 'unavailable'
      ? { fix: ripgrepInstallHint(ripgrepInstallHooks.platform()) }
      : {}),
  };
}

function failureMarker(home: string): string {
  return path.join(managedBinDir(home), '.rg-install-failed');
}

function sha256Hex(bytes: Buffer): string {
  return crypto.createHash('sha256').update(bytes).digest('hex');
}

function findFile(dir: string, name: string): string | undefined {
  for (const entry of fs.readdirSync(dir, { withFileTypes: true })) {
    const full = path.join(dir, entry.name);
    if (entry.isFile() && entry.name === name) return full;
    if (entry.isDirectory()) {
      const hit = findFile(full, name);
      if (hit) return hit;
    }
  }
  return undefined;
}

async function install(): Promise<EnsureRipgrepResult> {
  const h = ripgrepInstallHooks;
  const platform = h.platform();
  const home = h.homedir();
  const target = managedRipgrepPath(home, platform);
  if (fs.existsSync(target)) return { ok: true, path: target, installed: false };

  const asset = ripgrepAssetFor(platform, h.arch(), h.assets());
  if (!asset) return { ok: false, reason: `no ripgrep build pinned for ${platform}-${h.arch()}` };

  const marker = failureMarker(home);
  try {
    const failedAt = Number(fs.readFileSync(marker, 'utf-8'));
    if (Number.isFinite(failedAt) && h.now() - failedAt < RIPGREP_INSTALL_RETRY_MS) {
      return { ok: false, reason: 'an earlier install attempt failed; retrying later' };
    }
  } catch { /* no marker */ }

  const binDir = managedBinDir(home);
  let work: string | undefined;
  let reason: string;
  try {
    fs.mkdirSync(binDir, { recursive: true, mode: 0o700 });
    work = fs.mkdtempSync(path.join(binDir, '.install-'));
    const res = await h.fetch(h.releaseUrl(asset.file), { signal: AbortSignal.timeout(RIPGREP_DOWNLOAD_TIMEOUT_MS) });
    if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
    const bytes = Buffer.from(await res.arrayBuffer());
    if (bytes.length === 0 || bytes.length > MAX_ARCHIVE_BYTES) throw new Error(`unexpected archive size ${bytes.length}`);
    const actual = sha256Hex(bytes);
    if (actual !== asset.sha256) throw new Error(`checksum mismatch (expected ${asset.sha256}, got ${actual})`);

    // Gunzip in-process so `tar` reads a plain tar: GNU tar would otherwise run an
    // external `gzip`, which a trimmed PATH may not have. `.zip` (Windows) goes to bsdtar as is.
    const isTarGz = asset.file.endsWith('.tar.gz');
    const archive = path.join(work, isTarGz ? 'rg.tar' : asset.file);
    fs.writeFileSync(archive, isTarGz ? zlib.gunzipSync(bytes) : bytes, { mode: 0o600 });
    const out = path.join(work, 'out');
    fs.mkdirSync(out);
    // `tar` ships with Linux, macOS and Windows 10+ (bsdtar reads .zip too).
    h.execFileSync(systemTar(), ['-xf', archive, '-C', out], { stdio: ['ignore', 'ignore', 'pipe'], timeout: 30_000 });
    const found = findFile(out, platform === 'win32' ? 'rg.exe' : 'rg');
    if (!found) throw new Error('archive did not contain the ripgrep binary');
    fs.chmodSync(found, 0o755);
    const version = String(h.execFileSync(found, ['--version'], { encoding: 'utf8', timeout: 5000 }));
    if (!version.startsWith('ripgrep ')) throw new Error('extracted binary is not ripgrep');
    // Same directory → atomic rename; a concurrent installer just wins the same race.
    fs.renameSync(found, target);
    try { fs.rmSync(marker, { force: true }); } catch { /* best effort */ }
    return { ok: true, path: target, installed: true };
  } catch (err) {
    reason = err instanceof Error ? err.message : String(err);
    try { fs.mkdirSync(binDir, { recursive: true, mode: 0o700 }); fs.writeFileSync(marker, String(h.now())); } catch { /* best effort */ }
  } finally {
    if (work) { try { fs.rmSync(work, { recursive: true, force: true }); } catch { /* best effort */ } }
  }
  // Reached only from the catch above, after the scratch dir is gone.
  return { ok: false, reason };
}

/**
 * Make sure a managed ripgrep exists, installing it when it does not. One attempt per
 * process (concurrent callers share it). Never throws; failure is a result, and the
 * caller keeps using the slower searchers.
 */
export function ensureManagedRipgrep(): Promise<EnsureRipgrepResult> {
  if (settled) return Promise.resolve(settled);
  if (!inflight) {
    inflight = install().then(
      (r) => { settled = r; return r; },
      (e) => { settled = { ok: false, reason: e instanceof Error ? e.message : String(e) }; return settled; },
    );
  }
  return inflight;
}

export interface PreparedRipgrep {
  config: RipgrepConfig;
  /** Set once, on the call that installed ripgrep, so the tool can tell the model/user. */
  note?: string;
}

/**
 * Resolve the ripgrep to spawn, installing one first when the machine has none and the
 * policy allows it. This is what the search tools call before every search; when ripgrep
 * is already available (override, env path, PATH, or an earlier install) it is a cheap
 * synchronous resolve.
 */
export async function prepareRipgrep(
  env: NodeJS.ProcessEnv = process.env,
  override?: RipgrepOverride,
  opts: { canDeliverNote?: boolean } = {},
): Promise<PreparedRipgrep> {
  const canDeliverNote = opts.canDeliverNote ?? true;
  const config = resolveRipgrepConfig(env, override);
  if (config.mode !== 'system' || isOnPath('rg', env)) {
    recordPrerequisite(ripgrepStatus('ok'));
    return { config };
  }
  // Searches still work without ripgrep (a slower fallback), but the model and the user
  // must be told: a silent downgrade looks like a slow tool, not a missing prerequisite.
  const problem = (state: 'failed' | 'declined' | 'unavailable', reason: string): PreparedRipgrep => {
    const status = recordPrerequisite(ripgrepStatus(state, reason));
    if (!canDeliverNote || problemNoteDelivered) return { config };
    problemNoteDelivered = true;
    return { config, note: `[${describePrerequisite(status)}. Searches use a slower fallback until it is installed.]` };
  };
  if (!resolveRipgrepAutoInstall(env)) return problem('declined', `automatic install is off (${RIPGREP_AUTO_INSTALL_ENV} / ripgrepAutoInstall)`);
  const result = await ensureManagedRipgrep();
  if (!result.ok) return problem(ripgrepAssetFor(ripgrepInstallHooks.platform(), ripgrepInstallHooks.arch(), ripgrepInstallHooks.assets()) ? 'failed' : 'unavailable', result.reason);
  const resolved = resolveRipgrepConfig(env, override);
  recordPrerequisite(ripgrepStatus(result.installed ? 'installed' : 'ok'));
  // Announce the install once per process, to whichever search ran first.
  if (!result.installed || noteDelivered || !canDeliverNote) return { config: resolved };
  noteDelivered = true;
  return { config: resolved, note: `[ripgrep was not found; AMI installed ripgrep ${MANAGED_RIPGREP_VERSION} to ${result.path} for faster search. Disable with ripgrepAutoInstall: false.]` };
}
