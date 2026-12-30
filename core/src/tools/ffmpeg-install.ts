import { execFileSync } from 'child_process';
import { systemTar } from '../utils/system-tar';
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import * as zlib from 'zlib';
import { recordPrerequisite, type PrerequisiteInput } from '../prerequisites';
import { managedBinDir } from './ripgrep-config';
import { userHomeDir } from '../utils/path';
import { findMediaTool, mediaToolInstallHint, type MediaTool } from '../utils/media-tools';

/**
 * Installs ffmpeg for AMI when the machine has none, so the agent can look at a video by pulling
 * frames out of it (file_read shows images, not video) on Linux, macOS and Windows alike.
 *
 * Like ripgrep: one pinned static build per platform/arch (the npm `@ffmpeg-installer` packages,
 * which carry ffmpeg as a single binary), downloaded into `~/.ami/bin` (never on PATH, no sudo),
 * the archive's SHA-256 checked against the value pinned here before anything is extracted, and the
 * binary must answer `-version` as ffmpeg before it is put in place. Policy, as for ripgrep: the host
 * turns it on (`ffmpegAutoInstall`, default on in the engine factory) and `AMI_FFMPEG_AUTO_INSTALL`
 * overrides it; with no host decision nothing is downloaded. When it is off or fails, the agent is
 * told how to install ffmpeg itself on this OS.
 */

export const FFMPEG_AUTO_INSTALL_ENV = 'AMI_FFMPEG_AUTO_INSTALL';
export const FFMPEG_DOWNLOAD_TIMEOUT_MS = 180_000;
/** Refuse an archive larger than this (the real ones are 15–23 MB). */
const MAX_ARCHIVE_BYTES = 48 * 1024 * 1024;
/** After a failed install (offline, blocked), do not retry for this long. */
export const FFMPEG_INSTALL_RETRY_MS = 6 * 60 * 60 * 1000;

export interface FfmpegAsset {
  /** npm package (under @ffmpeg-installer) and its version. */
  pkg: string;
  version: string;
  /** Lowercase hex SHA-256 of the package tarball. */
  sha256: string;
}

/** The product default the host applies when the user has not set `ffmpegAutoInstall`. */
export const DEFAULT_FFMPEG_AUTO_INSTALL = true;

let configuredPolicy: boolean | undefined;

/** The host's decision. Until a host calls this, file_read never downloads anything. */
export function setFfmpegAutoInstall(value: unknown): void {
  configuredPolicy = typeof value === 'boolean' ? value : undefined;
}

/** Whether ffmpeg may be installed: the env override, then the host's setting, else no. */
export function resolveFfmpegAutoInstall(env: NodeJS.ProcessEnv = process.env, configured: boolean | undefined = configuredPolicy): boolean {
  const raw = (env[FFMPEG_AUTO_INSTALL_ENV] ?? '').trim().toLowerCase();
  if (['0', 'false', 'no', 'off', 'never'].includes(raw)) return false;
  if (['1', 'true', 'yes', 'on', 'always'].includes(raw)) return true;
  return configured ?? false;
}

/** Pinned builds by `<platform>-<arch>` (Node's names). */
export const FFMPEG_ASSETS: Readonly<Record<string, FfmpegAsset>> = {
  'linux-x64': { pkg: 'linux-x64', version: '4.1.0', sha256: 'b836abe532912ae6c3388dbe713952af293a3d005fc9e4d34d52f14da99dda71' },
  'linux-arm64': { pkg: 'linux-arm64', version: '4.1.4', sha256: '2dbe7362c21f8d6bec085d6ad5dfd4b883876013d670e0a8ec60fdb51399814a' },
  'darwin-x64': { pkg: 'darwin-x64', version: '4.1.0', sha256: '4f22b9ce0c0507e3f4cd6e822fb23214abc5fb70d48eb046ff94a1484299cdbf' },
  'darwin-arm64': { pkg: 'darwin-arm64', version: '4.1.5', sha256: '8a4306e64ed3ba3cb5e51093266c8c72f65314bec146c899a50426f21aaa0f44' },
  'win32-x64': { pkg: 'win32-x64', version: '4.1.0', sha256: '2aa313be3585994d710197bc4196f5fcbb6a1469be1013b24d200e45d773592f' },
};

/** The tarball URL of a pinned build. */
export function ffmpegAssetUrl(a: FfmpegAsset): string {
  return `https://registry.npmjs.org/@ffmpeg-installer/${a.pkg}/-/${a.pkg}-${a.version}.tgz`;
}

/** Test seams: the network, the processes, and the host's identity. */
export const ffmpegInstallHooks: {
  fetch: (url: string, init?: { signal?: AbortSignal }) => Promise<{ ok: boolean; status: number; arrayBuffer(): Promise<ArrayBuffer> }>;
  execFileSync: typeof execFileSync;
  platform: () => NodeJS.Platform;
  arch: () => string;
  homedir: () => string;
  now: () => number;
  assets: () => Readonly<Record<string, FfmpegAsset>>;
} = {
  fetch: (url, init) => fetch(url, init),
  execFileSync,
  platform: () => process.platform,
  arch: () => process.arch,
  homedir: () => userHomeDir(),
  now: () => Date.now(),
  assets: () => FFMPEG_ASSETS,
};

/** Where AMI keeps its own ffmpeg. */
export function managedFfmpegPath(home: string, platform: NodeJS.Platform): string {
  return path.join(managedBinDir(home), platform === 'win32' ? 'ffmpeg.exe' : 'ffmpeg');
}

export type EnsureFfmpegResult = { ok: true; path: string; installed: boolean } | { ok: false; reason: string };

let inflight: Promise<EnsureFfmpegResult> | undefined;
let settled: EnsureFfmpegResult | undefined;

/** Forget the per-process outcome (tests). */
export function resetFfmpegInstallState(): void {
  inflight = undefined;
  settled = undefined;
}

function status(state: PrerequisiteInput['state'], reason?: string): PrerequisiteInput {
  return {
    id: 'ffmpeg', label: 'ffmpeg', state,
    ...(reason ? { reason } : {}),
    ...(state === 'failed' || state === 'declined' || state === 'unavailable' ? { fix: mediaToolInstallHint('ffmpeg', ffmpegInstallHooks.platform()) } : {}),
  };
}

/** Run a cleanup step whose failure must not change the outcome; says whether it worked. */
export function bestEffort(step: () => void): boolean {
  try { step(); return true; } catch { return false; }
}

async function install(): Promise<EnsureFfmpegResult> {
  const h = ffmpegInstallHooks;
  const platform = h.platform();
  const home = h.homedir();
  const target = managedFfmpegPath(home, platform);
  if (fs.existsSync(target)) return { ok: true, path: target, installed: false };
  const asset = h.assets()[`${platform}-${h.arch()}`];
  if (!asset) return { ok: false, reason: `no ffmpeg build pinned for ${platform}-${h.arch()}` };

  const binDir = managedBinDir(home);
  const marker = path.join(binDir, '.ffmpeg-install-failed');
  try {
    const failedAt = Number(fs.readFileSync(marker, 'utf-8'));
    if (Number.isFinite(failedAt) && h.now() - failedAt < FFMPEG_INSTALL_RETRY_MS) {
      return { ok: false, reason: 'an earlier install attempt failed; retrying later' };
    }
  } catch { /* no marker */ }

  let work: string | undefined;
  let reason: string;
  try {
    fs.mkdirSync(binDir, { recursive: true, mode: 0o700 });
    work = fs.mkdtempSync(path.join(binDir, '.ffmpeg-install-'));
    const res = await h.fetch(ffmpegAssetUrl(asset), { signal: AbortSignal.timeout(FFMPEG_DOWNLOAD_TIMEOUT_MS) });
    if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
    const bytes = Buffer.from(await res.arrayBuffer());
    if (bytes.length === 0 || bytes.length > MAX_ARCHIVE_BYTES) throw new Error(`unexpected archive size ${bytes.length}`);
    const actual = crypto.createHash('sha256').update(bytes).digest('hex');
    if (actual !== asset.sha256) throw new Error(`checksum mismatch (expected ${asset.sha256}, got ${actual})`);
    // Gunzip in-process so tar needs no external gzip; tar ships with Linux, macOS and Windows 10+.
    const archive = path.join(work, 'ffmpeg.tar');
    fs.writeFileSync(archive, zlib.gunzipSync(bytes), { mode: 0o600 });
    const name = platform === 'win32' ? 'ffmpeg.exe' : 'ffmpeg';
    h.execFileSync(systemTar(), ['-xf', archive, '-C', work, `package/${name}`], { stdio: ['ignore', 'ignore', 'pipe'], timeout: 60_000 });
    // tar fails on a package without this member, so the binary is there when it returns.
    const found = path.join(work, 'package', name);
    fs.chmodSync(found, 0o755);
    const version = String(h.execFileSync(found, ['-version'], { encoding: 'utf8', timeout: 10_000 }));
    if (!version.startsWith('ffmpeg version')) throw new Error('extracted binary is not ffmpeg');
    fs.renameSync(found, target);
    bestEffort(() => fs.rmSync(marker, { force: true }));
    return { ok: true, path: target, installed: true };
  } catch (err) {
    reason = err instanceof Error ? err.message : String(err);
    bestEffort(() => { fs.mkdirSync(binDir, { recursive: true, mode: 0o700 }); fs.writeFileSync(marker, String(h.now())); });
  } finally {
    // Removing a directory can fail on Windows (a file still in use); a leftover scratch dir is harmless.
    if (work) bestEffort(() => fs.rmSync(work!, { recursive: true, force: true }));
  }
  return { ok: false, reason };
}

/** Make sure a managed ffmpeg exists, installing it once per process. Never throws. */
export function ensureManagedFfmpeg(): Promise<EnsureFfmpegResult> {
  if (settled) return Promise.resolve(settled);
  if (!inflight) {
    inflight = install().then((r) => { settled = r; return r; }, (e) => {
      settled = { ok: false, reason: e instanceof Error ? e.message : String(e) };
      return settled;
    });
  }
  return inflight;
}

export interface PreparedFfmpeg {
  tool: MediaTool;
  /** Set when AMI installed ffmpeg on this call, or could not. */
  note?: string;
}

/**
 * The ffmpeg the agent should call: the one on PATH, else AMI's own (installing it first when
 * allowed). The result says how to call it, or — when there is none — how to install it.
 */
export async function prepareFfmpeg(env: NodeJS.ProcessEnv = process.env): Promise<PreparedFfmpeg> {
  const h = ffmpegInstallHooks;
  const platform = h.platform();
  const onPath = findMediaTool('ffmpeg', env, platform);
  if (onPath.path) {
    recordPrerequisite(status('ok'));
    return { tool: onPath };
  }
  if (!resolveFfmpegAutoInstall(env)) {
    recordPrerequisite(status('declined', `automatic install is off (${FFMPEG_AUTO_INSTALL_ENV} / ffmpegAutoInstall)`));
    return { tool: onPath };
  }
  const result = await ensureManagedFfmpeg();
  if (!result.ok) {
    const known = Boolean(h.assets()[`${platform}-${h.arch()}`]);
    recordPrerequisite(status(known ? 'failed' : 'unavailable', result.reason));
    return { tool: onPath, note: `AMI could not install ffmpeg (${result.reason})` };
  }
  recordPrerequisite(status(result.installed ? 'installed' : 'ok'));
  return {
    tool: { ...onPath, path: result.path, command: result.path },
    ...(result.installed ? { note: `ffmpeg was not found; AMI installed it to ${result.path}` } : {}),
  };
}
