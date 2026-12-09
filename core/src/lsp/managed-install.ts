/**
 * Managed language-server install — the consented, pinned alternative to auto-fetching.
 *
 * AMI never lets a tool silently download and run code from a registry (see
 * `assertNoAutoFetch`). A user without a language server on PATH can instead opt in to a
 * MANAGED install: a catalog pins an exact package version and its SRI integrity hash; the
 * tarball is fetched over https from an allowlisted host, verified BEFORE extraction,
 * extracted with path/link containment into an AMI-owned directory (never global), and run
 * with the Node that AMI itself runs on. npm is never invoked and no install script runs.
 *
 * This module is the pure install/resolve building block. WHEN to install (consent, the
 * one-time tip, headless policy) is decided by callers; it never installs on its own.
 */
import * as crypto from 'crypto';
import * as fs from 'fs';
import * as path from 'path';
import * as zlib from 'zlib';
import { resolveConfigDir } from '../reference-journal';

/** A pinned, installable language server (npm-packaged, run via Node). */
export interface ManagedLspSpec {
  /** Stable id and directory name (e.g. `pyright`). */
  id: string;
  /** LSP language key this server handles (matches `DEFAULT_LSP_SERVERS` keys). */
  language: string;
  displayName: string;
  /** Exact pinned version — never a range or `latest`. */
  version: string;
  /** https tarball URL on an allowlisted host. */
  url: string;
  /** Subresource-integrity string of the tarball (`sha512-<base64>`). */
  integrity: string;
  /** Path of the server entry script inside the package, relative to the package root. */
  entry: string;
  /** Arguments passed after the entry script (e.g. `--stdio`). */
  args: string[];
}

/** Hosts a managed tarball may be downloaded from. */
export const MANAGED_LSP_HOSTS: readonly string[] = ['registry.npmjs.org'];

/** Hard caps so a hostile or corrupt archive cannot exhaust memory or disk. */
export const MANAGED_LSP_MAX_DOWNLOAD_BYTES = 100 * 1024 * 1024;
const MAX_EXTRACTED_BYTES = 400 * 1024 * 1024;
const MAX_ENTRIES = 50_000;

/**
 * Pinned catalog. Versions and hashes come from the npm registry (`dist.integrity`) and are
 * bumped deliberately with each AMI release — never resolved at install time.
 */
export const MANAGED_LSP_CATALOG: readonly ManagedLspSpec[] = [
  {
    id: 'pyright',
    language: 'python',
    displayName: 'Pyright',
    version: '1.1.414',
    url: 'https://registry.npmjs.org/pyright/-/pyright-1.1.414.tgz',
    integrity:
      'sha512-FPZZb51jepDX4eP7TEYDeNFtmE3WgwkkEcJpvH3/QmUSsj0EAy3LXu+xB4T/FWDejtsXlCfFr/rbWFjwuwuXww==',
    entry: 'langserver.index.js',
    args: ['--stdio'],
  },
];

export function findManagedSpec(
  language: string,
  catalog: readonly ManagedLspSpec[] = MANAGED_LSP_CATALOG,
): ManagedLspSpec | undefined {
  return catalog.find((s) => s.language === language);
}

/** Root of AMI-managed language servers: `<config dir>/lsp`. */
export function managedLspRoot(env: NodeJS.ProcessEnv = process.env): string {
  return path.join(resolveConfigDir(env), 'lsp');
}

export function managedInstallDir(spec: ManagedLspSpec, root: string = managedLspRoot()): string {
  return path.join(root, spec.id, spec.version);
}

const MARKER = '.ami-managed.json';

/**
 * How to launch an installed managed server: the running Node binary plus the entry script.
 * `undefined` when it is not installed (or the install is incomplete).
 */
export function managedLaunch(
  spec: ManagedLspSpec,
  root: string = managedLspRoot(),
  nodeExec: string = process.execPath,
): { command: string; args: string[] } | undefined {
  const dir = managedInstallDir(spec, root);
  const entry = path.join(dir, spec.entry);
  if (!fs.existsSync(path.join(dir, MARKER)) || !fs.existsSync(entry)) return undefined;
  return { command: nodeExec, args: [entry, ...spec.args] };
}

/** True when `buf` hashes to the SRI string (`sha512-<base64>`; `sha256-`/`sha384-` also accepted). */
export function verifyIntegrity(buf: Buffer, integrity: string): boolean {
  const m = /^(sha256|sha384|sha512)-([A-Za-z0-9+/]+={0,2})$/.exec(integrity);
  if (!m) return false;
  const digest = crypto.createHash(m[1]!).update(buf).digest();
  const expected = Buffer.from(m[2]!, 'base64');
  return digest.length === expected.length && crypto.timingSafeEqual(digest, expected);
}

function readOctal(buf: Buffer, start: number, len: number): number {
  const s = buf.subarray(start, start + len).toString('latin1').replace(/\0.*$/, '').trim();
  return s === '' ? 0 : parseInt(s, 8);
}
function readString(buf: Buffer, start: number, len: number): string {
  return buf.subarray(start, start + len).toString('utf8').replace(/\0.*$/, '');
}

/** Resolve a tar member path to a path inside `dest`, stripping the leading package dir. */
function safeTarget(dest: string, name: string): string {
  if (name.includes('\0')) throw new Error(`unsafe archive path (NUL): ${JSON.stringify(name)}`);
  const parts = name.split('/').filter((p) => p !== '' && p !== '.');
  if (parts.length === 0) return dest;
  if (parts.includes('..') || path.isAbsolute(name) || /^[A-Za-z]:/.test(name)) {
    throw new Error(`unsafe archive path: ${name}`);
  }
  const target = path.resolve(dest, ...parts.slice(1)); // drop the leading `package/`
  if (target !== dest && !target.startsWith(dest + path.sep)) {
    throw new Error(`archive path escapes the install directory: ${name}`);
  }
  return target;
}

/**
 * Extract a gzip'd ustar/pax tarball into `dest` (which must already exist). Regular files
 * and directories only: symlinks/hardlinks and devices are refused. Returns the file count.
 */
export function extractTarball(gz: Buffer, dest: string): number {
  const tar = zlib.gunzipSync(gz, { maxOutputLength: MAX_EXTRACTED_BYTES });
  const root = path.resolve(dest);
  let off = 0;
  let files = 0;
  let entries = 0;
  let longName: string | undefined;
  while (off + 512 <= tar.length) {
    const header = tar.subarray(off, off + 512);
    if (header.every((b) => b === 0)) break;
    if (++entries > MAX_ENTRIES) throw new Error('archive has too many entries');
    const type = String.fromCharCode(header[156] || 48);
    const size = readOctal(header, 124, 12);
    const dataStart = off + 512;
    const next = dataStart + Math.ceil(size / 512) * 512;
    if (size < 0 || dataStart + size > tar.length) throw new Error('truncated archive');
    const prefix = readString(header, 345, 155);
    let name = longName ?? ((prefix ? prefix + '/' : '') + readString(header, 0, 100));
    longName = undefined;

    if (type === 'x') {
      // pax extended header: "<len> key=value\n" records; only `path` matters.
      const text = tar.subarray(dataStart, dataStart + size).toString('utf8');
      for (const line of text.split('\n')) {
        const m = /^\d+ path=(.*)$/.exec(line);
        if (m) longName = m[1];
      }
    } else if (type === 'L') {
      longName = tar.subarray(dataStart, dataStart + size).toString('utf8').replace(/\0.*$/, '');
    } else if (type === 'g') {
      // global pax header: ignore
    } else if (type === '1' || type === '2') {
      throw new Error(`refusing link entry in archive: ${name}`);
    } else if (type === '5') {
      fs.mkdirSync(safeTarget(root, name), { recursive: true });
    } else if (type === '0') {
      const target = safeTarget(root, name);
      if (target === root) throw new Error(`unsafe archive path: ${name}`);
      fs.mkdirSync(path.dirname(target), { recursive: true });
      fs.writeFileSync(target, tar.subarray(dataStart, dataStart + size), { mode: 0o644 });
      files++;
    } else {
      throw new Error(`unsupported archive entry type "${type}": ${name}`);
    }
    off = next;
  }
  return files;
}

export type ManagedInstallResult =
  | { ok: true; dir: string; alreadyInstalled?: boolean }
  | { ok: false; error: string };

export interface ManagedInstallOptions {
  /** Install root (defaults to `<config dir>/lsp`). */
  root?: string;
  /** Download seam (tests inject bytes); the default does an https fetch with a size cap. */
  fetchBytes?: (url: string) => Promise<Buffer>;
}

async function defaultFetchBytes(url: string): Promise<Buffer> {
  const res = await fetch(url, { redirect: 'error' });
  if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
  const declared = Number(res.headers.get('content-length') ?? 0);
  if (declared > MANAGED_LSP_MAX_DOWNLOAD_BYTES) throw new Error('download exceeds the size cap');
  const buf = Buffer.from(await res.arrayBuffer());
  if (buf.length > MANAGED_LSP_MAX_DOWNLOAD_BYTES) throw new Error('download exceeds the size cap');
  return buf;
}

function checkUrl(url: string): string | undefined {
  let u: URL;
  try { u = new URL(url); } catch { return `invalid download URL: ${url}`; }
  if (u.protocol !== 'https:') return `refusing non-https download URL: ${url}`;
  if (!MANAGED_LSP_HOSTS.includes(u.hostname)) return `download host not allowed: ${u.hostname}`;
  return undefined;
}

/**
 * Install one catalog server. Verifies the pinned integrity BEFORE extracting, extracts into
 * a staging dir, checks the declared entry exists, then atomically renames into place — a
 * failure at any step leaves nothing behind. Idempotent for an already-installed version.
 */
export async function installManagedLsp(
  spec: ManagedLspSpec,
  opts: ManagedInstallOptions = {},
): Promise<ManagedInstallResult> {
  const root = opts.root ?? managedLspRoot();
  const final = managedInstallDir(spec, root);
  const urlProblem = checkUrl(spec.url);
  if (urlProblem) return { ok: false, error: urlProblem };
  if (managedLaunch(spec, root)) return { ok: true, dir: final, alreadyInstalled: true };

  let staging: string | undefined;
  try {
    const bytes = await (opts.fetchBytes ?? defaultFetchBytes)(spec.url);
    if (!verifyIntegrity(bytes, spec.integrity)) {
      return { ok: false, error: `integrity check failed for ${spec.id}@${spec.version} — refusing to install` };
    }
    fs.mkdirSync(root, { recursive: true });
    staging = fs.mkdtempSync(path.join(root, '.staging-'));
    extractTarball(bytes, staging);
    if (!fs.existsSync(path.join(staging, spec.entry))) {
      throw new Error(`entry ${spec.entry} not found in ${spec.id}@${spec.version}`);
    }
    fs.writeFileSync(
      path.join(staging, MARKER),
      JSON.stringify({ id: spec.id, version: spec.version, integrity: spec.integrity, installedAt: new Date().toISOString() }),
    );
    fs.mkdirSync(path.dirname(final), { recursive: true });
    fs.rmSync(final, { recursive: true, force: true });
    fs.renameSync(staging, final);
    staging = undefined;
    return { ok: true, dir: final };
  } catch (e) {
    return { ok: false, error: (e as Error).message };
  } finally {
    if (staging) fs.rmSync(staging, { recursive: true, force: true });
  }
}
