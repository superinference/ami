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
import { MANAGED_NPM_CLOSURES } from './managed-npm-closures';

/** Fields every managed server has, however it is packaged. */
interface ManagedLspBase {
  /** Stable id and directory name (e.g. `pyright`). */
  id: string;
  /** LSP language key this server handles (matches `DEFAULT_LSP_SERVERS` keys). */
  language: string;
  displayName: string;
  /** Exact pinned version — never a range or `latest`. */
  version: string;
  /** Arguments passed to the server (after the entry script, for an npm package). */
  args: string[];
}

/** One dependency of an npm server: its tarball, laid out as `<path>` inside the install (e.g. `node_modules/yaml`). */
export interface ManagedNpmDep {
  /** Where it goes, relative to the install dir: `node_modules/<name>`, nested as npm's lockfile has it. */
  path: string;
  /** https tarball URL on an allowlisted host. */
  url: string;
  /** Subresource-integrity string of the tarball (`sha512-<base64>`). */
  integrity: string;
}

/** A pinned, installable language server (npm-packaged, run via Node). */
export interface ManagedNpmSpec extends ManagedLspBase {
  kind?: 'npm';
  /** https tarball URL on an allowlisted host. */
  url: string;
  /** Subresource-integrity string of the tarball (`sha512-<base64>`). */
  integrity: string;
  /** Path of the server entry script inside the package, relative to the package root. */
  entry: string;
  /** The packages it needs, each pinned like the server itself; absent when the package is self-contained. */
  deps?: readonly ManagedNpmDep[];
}

/** Machines a prebuilt binary is published for. */
export type ManagedPlatformKey =
  | 'linux-x64' | 'linux-arm64' | 'linux-musl-x64' | 'linux-musl-arm64'
  | 'darwin-x64' | 'darwin-arm64' | 'win32-x64' | 'win32-arm64';

/** One prebuilt download of a binary server, pinned by its hash. */
export interface ManagedBinaryAsset {
  /** https release URL on `github.com`. */
  url: string;
  /** Subresource-integrity string of the download (`sha256-<base64>`). */
  integrity: string;
}

/**
 * A pinned, installable language server shipped as one prebuilt executable (a GitHub release asset), for the
 * servers that have no npm package and no package-manager command that runs unattended without `sudo`.
 */
export interface ManagedBinarySpec extends ManagedLspBase {
  kind: 'binary';
  /** `raw`: the download is the executable. `gzip`: the download is one gzip-compressed executable. */
  format: 'raw' | 'gzip';
  /** The build for each machine it is published for; a machine without one has no managed install. */
  assets: Partial<Record<ManagedPlatformKey, ManagedBinaryAsset>>;
}

export type ManagedLspSpec = ManagedNpmSpec | ManagedBinarySpec;

/** Hosts a managed npm tarball may be downloaded from. */
export const MANAGED_LSP_HOSTS: readonly string[] = ['registry.npmjs.org'];
/** Where a pinned binary URL may point. */
export const MANAGED_BINARY_HOSTS: readonly string[] = ['github.com'];
/** Hosts a binary download may be redirected to (GitHub serves release assets from its own storage). */
const MANAGED_BINARY_REDIRECT_HOSTS: readonly string[] = [
  'github.com', 'objects.githubusercontent.com', 'release-assets.githubusercontent.com',
];
const MAX_REDIRECTS = 5;

/** Hard caps so a hostile or corrupt archive cannot exhaust memory or disk. */
export const MANAGED_LSP_MAX_DOWNLOAD_BYTES = 100 * 1024 * 1024;
const MAX_EXTRACTED_BYTES = 400 * 1024 * 1024;
const MAX_ENTRIES = 50_000;

/** A catalog entry for a package whose pinned closure (the server and its dependencies) is in `managed-npm-closures`. */
function fromClosure(
  pkg: string,
  o: { id?: string; language: string; displayName: string; entry: string; args: string[] },
): ManagedNpmSpec {
  const c = MANAGED_NPM_CLOSURES[pkg]!;
  return {
    id: o.id ?? pkg, language: o.language, displayName: o.displayName, version: c.version,
    url: c.url, integrity: c.integrity, entry: o.entry, args: o.args, deps: c.deps,
  };
}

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
  // TypeScript 5 is pinned beside the server for a workspace that brings none of its own.
  fromClosure('typescript-language-server', {
    language: 'typescript', displayName: 'TypeScript Language Server', entry: 'lib/cli.mjs', args: ['--stdio'],
  }),
  fromClosure('yaml-language-server', {
    language: 'yaml', displayName: 'YAML Language Server', entry: 'bin/yaml-language-server', args: ['--stdio'],
  }),
  // One package serves JSON, HTML and CSS: the three entries share its install, so the first one fetched covers all.
  fromClosure('vscode-langservers-extracted', {
    id: 'vscode-langservers', language: 'json', displayName: 'VS Code JSON Language Server',
    entry: 'bin/vscode-json-language-server', args: ['--stdio'],
  }),
  fromClosure('vscode-langservers-extracted', {
    id: 'vscode-langservers', language: 'html', displayName: 'VS Code HTML Language Server',
    entry: 'bin/vscode-html-language-server', args: ['--stdio'],
  }),
  fromClosure('vscode-langservers-extracted', {
    id: 'vscode-langservers', language: 'css', displayName: 'VS Code CSS Language Server',
    entry: 'bin/vscode-css-language-server', args: ['--stdio'],
  }),
  fromClosure('bash-language-server', {
    language: 'bash', displayName: 'Bash Language Server', entry: 'out/cli.js', args: ['start'],
  }),
  fromClosure('dockerfile-language-server-nodejs', {
    id: 'docker-langserver', language: 'dockerfile', displayName: 'Dockerfile Language Server',
    entry: 'bin/docker-langserver', args: ['--stdio'],
  }),
  {
    // Markdown has no unattended install on Linux (its only package is a `sudo snap`), and no npm package.
    kind: 'binary',
    id: 'marksman',
    language: 'markdown',
    displayName: 'Marksman',
    version: '2026-12-18',
    format: 'raw',
    args: ['server'],
    assets: {
      'linux-x64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-linux-x64',
        integrity: 'sha256-F/76R1RfeYzqi5L+KKSh4Syb3gFgNcDwQKnMo2PKL4Q=',
      },
      'linux-arm64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-linux-arm64',
        integrity: 'sha256-Y+4V+OdmzcHclUahV1UHevet8CtGd36ztXnprRt559A=',
      },
      'linux-musl-x64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-linux-musl-x64',
        integrity: 'sha256-s3pzpzTbuWF9TkFMC3AOrTcFo1Cf4Goqg5nbpt5qxNE=',
      },
      'linux-musl-arm64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-linux-musl-arm64',
        integrity: 'sha256-4KSmR8vTaTYpjHCdvWiKcWMP48qX1q3FvQ0r+QD1JOU=',
      },
      'darwin-x64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-macos',
        integrity: 'sha256-1KxmYYD6FImsKpAY4KdnzqB4BcD/y0WJBHertNtmt6s=',
      },
      'darwin-arm64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman-macos',
        integrity: 'sha256-1KxmYYD6FImsKpAY4KdnzqB4BcD/y0WJBHertNtmt6s=',
      },
      'win32-x64': {
        url: 'https://github.com/artempyanykh/marksman/releases/download/2026-12-18/marksman.exe',
        integrity: 'sha256-VJEISJ0wQ2yY6KVlcH2O6jOTda1ytUEJIJsdPhk5iuE=',
      },
    },
  },
  {
    // The only other route is `cargo install`, which compiles for minutes.
    kind: 'binary',
    id: 'taplo',
    language: 'toml',
    displayName: 'Taplo',
    version: '0.10.0',
    format: 'gzip',
    args: ['lsp', 'stdio'],
    assets: {
      'linux-x64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-linux-x86_64.gz',
        integrity: 'sha256-j+GWuJTM+QcvmNThAToYAwbhfSRIMLA5hu5ejqvrYVY=',
      },
      'linux-arm64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-linux-aarch64.gz',
        integrity: 'sha256-AzaB0B7sg3bD/Tj6NwPHkxb14UuwE9hZlDtgoHvM3MM=',
      },
      'darwin-x64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-darwin-x86_64.gz',
        integrity: 'sha256-iYEizeOgsc0cvC1S02JPIzOCGMkbXdtxUYI2pMLBDvI=',
      },
      'darwin-arm64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-darwin-aarch64.gz',
        integrity: 'sha256-cTc0MUw+cYlLnndRPFNJg17vvVKQhEWg1zsMfcRpNH0=',
      },
      'win32-x64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-windows-x86_64.gz',
        integrity: 'sha256-VQ/clVND+KGWRHoFNG7PiCfjkXJuTe1Xe7AKCjbPIgw=',
      },
      'win32-arm64': {
        url: 'https://github.com/tamasfe/taplo/releases/download/0.10.0/taplo-windows-aarch64.gz',
        integrity: 'sha256-wWqaEki910b95lewGWv8R8i+3h5QrnO32dMwiKZoIYA=',
      },
    },
  },
];

let muslCache: boolean | undefined;

/**
 * Whether a Linux machine uses musl rather than glibc (an Alpine container), which picks a different prebuilt
 * binary. Decided from the dynamic loaders the system ships, not from `process.report`: building that report
 * took ten seconds inside a busy session and froze the whole terminal while it ran.
 */
export function detectMusl(listDir: (dir: string) => string[] = (d) => fs.readdirSync(d)): boolean {
  let glibc = false;
  let musl = false;
  for (const dir of ['/lib', '/lib64', '/usr/lib', '/usr/lib64']) {
    let names: string[];
    try { names = listDir(dir); } catch { continue; }
    glibc = glibc || names.some((n) => n.startsWith('ld-linux'));
    musl = musl || names.some((n) => n.startsWith('ld-musl-'));
  }
  // A glibc system that also has musl installed (a cross-compiling toolchain) is still glibc.
  return musl && !glibc;
}

function runsOnMusl(): boolean {
  muslCache ??= process.platform === 'linux' && detectMusl();
  return muslCache;
}

/** The prebuilt-binary key for a machine, or `undefined` when none is published for it. */
export function managedPlatformKey(
  platform: NodeJS.Platform = process.platform,
  arch: string = process.arch,
  musl: () => boolean = runsOnMusl,
): ManagedPlatformKey | undefined {
  if (arch !== 'x64' && arch !== 'arm64') return undefined;
  if (platform === 'linux') return musl() ? `linux-musl-${arch}` : `linux-${arch}`;
  if (platform === 'darwin' || platform === 'win32') return `${platform}-${arch}`;
  return undefined;
}

/**
 * The managed server for a language on this machine. A binary server is only offered where a build is
 * published for the machine, so anywhere else the caller falls back to the per-OS install hint.
 */
export function findManagedSpec(
  language: string,
  catalog: readonly ManagedLspSpec[] = MANAGED_LSP_CATALOG,
  platformKey: ManagedPlatformKey | undefined = managedPlatformKey(),
): ManagedLspSpec | undefined {
  return catalog.find((s) => s.language === language && (s.kind !== 'binary' || (platformKey !== undefined && s.assets[platformKey] !== undefined)));
}

/** Root of AMI-managed language servers: `<config dir>/lsp`. */
export function managedLspRoot(env: NodeJS.ProcessEnv = process.env): string {
  return path.join(resolveConfigDir(env), 'lsp');
}

export function managedInstallDir(spec: ManagedLspSpec, root: string = managedLspRoot()): string {
  return path.join(root, spec.id, spec.version);
}

const MARKER = '.ami-managed.json';

/** File name of an installed binary server (`.exe` on Windows). */
function binaryFileName(spec: ManagedBinarySpec, platform: NodeJS.Platform): string {
  return platform === 'win32' ? `${spec.id}.exe` : spec.id;
}

/**
 * How to launch an installed managed server: an npm package runs on the Node binary AMI itself runs on; a binary
 * server runs as itself. `undefined` when it is not installed (or the install is incomplete).
 */
export function managedLaunch(
  spec: ManagedLspSpec,
  root: string = managedLspRoot(),
  nodeExec: string = process.execPath,
  platform: NodeJS.Platform = process.platform,
): { command: string; args: string[] } | undefined {
  const dir = managedInstallDir(spec, root);
  const entry = path.join(dir, spec.kind === 'binary' ? binaryFileName(spec, platform) : spec.entry);
  if (!fs.existsSync(path.join(dir, MARKER)) || !fs.existsSync(entry)) return undefined;
  return spec.kind === 'binary' ? { command: entry, args: [...spec.args] } : { command: nodeExec, args: [entry, ...spec.args] };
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

const PACKAGE_NAME = /^[\w.~-]+$/;
function isPackageName(s: string | undefined): s is string {
  return s !== undefined && PACKAGE_NAME.test(s) && !/^\.+$/.test(s);
}

/**
 * A dependency path npm's lockfile can produce: `node_modules/<name>` (a scoped `@scope/<name>` too), nested as
 * `node_modules/a/node_modules/b`. Nothing that could climb out of the install dir passes.
 */
export function isSafeDepPath(depPath: string): boolean {
  const parts = depPath.split('/');
  let i = 0;
  while (i < parts.length) {
    if (parts[i++] !== 'node_modules') return false;
    let name = parts[i++];
    if (name?.startsWith('@')) {
      if (!isPackageName(name.slice(1))) return false;
      name = parts[i++];
    }
    if (!isPackageName(name)) return false;
  }
  return parts.length >= 2;
}

/** How many tarballs download at once. */
const DOWNLOAD_CONCURRENCY = 4;

export interface ManagedInstallOptions {
  /** Install root (defaults to `<config dir>/lsp`). */
  root?: string;
  /** Download seam (tests inject bytes); the default does an https fetch with a size cap. */
  fetchBytes?: (url: string) => Promise<Buffer>;
  /** Machine to install for (tests); defaults to this one. */
  platform?: { platform: NodeJS.Platform; key: ManagedPlatformKey | undefined };
}

/** `u` when it is https on one of `hosts`. */
function allowedUrl(u: URL, hosts: readonly string[]): URL | undefined {
  return u.protocol === 'https:' && hosts.includes(u.hostname) ? u : undefined;
}

/** Download with a size cap, following redirects only to https URLs on `hosts`. */
export async function fetchPinned(url: string, hosts: readonly string[], doFetch: typeof fetch = fetch): Promise<Buffer> {
  let current = url;
  for (let hop = 0; hop <= MAX_REDIRECTS; hop++) {
    const res = await doFetch(current, { redirect: 'manual' });
    if (res.status >= 300 && res.status < 400) {
      const location = res.headers.get('location');
      const next = location ? allowedUrl(new URL(location, current), hosts) : undefined;
      if (!next) throw new Error(`download redirected to a host that is not allowed: ${location ?? '(none)'}`);
      current = next.toString();
      continue;
    }
    if (!res.ok) throw new Error(`download failed: HTTP ${res.status}`);
    const declared = Number(res.headers.get('content-length') ?? 0);
    if (declared > MANAGED_LSP_MAX_DOWNLOAD_BYTES) throw new Error('download exceeds the size cap');
    const buf = Buffer.from(await res.arrayBuffer());
    if (buf.length > MANAGED_LSP_MAX_DOWNLOAD_BYTES) throw new Error('download exceeds the size cap');
    return buf;
  }
  throw new Error('download redirected too many times');
}

function checkUrl(url: string, hosts: readonly string[]): string | undefined {
  let u: URL;
  try { u = new URL(url); } catch { return `invalid download URL: ${url}`; }
  if (u.protocol !== 'https:') return `refusing non-https download URL: ${url}`;
  if (!hosts.includes(u.hostname)) return `download host not allowed: ${u.hostname}`;
  return undefined;
}

/** Download, verify and lay out each dependency of an npm server under `staging`. Throws on the first problem. */
async function installDeps(
  deps: readonly ManagedNpmDep[],
  staging: string,
  fetchBytes: (url: string) => Promise<Buffer>,
): Promise<void> {
  const root = path.resolve(staging);
  for (const dep of deps) {
    if (!isSafeDepPath(dep.path)) throw new Error(`unsafe dependency path: ${dep.path}`);
    const problem = checkUrl(dep.url, MANAGED_LSP_HOSTS);
    if (problem) throw new Error(problem);
  }
  let next = 0;
  const worker = async (): Promise<void> => {
    while (next < deps.length) {
      const dep = deps[next++]!;
      const bytes = await fetchBytes(dep.url);
      if (!verifyIntegrity(bytes, dep.integrity)) throw new Error(`integrity check failed for ${dep.path} — refusing to install`);
      // isSafeDepPath (checked above) admits only `node_modules/<name>` segments of
      // [\w.~-] that are not all dots, so the path always stays under `root`.
      const dest = path.resolve(root, dep.path);
      fs.mkdirSync(dest, { recursive: true });
      extractTarball(bytes, dest);
    }
  };
  await Promise.all(Array.from({ length: Math.min(DOWNLOAD_CONCURRENCY, deps.length) }, worker));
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
  const machine = opts.platform ?? { platform: process.platform, key: managedPlatformKey() };
  const binary = spec.kind === 'binary';
  // What to download: an npm tarball, or this machine's build of a binary.
  const asset = binary ? (machine.key ? spec.assets[machine.key] : undefined) : { url: spec.url, integrity: spec.integrity };
  if (!asset) return { ok: false, error: `${spec.displayName} has no managed build for this machine` };
  const hosts = binary ? MANAGED_BINARY_HOSTS : MANAGED_LSP_HOSTS;
  const urlProblem = checkUrl(asset.url, hosts);
  if (urlProblem) return { ok: false, error: urlProblem };
  if (managedLaunch(spec, root, undefined, machine.platform)) return { ok: true, dir: final, alreadyInstalled: true };

  let staging: string | undefined;
  try {
    const redirectHosts = binary ? MANAGED_BINARY_REDIRECT_HOSTS : MANAGED_LSP_HOSTS;
    const fetchBytes = opts.fetchBytes ?? ((u: string) => fetchPinned(u, redirectHosts));
    const bytes = await fetchBytes(asset.url);
    if (!verifyIntegrity(bytes, asset.integrity)) {
      return { ok: false, error: `integrity check failed for ${spec.id}@${spec.version} — refusing to install` };
    }
    fs.mkdirSync(root, { recursive: true });
    staging = fs.mkdtempSync(path.join(root, '.staging-'));
    if (spec.kind === 'binary') {
      const exe = spec.format === 'gzip' ? zlib.gunzipSync(bytes, { maxOutputLength: MAX_EXTRACTED_BYTES }) : bytes;
      fs.writeFileSync(path.join(staging, binaryFileName(spec, machine.platform)), exe, { mode: 0o755 });
    } else {
      extractTarball(bytes, staging);
      // redirectHosts is MANAGED_LSP_HOSTS for a package install, the dependencies' hosts.
      await installDeps(spec.deps ?? [], staging, fetchBytes);
      if (!fs.existsSync(path.join(staging, spec.entry))) {
        throw new Error(`entry ${spec.entry} not found in ${spec.id}@${spec.version}`);
      }
    }
    fs.writeFileSync(
      path.join(staging, MARKER),
      JSON.stringify({ id: spec.id, version: spec.version, integrity: asset.integrity, installedAt: new Date().toISOString() }),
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
