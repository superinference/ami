import { execFileSync, spawn } from 'child_process';
import { createHash } from 'crypto';
import * as fs from 'fs';
import * as path from 'path';

import { whichSync } from '../utils/which';
import { makeAbortError } from '../error-classifier';
import { parseEnvNumber } from '../utils/env-number';

export interface ContainerConfig {
  image: string;
  name?: string;
  runtime?: 'docker' | 'podman' | 'auto';
  extraArgs?: string[];
  /** A directory holding a Dockerfile. The image is built from it when missing
   *  instead of pulled, and its tag carries a hash of the directory, so editing
   *  any file there builds a new image. */
  build?: string;
  /** Path in the container where the project directory is mounted and the server
   *  starts, so what it writes lands in the project. */
  workspace?: string;
}

/** The host facts a `run` with a mounted workspace depends on. */
export interface ContainerRunContext {
  /** Host project directory to mount at `workspace`. */
  cwd?: string;
  /** `uid:gid` to run as, so a root daemon does not leave root-owned files. */
  user?: string | null;
  /** Turn off SELinux label separation, which would deny writes to the mount. */
  disableLabels?: boolean;
}

export interface ContainerHostDeps {
  uid?: number;
  gid?: number;
  platform?: NodeJS.Platform;
  /** Whether the runtime's daemon is rootless (root in a container is then this user). */
  isRootless?: (runtime: string) => boolean;
  selinuxEnforcing?: () => boolean;
}

// Default wall-clock bound for the *synchronous* runtime/daemon probes
// (`command -v`, `image inspect`). Without a timeout an unresponsive container
// daemon (hung socket, wedged VM) blocks the calling thread forever; with it
// execSync/execFileSync throws and the existing try/catch degrades gracefully.
// Overridable via AMI_CONTAINER_PROBE_TIMEOUT_MS.
const DEFAULT_PROBE_TIMEOUT_MS = 10_000;

function probeTimeoutMs(): number {
  return parseEnvNumber(process.env.AMI_CONTAINER_PROBE_TIMEOUT_MS) ?? DEFAULT_PROBE_TIMEOUT_MS;
}

export function detectRuntime(): string | null {
  // whichSync() is cross-platform (win32 `where.exe` + PATHEXT) and prefers a
  // no-spawn PATH scan, so detection works on Windows and avoids a subprocess
  // on the common path. We return the bare command name (the stable runtime
  // identity callers log/spawn), not the resolved path.
  for (const cmd of ['podman', 'docker']) {
    if (whichSync(cmd)) return cmd;
  }
  return null;
}

export function resolveRuntime(preference?: 'docker' | 'podman' | 'auto'): string | null {
  if (preference && preference !== 'auto') {
    if (whichSync(preference)) return preference;
    return null;
  }
  return detectRuntime();
}

/** A digest of every file under `dir` (names and contents), in a fixed order. */
function hashBuildDir(dir: string): string {
  const hash = createHash('sha256');
  const walk = (rel: string): void => {
    const entries = fs.readdirSync(path.join(dir, rel), { withFileTypes: true });
    for (const entry of entries.sort((a, b) => (a.name < b.name ? -1 : 1))) {
      const child = rel ? `${rel}/${entry.name}` : entry.name;
      if (entry.isDirectory()) walk(child);
      else if (entry.isFile()) hash.update(`${child}\0`).update(fs.readFileSync(path.join(dir, child))).update('\0');
    }
  };
  walk('');
  return hash.digest('hex').slice(0, 12);
}

/**
 * The image a config runs. A built image with no tag of its own is tagged with a
 * hash of its build directory; an unreadable directory leaves the name as is, and
 * the build then reports what is wrong with it.
 */
export function containerImageRef(config: ContainerConfig): string {
  if (!config.build || /[:@][^/]*$/.test(config.image)) return config.image;
  try {
    return `${config.image}:${hashBuildDir(config.build)}`;
  } catch {
    return config.image;
  }
}

export function buildContainerArgs(config: ContainerConfig, run: ContainerRunContext = {}): string[] {
  const args = ['run', '-i', '--rm'];
  if (config.name) args.push('--name', config.name);
  if (config.workspace && run.cwd) {
    args.push('-v', `${run.cwd}:${config.workspace}`, '-w', config.workspace);
    // HOME moves with the user: the image's own home belongs to root.
    if (run.user) args.push('--user', run.user, '-e', 'HOME=/tmp');
    if (run.disableLabels) args.push('--security-opt', 'label=disable');
  }
  // Last, so a config can override any of the above.
  if (config.extraArgs) args.push(...config.extraArgs);
  args.push(containerImageRef(config));
  return args;
}

function isRootlessDaemon(runtime: string): boolean {
  const podman = path.basename(runtime).startsWith('podman');
  const format = podman ? '{{.Host.Security.Rootless}}' : '{{json .SecurityOptions}}';
  const out = execFileSync(runtime, ['info', '--format', format], {
    encoding: 'utf8',
    stdio: ['ignore', 'pipe', 'ignore'],
    timeout: probeTimeoutMs(),
    killSignal: 'SIGKILL',
  });
  return podman ? out.trim() === 'true' : out.includes('rootless');
}

function isSelinuxEnforcing(): boolean {
  try {
    return fs.readFileSync('/sys/fs/selinux/enforce', 'utf8').trim() === '1';
  } catch {
    return false;
  }
}

/**
 * What mounting `cwd` needs on this host. Only Linux needs more than the mount:
 * Docker Desktop maps file ownership itself, and a rootless daemon already runs
 * container root as this user.
 */
export function containerRunContext(
  runtime: string,
  config: ContainerConfig,
  cwd: string,
  deps: ContainerHostDeps = {},
): ContainerRunContext {
  if (!config.workspace) return {};
  if ((deps.platform ?? process.platform) !== 'linux') return { cwd };
  const uid = deps.uid ?? process.getuid?.();
  const gid = deps.gid ?? process.getgid?.();
  let user: string | null = null;
  if (uid !== undefined && uid !== 0) {
    try {
      if (!(deps.isRootless ?? isRootlessDaemon)(runtime)) user = `${uid}:${gid}`;
    } catch {
      // The daemon did not answer: `run` will say why.
    }
  }
  return { cwd, user, disableLabels: (deps.selinuxEnforcing ?? isSelinuxEnforcing)() };
}

export interface ImageInfo {
  available: boolean;
  id?: string;
  size?: string;
  created?: string;
}

export function isImageAvailable(runtime: string, image: string): boolean {
  try {
    // execFileSync (no shell) so an attacker-controlled image name cannot inject
    // shell metacharacters (H66). timeout guards against a wedged daemon.
    execFileSync(runtime, ['image', 'inspect', image], {
      stdio: 'pipe',
      timeout: probeTimeoutMs(),
      killSignal: 'SIGKILL',
    });
    return true;
  } catch {
    return false;
  }
}

// Default wall-clock bound for an image pull. A `docker/podman pull` that stalls
// (dead registry, silent network drop with the socket still open, auth hang)
// never emits 'close' or 'error', so without this the returned Promise would
// hang forever. Pulls can legitimately be slow for large images, so the default
// is generous; overridable via AMI_CONTAINER_PULL_TIMEOUT_MS.
const DEFAULT_PULL_TIMEOUT_MS = 600_000;

const OUTPUT_TAIL_CHARS = 4_000;

function pullTimeoutMs(): number {
  return parseEnvNumber(process.env.AMI_CONTAINER_PULL_TIMEOUT_MS) ?? DEFAULT_PULL_TIMEOUT_MS;
}

export interface PullImageOptions {
  /** Max wall-clock time before the pull is aborted. <=0 disables the timeout.
   *  Defaults to AMI_CONTAINER_PULL_TIMEOUT_MS or DEFAULT_PULL_TIMEOUT_MS. */
  timeoutMs?: number;
  /** Cancels an in-flight pull; killing the child and rejecting with AbortError. */
  signal?: AbortSignal;
}

/** Run one image-producing command, bounded in time and cancellable. */
function runImageCommand(
  runtime: string,
  args: string[],
  verb: 'pull' | 'build',
  timeoutMs: number,
  onProgress?: (line: string) => void,
  signal?: AbortSignal,
): Promise<void> {
  return new Promise((resolve, reject) => {
    // Short-circuit a signal that is already aborted before we spawn anything.
    if (signal && signal.aborted) {
      reject(makeAbortError(signal, `container ${verb} aborted`));
      return;
    }

    const proc = spawn(runtime, args, { stdio: ['ignore', 'pipe', 'pipe'] });
    // The end of the output, which is where a failure says why. A build's own
    // step errors arrive on stdout with the classic builder, on stderr with BuildKit.
    let tail = '';
    let settled = false;
    let timer: ReturnType<typeof setTimeout> | undefined;

    const cleanup = () => {
      if (timer) clearTimeout(timer);
      if (signal) signal.removeEventListener('abort', onAbort);
    };
    const finish = (fn: () => void) => {
      if (settled) return;
      settled = true;
      cleanup();
      fn();
    };
    const onAbort = () => {
      proc.kill('SIGTERM');
      finish(() => reject(makeAbortError(signal!, `container ${verb} aborted`)));
    };

    if (timeoutMs > 0) {
      timer = setTimeout(() => {
        proc.kill('SIGTERM');
        finish(() => reject(new Error(`${runtime} ${verb} timed out after ${timeoutMs}ms`)));
      }, timeoutMs);
    }
    if (signal) signal.addEventListener('abort', onAbort);

    const collect = (chunk: Buffer) => {
      const text = chunk.toString();
      tail = (tail + text).slice(-OUTPUT_TAIL_CHARS);
      for (const line of text.split('\n').filter(Boolean)) onProgress?.(line);
    };
    proc.stdout?.on('data', collect);
    proc.stderr?.on('data', collect);
    proc.on('close', (code) => {
      finish(() => {
        if (code === 0) resolve();
        else reject(new Error(`${runtime} ${verb} failed (exit ${code}): ${tail.trim()}`));
      });
    });
    proc.on('error', (err) => finish(() => reject(err)));
  });
}

export function pullImage(
  runtime: string,
  image: string,
  onProgress?: (line: string) => void,
  options?: PullImageOptions,
): Promise<void> {
  return runImageCommand(runtime, ['pull', image], 'pull', options?.timeoutMs ?? pullTimeoutMs(), onProgress, options?.signal);
}

// A first build downloads a base image and its packages, so it gets longer than a pull.
const DEFAULT_BUILD_TIMEOUT_MS = 1_800_000;

/** Build `image` from the Dockerfile in `dir`. */
export function buildImage(
  runtime: string,
  image: string,
  dir: string,
  onProgress?: (line: string) => void,
  options?: PullImageOptions,
): Promise<void> {
  const timeoutMs = options?.timeoutMs
    ?? parseEnvNumber(process.env.AMI_CONTAINER_BUILD_TIMEOUT_MS) ?? DEFAULT_BUILD_TIMEOUT_MS;
  return runImageCommand(runtime, ['build', '-t', image, path.resolve(dir)], 'build', timeoutMs, onProgress, options?.signal);
}
