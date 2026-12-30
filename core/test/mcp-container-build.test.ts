/**
 * Container MCP servers built from a directory and given the project: the image
 * reference, the `run` arguments, what mounting needs on each kind of host, the
 * build itself (against a real container runtime too), and the manager that
 * builds before it connects.
 */
import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import { execFileSync } from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';

import { buildContainerArgs, buildImage, containerImageRef, containerRunContext, isImageAvailable } from '../src/mcp/container';
import { McpManager, validateMcpServerConfigShape } from '../src/mcp/manager';
import type { McpServerConfig } from '../src/mcp/manager';
import { expandMcpServerConfigEnv } from '../src/mcp/manager-mcp-expand-config-env';
import { createMcpConnectTool } from '../src/tools/mcp-connect';
import type { ToolContext } from '../src/types';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-mcp-build-'));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

function buildDir(name: string, files: Record<string, string>): string {
  const dir = path.join(tmp, name);
  for (const [rel, body] of Object.entries(files)) {
    fs.mkdirSync(path.dirname(path.join(dir, rel)), { recursive: true });
    fs.writeFileSync(path.join(dir, rel), body);
  }
  return dir;
}

/** A runtime that records its arguments and then does what `body` says. */
function fakeRuntime(name: string, body: string): { bin: string; calls: () => string[] } {
  const dir = fs.mkdtempSync(path.join(tmp, 'rt-'));
  const bin = path.join(dir, name);
  const log = path.join(dir, 'calls');
  fs.writeFileSync(bin, `#!/bin/sh\necho "$@" >> '${log}'\n${body}\n`, { mode: 0o755 });
  return { bin, calls: () => (fs.existsSync(log) ? fs.readFileSync(log, 'utf8').trim().split('\n') : []) };
}

describe('containerImageRef', () => {
  it('leaves a pulled image as it is', () => {
    assert.equal(containerImageRef({ image: 'kali:latest' }), 'kali:latest');
  });

  it('tags a built image with a hash that follows the directory contents', () => {
    const dir = buildDir('hash', { Dockerfile: 'FROM scratch\n', 'sub/run.sh': 'one' });
    const first = containerImageRef({ image: 'ami-x', build: dir });
    assert.match(first, /^ami-x:[0-9a-f]{12}$/);
    assert.equal(containerImageRef({ image: 'ami-x', build: dir }), first);
    fs.writeFileSync(path.join(dir, 'sub', 'run.sh'), 'two');
    assert.notEqual(containerImageRef({ image: 'ami-x', build: dir }), first);
  });

  it('keeps a tag or digest the config chose, and a registry port is not a tag', () => {
    const dir = buildDir('tagged', { Dockerfile: 'FROM scratch\n' });
    assert.equal(containerImageRef({ image: 'ami-x:v2', build: dir }), 'ami-x:v2');
    assert.equal(containerImageRef({ image: 'ami-x@sha256:ab', build: dir }), 'ami-x@sha256:ab');
    assert.match(containerImageRef({ image: 'localhost:5000/ami-x', build: dir }), /^localhost:5000\/ami-x:[0-9a-f]{12}$/);
  });

  it('keeps the name when the directory cannot be read, so the build reports it', () => {
    assert.equal(containerImageRef({ image: 'ami-x', build: path.join(tmp, 'missing') }), 'ami-x');
  });
});

describe('buildContainerArgs with a workspace', () => {
  const config = { image: 'img', workspace: '/work', extraArgs: ['--network', 'none'] };

  it('mounts the project and starts there, before the config arguments', () => {
    assert.deepEqual(buildContainerArgs(config, { cwd: '/home/u/p' }),
      ['run', '-i', '--rm', '-v', '/home/u/p:/work', '-w', '/work', '--network', 'none', 'img']);
  });

  it('runs as the given user with a writable HOME, and can turn labels off', () => {
    const args = buildContainerArgs(config, { cwd: '/p', user: '1000:1000', disableLabels: true });
    assert.deepEqual(args.slice(3, 13),
      ['-v', '/p:/work', '-w', '/work', '--user', '1000:1000', '-e', 'HOME=/tmp', '--security-opt', 'label=disable']);
  });

  it('mounts nothing without a workspace or without a directory', () => {
    assert.deepEqual(buildContainerArgs({ image: 'img' }, { cwd: '/p', user: '1:1' }), ['run', '-i', '--rm', 'img']);
    assert.deepEqual(buildContainerArgs({ image: 'img', workspace: '/work' }), ['run', '-i', '--rm', 'img']);
  });
});

describe('containerRunContext', () => {
  const config = { image: 'img', workspace: '/work' };
  const linux = { platform: 'linux' as const, uid: 1000, gid: 100, selinuxEnforcing: () => false };

  it('asks for nothing when there is no workspace', () => {
    assert.deepEqual(containerRunContext('docker', { image: 'img' }, '/p', linux), {});
  });

  it('only mounts on macOS and Windows, where Docker maps ownership itself', () => {
    for (const platform of ['darwin', 'win32'] as const) {
      assert.deepEqual(containerRunContext('docker', config, '/p', { platform }), { cwd: '/p' });
    }
  });

  it('runs as this user under a root daemon, and as container root under a rootless one', () => {
    assert.deepEqual(containerRunContext('docker', config, '/p', { ...linux, isRootless: () => false }),
      { cwd: '/p', user: '1000:100', disableLabels: false });
    assert.equal(containerRunContext('docker', config, '/p', { ...linux, isRootless: () => true }).user, null);
  });

  it('adds no user for root, or when the daemon does not answer', () => {
    assert.equal(containerRunContext('docker', config, '/p', { ...linux, uid: 0, isRootless: () => false }).user, null);
    const silent = containerRunContext('docker', config, '/p', { ...linux, isRootless: () => { throw new Error('down'); } });
    assert.equal(silent.user, null);
  });

  it('turns labels off where SELinux would deny the mount', () => {
    const ctx = containerRunContext('docker', config, '/p', { ...linux, isRootless: () => true, selinuxEnforcing: () => true });
    assert.equal(ctx.disableLabels, true);
  });

  it('asks docker and podman each in their own way', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, () => {
    const rootful = fakeRuntime('docker', `echo '["name=seccomp,profile=builtin"]'`);
    const rootless = fakeRuntime('docker', `echo '["name=rootless"]'`);
    const podman = fakeRuntime('podman', 'echo true');
    const host = { platform: 'linux' as const, uid: 1000, gid: 1000 };
    assert.equal(containerRunContext(rootful.bin, config, '/p', host).user, '1000:1000');
    assert.equal(containerRunContext(rootless.bin, config, '/p', host).user, null);
    assert.equal(containerRunContext(podman.bin, config, '/p', host).user, null);
    assert.match(rootful.calls()[0]!, /info --format \{\{json \.SecurityOptions\}\}/);
    assert.match(podman.calls()[0]!, /info --format \{\{\.Host\.Security\.Rootless\}\}/);
  });

  it('reads this host by default', () => {
    const ctx = containerRunContext('docker', config, '/p');
    assert.equal(ctx.cwd, '/p');
  });
});

describe('buildImage', () => {
  it('builds the directory under the tag and streams the output', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, async () => {
    const rt = fakeRuntime('docker', 'echo step-one; echo step-two >&2');
    const seen: string[] = [];
    await buildImage(rt.bin, 'img:1', tmp, (line) => seen.push(line));
    assert.deepEqual(rt.calls(), [`build -t img:1 ${tmp}`]);
    assert.deepEqual(seen.sort(), ['step-one', 'step-two']);
  });

  it('says why a build failed, whichever stream said it', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, async () => {
    const rt = fakeRuntime('docker', 'echo "Step 2/3 : RUN false"; echo "returned a non-zero code: 1" >&2; exit 1');
    await assert.rejects(buildImage(rt.bin, 'img:1', tmp),
      (err: Error) => /build failed \(exit 1\)/.test(err.message) && /RUN false/.test(err.message) && /non-zero code/.test(err.message));
  });

  it('gives up after its time limit', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, async () => {
    const rt = fakeRuntime('docker', 'exec sleep 30');
    await assert.rejects(buildImage(rt.bin, 'img:1', tmp, undefined, { timeoutMs: 200 }), /build timed out after 200ms/);
  });

  it('takes its time limit from the environment', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, async () => {
    const rt = fakeRuntime('docker', 'exec sleep 30');
    process.env.AMI_CONTAINER_BUILD_TIMEOUT_MS = '150';
    try {
      await assert.rejects(buildImage(rt.bin, 'img:1', tmp), /build timed out after 150ms/);
    } finally {
      delete process.env.AMI_CONTAINER_BUILD_TIMEOUT_MS;
    }
  });

  it('stops when cancelled, before or during the build', { skip: process.platform === 'win32' && 'the fake runtime is a POSIX script and Windows has no uid' }, async () => {
    const rt = fakeRuntime('docker', 'exec sleep 30');
    const before = new AbortController();
    before.abort();
    await assert.rejects(buildImage(rt.bin, 'img:1', tmp, undefined, { signal: before.signal }), /abort/i);
    assert.deepEqual(rt.calls(), []);
    const during = new AbortController();
    const running = buildImage(rt.bin, 'img:1', tmp, undefined, { signal: during.signal });
    setTimeout(() => during.abort(), 100);
    await assert.rejects(running, /abort/i);
  });
});

// Linux must have Docker. The hosted macOS runners have none, and Windows ones run only Windows containers.
const noRuntimeHere = process.platform !== 'linux' && !hasDocker() && 'no container runtime on this system';
function hasDocker(): boolean {
  try {
    return execFileSync('docker', ['version', '--format', '{{.Server.Os}}'], { encoding: 'utf8', stdio: ['ignore', 'pipe', 'ignore'] }).trim() === 'linux';
  } catch { return false; }
}

describe('with a real container runtime', () => {
  const dir = buildDir('real', { Dockerfile: 'FROM alpine:3\nCOPY greet /greet\nENTRYPOINT ["sh", "/greet"]\n', greet: 'echo made-in-the-container > note.txt\n' });
  const config = { image: 'ami-test-mcp-build', build: dir, workspace: '/work', extraArgs: ['--network', 'none'] };
  const project = path.join(tmp, 'project');
  before(() => fs.mkdirSync(project, { recursive: true }));
  after(() => {
    try { execFileSync('docker', ['rmi', '-f', containerImageRef(config)], { stdio: 'ignore' }); } catch { /* never built */ }
  });

  it('builds the image, and what runs in it lands in the project as this user', { skip: noRuntimeHere }, async () => {
    const image = containerImageRef(config);
    assert.equal(isImageAvailable('docker', image), false);
    await buildImage('docker', image, dir);
    assert.equal(isImageAvailable('docker', image), true);
    execFileSync('docker', buildContainerArgs(config, containerRunContext('docker', config, project)), { stdio: 'pipe' });
    const note = path.join(project, 'note.txt');
    assert.equal(fs.readFileSync(note, 'utf8').trim(), 'made-in-the-container');
    if (process.getuid) assert.equal(fs.statSync(note).uid, process.getuid());
  });
});

describe('McpManager with a built container server', () => {
  const project = fs.mkdtempSync(path.join(tmp, 'proj-'));
  fs.mkdirSync(path.join(project, 'ctx'));
  fs.writeFileSync(path.join(project, 'ctx', 'Dockerfile'), 'FROM scratch\n');
  const server = (): McpServerConfig => ({
    command: '', containerConfig: { image: 'ami-x', build: 'ctx', workspace: '/work' },
  });

  class FakeClient {
    state = 'ready';
    serverInfo = null;
    tools: unknown[] = [];
    resources: unknown[] = [];
    uptime = null;
    on() { return this; }
    once() { return this; }
    async connect() {}
    async listTools() { return []; }
    disconnect() {}
  }

  function manager(opts: { available?: boolean; runtime?: string | null } = {}) {
    const mgr = new McpManager();
    mgr.setRootPaths([project]);
    const seen: { builds: unknown[][]; pulls: unknown[][]; launches: { command: string; args?: string[] }[] } = { builds: [], pulls: [], launches: [] };
    mgr._resolveRuntime = () => (opts.runtime === undefined ? 'docker' : opts.runtime);
    mgr._isImageAvailable = () => opts.available ?? false;
    mgr._containerRunContext = (_rt, _config, cwd) => ({ cwd });
    mgr._pullImage = async (...args: unknown[]) => { seen.pulls.push(args); };
    mgr._buildImage = async (...args: unknown[]) => { seen.builds.push(args); (args[3] as (l: string) => void)?.('Step 1/1'); };
    mgr._createClient = ((options: { command: string; args?: string[] }) => { seen.launches.push(options); return new FakeClient(); }) as never;
    return { mgr, seen };
  }

  it('builds from the project directory, then runs with the project mounted', async () => {
    const { mgr, seen } = manager();
    const lines: string[] = [];
    const cancel = new AbortController();
    mgr.addPendingServer('b', server());
    await mgr.ensureConnected('b', { signal: cancel.signal, onProgress: (l) => lines.push(l) }).catch(() => {});
    const [runtime, image, dir, , options] = seen.builds[0] as [string, string, string, unknown, { signal: AbortSignal }];
    assert.equal(runtime, 'docker');
    assert.match(image, /^ami-x:[0-9a-f]{12}$/);
    assert.equal(dir, path.join(project, 'ctx'));
    assert.equal(options.signal, cancel.signal);
    assert.equal(seen.pulls.length, 0, 'a built image is never pulled');
    assert.ok(lines.includes(`building image ${image}`) && lines.includes('Step 1/1'), lines.join('|'));
    assert.deepEqual(seen.launches[0]!.args, ['run', '-i', '--rm', '-v', `${project}:/work`, '-w', '/work', image]);
    mgr.disconnectAll();
  });

  it('builds for a server connected without being pending first', async () => {
    const { mgr, seen } = manager();
    mgr.addServer('b', server());
    await mgr.connectServer('b').catch(() => {});
    assert.equal(seen.builds.length, 1);
    mgr.disconnectAll();
  });

  it('leaves an image that is already there', async () => {
    const { mgr, seen } = manager({ available: true });
    mgr.addPendingServer('b', server());
    assert.equal(mgr.listAllServers()[0]!.name, 'b');
    await mgr.ensureConnected('b').catch(() => {});
    assert.equal(seen.builds.length + seen.pulls.length, 0);
    mgr.disconnectAll();
  });

  it('says to install a runtime when there is none', async () => {
    const { mgr } = manager({ runtime: null });
    mgr.addPendingServer('b', server());
    await assert.rejects(mgr.ensureConnected('b'), /runs in a container: install docker or podman/);
    mgr.disconnectAll();
  });

  it('falls back to a command the config also names when there is no runtime', async () => {
    const { mgr, seen } = manager({ runtime: null });
    mgr.addPendingServer('b', { ...server(), command: 'local-server' });
    await mgr.ensureConnected('b').catch(() => {});
    assert.equal(seen.launches[0]!.command, 'local-server');
    mgr.disconnectAll();
  });

  it('uses the working directory when no root is set', () => {
    const mgr = new McpManager();
    mgr._resolveRuntime = () => 'docker';
    let mounted = '';
    mgr._containerRunContext = (_rt, _config, cwd) => { mounted = cwd; return { cwd }; };
    mgr.addServer('b', { command: '', containerConfig: { image: 'img', workspace: '/work' } });
    assert.equal(mounted, process.cwd());
    mgr.disconnectAll();
  });
});

describe('the connect tool', () => {
  it('bounds its own time, and passes cancel and build progress through', async () => {
    const tool = createMcpConnectTool('blender', 'Blender');
    assert.equal(tool.ownsTimeout, true);
    const statuses: string[] = [];
    const cancel = new AbortController();
    let signal: AbortSignal | undefined;
    const context = {
      abortSignal: cancel.signal,
      onStatus: (text: string) => statuses.push(text),
      _mcpManager: {
        ensureConnected: async (_name: string, opts: { signal?: AbortSignal; onProgress: (l: string) => void }) => {
          signal = opts.signal;
          opts.onProgress(`Step 1/7 : FROM ${'x'.repeat(200)}`);
        },
        getToolsForServer: () => [{ name: 'execute_blender_code' }],
      },
    } as unknown as ToolContext;
    const result = await tool.execute({}, context);
    assert.equal(result.isError, undefined);
    assert.equal(signal, cancel.signal);
    assert.equal(statuses[0]!.startsWith('Preparing blender: Step 1/7 : FROM'), true);
    assert.ok(statuses[0]!.length <= 'Preparing blender: '.length + 100);
  });
});

describe('config shape and expansion', () => {
  it('accepts a built, mounted container server', () => {
    assert.deepEqual(validateMcpServerConfigShape({ command: '', containerConfig: { image: 'i', build: 'd', workspace: '/w', extraArgs: ['-e', 'A=1'] } }), []);
  });

  it('names what is wrong with a container config', () => {
    assert.match(validateMcpServerConfigShape({ containerConfig: 'kali' }).join(), /must be an object/);
    const issues = validateMcpServerConfigShape({ containerConfig: { image: '', build: 3, workspace: 'rel', extraArgs: [1] } });
    assert.equal(issues.length, 4);
    assert.match(issues.join(), /image.*build.*workspace.*extraArgs/s);
  });

  it('expands variables in the build directory', () => {
    const out = expandMcpServerConfigEnv({
      command: '', pluginRoot: '/opt/plugin', containerConfig: { image: 'i', build: '${CLAUDE_PLUGIN_ROOT}/server' },
    });
    assert.equal(out.containerConfig!.build, '/opt/plugin/server');
  });
});
