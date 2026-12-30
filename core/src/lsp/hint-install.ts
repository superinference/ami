/**
 * Install a missing language server by running the first AUTOMATABLE command from its
 * per-OS install hints ({@link LSP_INSTALL_HINTS}). Used by the consented/default-on
 * `lspAutoInstall` policy; this module never decides WHEN to install.
 *
 * Safety: only allowlisted package managers, no shell metacharacters, never `sudo`
 * (a privilege prompt would hang a background install), no shell (argv spawn; `.cmd`
 * shims on Windows go through `cmd` with already-validated arguments), bounded runtime
 * and output, scrubbed environment.
 */
import { execFileSync, spawn } from 'child_process';
import * as fs from 'fs';
import * as path from 'path';
import { isBinaryInstalled, clearBinaryCache } from '../utils/which';
import { sanitizeEnvForSubprocess } from '../tools/bash-subprocess-env';
import { LSP_INSTALL_HINTS, type HintPlatform } from './install-hints';
import { userHomeDir } from '../utils/path';

/** Package managers an install may run through. */
export const AUTO_INSTALL_PROGRAMS: readonly string[] = [
  'npm', 'pip', 'pip3', 'gem', 'dotnet', 'go', 'rustup', 'cargo', 'ghcup', 'opam', 'cs',
  'brew', 'winget', 'scoop', 'choco',
];

/** Extra flags that make a manager non-interactive. */
const NON_INTERACTIVE: Record<string, string[]> = {
  winget: ['--accept-package-agreements', '--accept-source-agreements', '--silent'],
  choco: ['-y'],
};

export const HINT_INSTALL_TIMEOUT_MS = 5 * 60_000;
const OUTPUT_TAIL_BYTES = 2000;

export interface HintInstallPlan { language: string; argv: string[]; display: string }

export type HintInstallResult =
  | { ok: true; command: string }
  | { ok: false; command: string; error: string };

function platformKey(platform: NodeJS.Platform): HintPlatform {
  return platform === 'win32' ? 'win32' : platform === 'darwin' ? 'darwin' : 'linux';
}

/** Parse one hint line into argv, or null when it is prose / privileged / unsafe. */
export function parseAutomatable(hint: string): string[] | null {
  const cmd = hint.split('  (')[0]!.trim();
  if (/[&|;<>$`\\"'()]/.test(cmd)) return null;
  const argv = cmd.split(/\s+/).filter(Boolean);
  const program = argv[0];
  if (!program || !AUTO_INSTALL_PROGRAMS.includes(program) || argv.length < 2) return null;
  return [...argv, ...(NON_INTERACTIVE[program] ?? [])];
}

/** The command that would be run for `language`, or undefined when none can run unattended. */
export function planHintInstall(
  language: string,
  platform: NodeJS.Platform = process.platform,
  isInstalled: (c: string) => boolean = isBinaryInstalled,
): HintInstallPlan | undefined {
  const entry = LSP_INSTALL_HINTS[language];
  if (!entry) return undefined;
  for (const line of entry[platformKey(platform)]) {
    const argv = parseAutomatable(line);
    if (argv && isInstalled(argv[0]!)) return { language, argv, display: argv.join(' ') };
  }
  return undefined;
}

/** Per-user tool bin dirs a fresh install may land in but a running process lacks on PATH. */
export function toolBinDirs(
  home: string = userHomeDir(),
  platform: NodeJS.Platform = process.platform,
  env: NodeJS.ProcessEnv = process.env,
): string[] {
  // Installers honor these overrides, so a server installed under a custom location must be
  // found there: `go install` writes to GOBIN, else the first GOPATH entry's bin, and cargo
  // writes to CARGO_HOME/bin.
  const custom: string[] = [];
  if (env.GOBIN) custom.push(env.GOBIN);
  for (const gp of (env.GOPATH ?? '').split(path.delimiter).filter(Boolean)) custom.push(path.join(gp, 'bin'));
  if (env.CARGO_HOME) custom.push(path.join(env.CARGO_HOME, 'bin'));
  const dirs = [
    ...custom,
    path.join(home, 'go', 'bin'), path.join(home, '.cargo', 'bin'), path.join(home, '.local', 'bin'),
    path.join(home, '.dotnet', 'tools'), path.join(home, '.ghcup', 'bin'), path.join(home, '.opam', 'default', 'bin'),
    path.join(home, '.local', 'share', 'coursier', 'bin'),
  ];
  if (platform === 'darwin') dirs.push('/opt/homebrew/bin', '/usr/local/bin');
  return dirs;
}

/** Append existing tool bin dirs missing from `env.PATH` (so a just-installed server is found). */
export function extendPathWithToolBins(env: NodeJS.ProcessEnv = process.env, dirs: string[] = toolBinDirs()): void {
  const current = (env.PATH ?? '').split(path.delimiter).filter(Boolean);
  const add = dirs.filter((d) => !current.includes(d) && fs.existsSync(d));
  if (add.length) env.PATH = [...current, ...add].join(path.delimiter);
}

export type HintRunner = (argv: string[], timeoutMs: number) => Promise<{ code: number | null; output: string }>;

/** Windows runs `npm` and other scripts only through a shell; a program named `.exe` is started directly, arguments intact. */
export function needsShell(program: string, platform: NodeJS.Platform = process.platform): boolean {
  return platform === 'win32' && !/\.exe$/i.test(program);
}

const defaultRunner: HintRunner = (argv, timeoutMs) => new Promise((resolve) => {
  let output = '';
  const child = spawn(argv[0]!, argv.slice(1), {
    stdio: ['ignore', 'pipe', 'pipe'], shell: needsShell(argv[0]!), windowsHide: true,
    env: sanitizeEnvForSubprocess({ ...process.env }),
  });
  const keep = (b: Buffer): void => { output = (output + b.toString()).slice(-OUTPUT_TAIL_BYTES); };
  child.stdout?.on('data', keep);
  child.stderr?.on('data', keep);
  const timer = setTimeout(() => { child.kill('SIGKILL'); output += '\n[timed out]'; }, timeoutMs);
  child.on('error', (e) => { clearTimeout(timer); resolve({ code: null, output: e.message }); });
  child.on('close', (code) => { clearTimeout(timer); resolve({ code, output }); });
});

/**
 * npm's global prefix (where `npm install -g` writes), or undefined when it cannot be determined.
 * Honors the env overrides npm itself honors, else asks npm.
 */
export function npmGlobalPrefix(env: NodeJS.ProcessEnv = process.env): string | undefined {
  const fromEnv = env.NPM_CONFIG_PREFIX ?? env.npm_config_prefix;
  if (fromEnv) return fromEnv;
  try {
    const out = execFileSync('npm', ['prefix', '-g'], {
      encoding: 'utf8', timeout: 15_000, stdio: ['ignore', 'pipe', 'ignore'], env: sanitizeEnvForSubprocess({ ...env }),
      shell: process.platform === 'win32',
    }).trim();
    return out || undefined;
  } catch {
    return undefined;
  }
}

/** The directory `npm install -g` puts executables in for `prefix` (the prefix itself on Windows). */
export function npmGlobalBinDir(prefix: string, platform: NodeJS.Platform = process.platform): string {
  return platform === 'win32' ? prefix : path.join(prefix, 'bin');
}

export async function runHintInstall(
  plan: HintInstallPlan,
  run: HintRunner = defaultRunner,
  timeoutMs: number = HINT_INSTALL_TIMEOUT_MS,
  resolveNpmPrefix: () => string | undefined = npmGlobalPrefix,
): Promise<HintInstallResult> {
  const r = await run(plan.argv, timeoutMs);
  if (r.code === 0) {
    // An `npm install -g` writes to npm's own bin dir, which a process started without npm's
    // environment (a GUI launch, a hook, a pared-down PATH) does not have on PATH: the server was
    // installed and still "not found". Put that dir on PATH, as the per-user dirs below are.
    const npmPrefix = plan.argv[0] === 'npm' ? resolveNpmPrefix() : undefined;
    extendPathWithToolBins(process.env, npmPrefix ? [...toolBinDirs(), npmGlobalBinDir(npmPrefix)] : undefined);
    clearBinaryCache(); // an earlier "not installed" probe is cached
    return { ok: true, command: plan.display };
  }
  return { ok: false, command: plan.display, error: `\`${plan.display}\` exited ${r.code ?? 'abnormally'}: ${r.output.trim().slice(-400)}` };
}
