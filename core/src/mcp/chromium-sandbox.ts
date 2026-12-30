/**
 * Whether Chrome can start its own sandbox on this machine. It cannot inside many containers and
 * user namespaces, where it aborts at launch and every browser tool call fails. A browser MCP
 * server declares the environment to start it with in that case (`noSandboxEnv`), so it works the
 * same everywhere; the sandbox stays on wherever it can run.
 */
import { execFile } from 'node:child_process';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { recordPrerequisite } from '../prerequisites';

export const SANDBOX_CHECKS = ['works', 'blocked', 'unknown'] as const;
export type SandboxCheck = (typeof SANDBOX_CHECKS)[number];

const CHROME_NAMES = ['google-chrome', 'google-chrome-stable', 'chromium', 'chromium-browser'];

export interface SandboxCheckDeps {
  platform?: NodeJS.Platform;
  /** Where to look for Chrome. */
  path?: string;
  /** Installed outside PATH on some distributions. */
  extra?: string[];
  timeoutMs?: number;
}

function findChrome(deps: SandboxCheckDeps): string | undefined {
  const folders = (deps.path ?? process.env.PATH ?? '').split(path.delimiter).filter(Boolean);
  const places = [...folders.flatMap((f) => CHROME_NAMES.map((n) => path.join(f, n))), ...(deps.extra ?? ['/opt/google/chrome/chrome'])];
  return places.find((p) => fs.existsSync(p));
}

/** Start Chrome headless on an empty page with a throwaway profile; true when it exits cleanly. */
async function starts(chrome: string, extra: string[], timeoutMs: number): Promise<boolean> {
  const profile = await fs.promises.mkdtemp(path.join(os.tmpdir(), 'ami-chrome-check-'));
  try {
    return await new Promise((resolve) => {
      execFile(chrome, ['--headless=new', '--disable-gpu', `--user-data-dir=${profile}`, ...extra, '--dump-dom', 'about:blank'],
        { timeout: timeoutMs }, (error) => resolve(!error));
    });
  } finally {
    await fs.promises.rm(profile, { recursive: true, force: true }).catch(() => {});
  }
}

/** 'blocked' only when Chrome fails with its sandbox and starts without it. */
export async function checkChromiumSandbox(deps: SandboxCheckDeps = {}): Promise<SandboxCheck> {
  // macOS and Windows sandboxes do not depend on what the process is nested in.
  if ((deps.platform ?? process.platform) !== 'linux') return 'works';
  const chrome = findChrome(deps);
  if (!chrome) return 'unknown';
  const timeout = deps.timeoutMs ?? 20_000;
  if (await starts(chrome, [], timeout)) return 'works';
  return (await starts(chrome, ['--no-sandbox'], timeout)) ? 'blocked' : 'unknown';
}

/**
 * Add `noSandboxEnv` to a server's environment when the sandbox is blocked. A variable the
 * user already set, here or in the server's config, is left as it is.
 */
export async function applyNoSandboxEnv(
  server: string,
  env: Record<string, string>,
  noSandboxEnv: Record<string, string>,
  check: () => Promise<SandboxCheck> = checkChromiumSandbox,
): Promise<void> {
  const unset = Object.entries(noSandboxEnv).filter(([name]) => env[name] === undefined && process.env[name] === undefined);
  if (unset.length === 0 || (await check()) !== 'blocked') return;
  for (const [name, value] of unset) env[name] = value;
  recordPrerequisite({
    id: 'browser-sandbox',
    label: 'Chrome sandbox',
    state: 'unavailable',
    reason: `Chrome cannot start its sandbox here, so the '${server}' server runs it without one; open only pages you trust`,
    fix: 'run AMI outside the container, or allow unprivileged user namespaces for it',
  });
}
