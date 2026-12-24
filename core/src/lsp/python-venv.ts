/**
 * Project virtualenv detection for Python language servers.
 *
 * A Python server (pyright and friends) resolves imports against the interpreter
 * it finds on PATH. When the project keeps its packages in a `.venv`/`venv` that
 * was not activated before AMI started, every installed import is reported as
 * unresolved. This builds the env overlay that "activates" that venv for the
 * spawned server: `VIRTUAL_ENV` plus the venv's bin dir first on PATH.
 */
import * as fs from 'node:fs';
import * as path from 'node:path';

/** True when a server config serves Python files. */
export function isPythonServer(language: string, extensionToLanguage: Record<string, string> | undefined): boolean {
  return language === 'python' || Object.values(extensionToLanguage ?? {}).includes('python');
}

/**
 * Env overlay activating `<root>/.venv` (or `<root>/venv`), or undefined when there
 * is none or a venv is already active (`VIRTUAL_ENV` set in `baseEnv`).
 */
export function pythonVenvEnv(
  root: string,
  baseEnv: NodeJS.ProcessEnv,
  platform: NodeJS.Platform = process.platform,
): Record<string, string> | undefined {
  if (baseEnv.VIRTUAL_ENV) return undefined;
  const win = platform === 'win32';
  const binName = win ? 'Scripts' : 'bin';
  const python = win ? 'python.exe' : 'python';
  for (const name of ['.venv', 'venv']) {
    const venv = path.join(root, name);
    const bin = path.join(venv, binName);
    if (!fs.existsSync(path.join(bin, python))) continue;
    const pathKey = win ? (Object.keys(baseEnv).find((k) => k.toUpperCase() === 'PATH') ?? 'Path') : 'PATH';
    const current = baseEnv[pathKey];
    const delimiter = win ? ';' : ':';
    return { VIRTUAL_ENV: venv, [pathKey]: current ? `${bin}${delimiter}${current}` : bin };
  }
  return undefined;
}
