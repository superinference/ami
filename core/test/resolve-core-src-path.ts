/**
 * Resolve `core/src` on disk for tests that read source files. Works under plain
 * `tsx` (`core/test`) and the native-ESM coverage build (`core/.esm-build-N/test`).
 */
import * as fs from 'node:fs';
import * as path from 'node:path';
import { fileURLToPath } from 'node:url';

export function resolveCoreSrcDir(): string {
  const here = path.dirname(fileURLToPath(import.meta.url));
  for (const rel of ['../src', '../../src']) {
    const dir = path.resolve(here, rel);
    if (fs.existsSync(path.join(dir, 'types.ts')) || fs.existsSync(path.join(dir, 'hooks.ts'))) {
      return dir;
    }
  }
  throw new Error(`cannot resolve core/src from test dir ${here}`);
}

export function resolveCoreSrcSubdir(...segments: string[]): string {
  return path.join(resolveCoreSrcDir(), ...segments);
}