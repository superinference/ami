import { test, mock, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { HookManager } from '../src/hooks.ts';
import { hookPluginDiscoverHooks } from '../src/hooks-injectable-seams.ts';

afterEach(() => mock.restoreAll());

function setup(files: Record<string, string | null>) {
  const cwd = fs.mkdtempSync(path.join(os.tmpdir(), 'hpr-al-'));
  const bundles = Object.entries(files).map(([name, body]) => {
    const root = path.join(cwd, name);
    fs.mkdirSync(root, { recursive: true });
    const hooksFile = path.join(root, 'hooks.json');
    if (body !== null) fs.writeFileSync(hooksFile, body);
    return { name, root, hooksFile };
  });
  // Only the project-tier dir yields bundles, so the user tier stays empty.
  mock.method(hookPluginDiscoverHooks, 'discoverPlugins', (dir: string) => (dir.startsWith(cwd) ? bundles : []));
  return cwd;
}

const mapKeyed = JSON.stringify({ hooks: { PreToolUse: [{ matcher: 'Bash', hooks: [{ type: 'command', command: 'true' }] }] } });

test('managed-only policy blocks plugin hooks', () => {
  const cwd = setup({ a: mapKeyed });
  const hm = new HookManager();
  hm.setWorkspaceTrusted(true);
  hm.setAllowManagedHooksOnly(true);
  assert.equal(hm.reloadPluginHooks(cwd).registered, 0);
  fs.rmSync(cwd, { recursive: true, force: true });
});

test('map-keyed hooks register when trusted; skipped when untrusted; missing and broken files tolerated', () => {
  const cwd = setup({ a: mapKeyed, missing: null, broken: '{nope' });
  const hm = new HookManager();
  hm.setWorkspaceTrusted(false);
  assert.equal(hm.reloadPluginHooks(cwd).registered, 0);
  hm.setWorkspaceTrusted(true);
  const r = hm.reloadPluginHooks(cwd);
  assert.equal(r.registered, 1);
  assert.ok(hm.getConfigErrors().some((e) => String((e as { filePath?: string; path?: string }).filePath ?? (e as { path?: string }).path).includes('broken')));
  assert.equal(hm.reloadPluginHooks(cwd).cleared, 1);
  fs.rmSync(cwd, { recursive: true, force: true });
});
