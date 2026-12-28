/** Scanning a plugin's own folder finds no plugin inside its manifest directory. */
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { discoverPlugins } from '../src/plugins';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'plugin-manifest-dirs-'));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

describe('plugin discovery', () => {
  for (const manifestDir of ['.ami-plugin', '.claude-plugin']) {
    it(`does not take ${manifestDir} for a plugin`, () => {
      const root = path.join(tmp, manifestDir.slice(1), 'bundle');
      fs.mkdirSync(path.join(root, manifestDir), { recursive: true });
      fs.writeFileSync(path.join(root, manifestDir, 'plugin.json'), '{"name":"zeta-bundle","version":"1.0.0"}');
      assert.deepEqual(discoverPlugins(root), []);
      assert.deepEqual(discoverPlugins(path.dirname(root)).map((b) => b.root), [root]);
    });
  }
});
