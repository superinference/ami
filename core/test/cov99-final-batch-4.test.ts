import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import { GPT_MAIN } from './helpers/catalog-pricing';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import * as http from 'node:http';
import { execFileSync } from 'node:child_process';
import '../src/permissions';
import { configLockHooks } from '../src/config';
import { migrateDeprecatedModelAlias } from '../src/reference-journal';
import { persistPositiveCapability, runGit, isDirOnPath } from '../src/reference-journal-persist-positive-capability';
import { listModels, validateModel } from '../src/model-registry';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';
import { logUnexpectedReadError, createFileIfAbsent, worktreeMainRootFromPointer, realpathWithin } from '../src/memory-truncate-entrypoint-content';

let root = '';
beforeEach(() => { root = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-final4-'))); });
afterEach(() => { mock.restoreAll(); fs.rmSync(root, { recursive: true, force: true }); });

describe('startup persistence failures', () => {
  it('logs and carries on when the config cannot be locked', async () => {
    mock.method(configLockHooks, 'withFileLockSync', () => { throw new Error('locked out'); });
    const file = path.join(root, 'config.json');
    fs.writeFileSync(file, '{"model":"m"}');
    assert.equal(await migrateDeprecatedModelAlias(file), null);
    assert.equal(persistPositiveCapability('fancy', true, file), false);
  });
});

describe('path and git probes', () => {
  it('returns null for a command that prints nothing', () => {
    execFileSync('git', ['init', '-q'], { cwd: root, stdio: 'ignore' });
    assert.equal(runGit('rev-parse --show-prefix', root), null);
    assert.equal(isDirOnPath(root, { PATH: ` ${path.delimiter}${root}` }), true);
    assert.equal(isDirOnPath(root, {}), false);
  });
});

describe('memory file helpers', () => {
  it('tolerate odd errors, existing files and non-worktree pointers', () => {
    assert.doesNotThrow(() => logUnexpectedReadError({}, path.join(root, 'f')));
    const file = path.join(root, 'new.md');
    assert.equal(createFileIfAbsent(file), true);
    assert.equal(createFileIfAbsent(file), false);
    fs.writeFileSync(path.join(root, '.git'), 'not a pointer');
    assert.equal(worktreeMainRootFromPointer(root), null);
    assert.equal(realpathWithin('/nonexistent/\0', root), null);
  });
});

describe('model listing from the published catalog', () => {
  it('lists installed ids and rejects blank validation input', async () => {
    installBakedCatalogForCoreTests();
    const config = { provider: 'openai', model: GPT_MAIN, apiKey: 'k', baseUrl: 'https://api.openai.com/v1' } as never;
    const models = await listModels(config);
    assert.ok(models.length > 0);
    assert.ok(models.some((m) => m.id === GPT_MAIN));
    assert.equal((await validateModel(config, undefined as never)).valid, false);
    assert.equal((await validateModel(config, 'totally-not-in-catalog')).valid, false);
  });
});
