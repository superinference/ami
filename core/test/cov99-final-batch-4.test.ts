import { describe, it, beforeEach, afterEach, mock } from 'node:test';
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

describe('model listing from a minimal server', () => {
  it('copes with entries without ids and a blank model name', async () => {
    const server = http.createServer((_q, res) => { res.setHeader('content-type', 'application/json'); res.end(JSON.stringify({ data: [{}, { id: 'a' }] })); });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const config = { provider: 'openai', model: 'a', apiKey: '', baseUrl: `http://127.0.0.1:${(server.address() as { port: number }).port}` } as never;
    try {
      const models = await listModels(config);
      assert.deepEqual(models.map((m) => m.id).sort(), ['', 'a']);
      assert.equal((await validateModel(config, undefined as never)).valid, false);
    } finally { server.closeAllConnections(); await new Promise((r) => server.close(r)); }
  });
});
