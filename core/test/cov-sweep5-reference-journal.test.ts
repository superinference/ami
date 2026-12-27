// Git-root resolution on a git without --path-format, and the startup migration
// stamp leaving a file that already carries the current generation untouched.
import { after, describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { resolveGitRootUncached } from '../src/reference-journal-build-usage-fields';
import { CURRENT_MIGRATION_VERSION, runStartupMigrations } from '../src/reference-journal';

const tmp = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep5-rj-'));
after(() => fs.rmSync(tmp, { recursive: true, force: true }));

describe('resolveGitRootUncached', () => {
  it('falls back to --show-toplevel when --git-common-dir is rejected', () => {
    const bin = path.join(tmp, 'bin');
    const top = fs.realpathSync(fs.mkdtempSync(path.join(tmp, 'top-')));
    fs.mkdirSync(bin);
    const git = path.join(bin, 'git');
    fs.writeFileSync(git, `#!/bin/sh\ncase "$*" in *git-common-dir*) exit 129;; *show-toplevel*) echo "${top}";; esac\n`, { mode: 0o755 });
    const savedPath = process.env.PATH;
    process.env.PATH = `${bin}${path.delimiter}${savedPath ?? ''}`;
    try {
      assert.equal(resolveGitRootUncached(tmp), top);
    } finally {
      process.env.PATH = savedPath;
    }
  });
});

describe('runStartupMigrations stamp', () => {
  it('keeps a settings file that a relocation brought in already stamped', async () => {
    const home = fs.mkdtempSync(path.join(tmp, 'home-'));
    fs.mkdirSync(path.join(home, '.superinference'));
    const stamped = JSON.stringify({ migrationVersion: CURRENT_MIGRATION_VERSION, keep: 'me' });
    fs.writeFileSync(path.join(home, '.superinference', 'marketplaces.json'), stamped);
    const configPath = path.join(home, '.ami', 'marketplaces.json');
    const res = await runStartupMigrations({ HOME: home } as NodeJS.ProcessEnv, configPath);
    assert.equal(res.ranVersion, CURRENT_MIGRATION_VERSION);
    assert.deepEqual(res.relocatedDirs, ['marketplaces.json']);
    assert.deepEqual(JSON.parse(fs.readFileSync(configPath, 'utf8')), { migrationVersion: CURRENT_MIGRATION_VERSION, keep: 'me' });
  });
});
