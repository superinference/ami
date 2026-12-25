/**
 * Branch coverage for permission helpers: config-folder scoping, typed flag
 * validation, docker flag lists, redirection stripping, no-op cd stripping,
 * disguised bare repos, prompt-rule descriptions, gh host targeting and the
 * docker subcommand scan of the bash classifier.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { matchConfigFolderRoot } from '../src/permissions-validate-permission-update';
import { validateTypedCommandFlags, dockerReadOnlyFlagsSafe } from '../src/permissions-contains-shell-substitution';
import { stripOutputRedirections, stripLeadingNoopCd, isDisguisedBareGitRepo } from '../src/permissions-strip-output-redirections';
import { extractPromptDescription } from '../src/permissions-get-skill-scope-rule';
import { ghArgsTargetForeignHost } from '../src/permissions-get-paths-for-permission-check';
import { classifyBashCommandCore } from '../src/permissions-bash-classifier';
import type { SafeCommandFlagDef } from '../src/permissions-permission-verdict';

describe('matchConfigFolderRoot', () => {
  it('returns null for an empty path and finds a global config folder', () => {
    assert.equal(matchConfigFolderRoot('', '/w'), null);
    const r = matchConfigFolderRoot(path.join(os.homedir(), '.ami', 'settings.json'), '/somewhere/else');
    assert.equal(r?.scope, 'global-config-folder');
  });
});

describe('typed flags', () => {
  it('a no-argument flag given a value is refused', () => {
    const def = { argTypes: { '-a': 'none' }, blocked: new Set<string>(), allowed: new Set<string>(), strict: false } as unknown as SafeCommandFlagDef;
    assert.equal(validateTypedCommandFlags(def, ['-a=1']), false);
  });
  it('docker read-only flags accept an inline value', () => {
    assert.equal(dockerReadOnlyFlagsSafe('logs', ['--tail=5', 'c']), true);
  });
});

describe('redirection and cd stripping', () => {
  it('strips a leading redirection and one after a space', () => {
    assert.equal(stripOutputRedirections('>out ls').trim(), 'ls');
    assert.equal(stripOutputRedirections('ls >out -l').replace(/\s+/g, ' ').trim(), 'ls -l');
  });
  it('leaves a command whose first segment is blank', () => {
    assert.equal(stripLeadingNoopCd('  ; ls'), '  ; ls');
  });
  it('a .git directory without HEAD is checked against the bare-repo markers', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'mr-bare-'));
    try {
      fs.mkdirSync(path.join(dir, '.git'));
      assert.equal(isDisguisedBareGitRepo(dir), false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('prompt rules and gh hosts', () => {
  it('an empty prompt description is null', () => {
    assert.equal(extractPromptDescription('prompt:   '), null);
  });
  it('skips empty tokens when scanning gh arguments', () => {
    assert.equal(ghArgsTargetForeignHost(['', 'owner/repo']), false);
    assert.equal(ghArgsTargetForeignHost(['host/owner/repo']), true);
  });
});

describe('classifyBashCommandCore docker scan', () => {
  it('a docker-suffixed command word is not treated as docker', () => {
    assert.notEqual(classifyBashCommandCore('my-docker ps'), 'safe');
  });
});
