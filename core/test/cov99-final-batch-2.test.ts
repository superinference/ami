/** Argument and path classification only; nothing here is executed by a shell. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { isJqDangerous, dockerReadOnlyFlagsSafe, validateTypedCommandFlags } from '../src/permissions-contains-shell-substitution';
import { ghArgsExfiltrate } from '../src/tools/bash-security-extract-input-redirection-paths';
import { extractJqPaths, extractTrPaths, getGlobBaseDirectory, extractRmTargets } from '../src/tools/bash-security-get-glob-base-directory';
import { getPathsForPermissionCheck, ghArgsTargetForeignHost } from '../src/permissions-get-paths-for-permission-check';
import { parseFileImagesOutput, parseImageToolMetadata } from '../src/tools/file-read-build-file-read-input-schema';
import { validateModelOnWrite, generateModelSection } from '../src/tools/config-tool-generate-model-section';
import { buildCompletionSummary } from '../src/process-manager-build-completion-summary';

describe('flag and path extraction', () => {
  it('spots file-loading jq flags and reads inline docker flag values', () => {
    assert.equal(isJqDangerous(['--rawfile', 'x', 'f']), true);
    assert.equal(dockerReadOnlyFlagsSafe('ps', ['--format={{.ID}}', 'name']), true);
    assert.equal(validateTypedCommandFlags({ argTypes: { '--name': 'string' }, blocked: new Set(), allowed: new Set() } as never, ['--name=-x']), false);
  });

  it('ignores empty tokens and values when scanning for destinations', () => {
    assert.equal(ghArgsExfiltrate(['', '--flag=', 'a/b']), false);
    assert.equal(ghArgsExfiltrate(['a/b/c']), true);
    assert.equal(ghArgsTargetForeignHost(['', 'a/b']), false);
  });

  it('treats everything after the option terminator as operands', () => {
    assert.deepEqual(extractJqPaths(['.', '--', '-a', 'b']), ['-a', 'b']);
    assert.deepEqual(extractTrPaths(['--delete', 'abc', 'f']), ['f']);
    assert.equal(getGlobBaseDirectory('/*'), '/');
    assert.deepEqual(extractRmTargets('rm -- notes.txt'), ['notes.txt']);
  });

  it('follows relative links from a relative starting point', () => {
    const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'ami-final2-')));
    try {
      fs.writeFileSync(path.join(dir, 'target'), '');
      fs.symlinkSync('target', path.join(dir, 'link'));
      const hops = getPathsForPermissionCheck(path.relative(process.cwd(), path.join(dir, 'link')));
      assert.deepEqual(hops, [path.join(dir, 'link'), path.join(dir, 'target')]);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});

describe('tool output parsing and model guidance', () => {
  it('rejects non-text output', () => {
    assert.equal(parseFileImagesOutput(undefined as never), null);
    assert.equal(parseImageToolMetadata(7 as never), null);
  });

  it('accepts any model without a provider and explains a blank one', async () => {
    assert.deepEqual(await validateModelOnWrite('x', {} as never), { valid: true });
    const verdict = await validateModelOnWrite('  ', { _providerConfig: { provider: 'openai', apiKey: 'k', model: 'm' } } as never);
    assert.equal(verdict.valid, false);
    assert.match(verdict.error!, /not a valid model.*empty/);
  });

  it('renders the alias catalogue even with no providers', () => {
    assert.match(generateModelSection(() => []), /opus/i);
  });

  it('describes a stopped workflow', () => {
    assert.equal(buildCompletionSummary('killed', null, 'workflow'), 'workflow run stopped');
    assert.equal(buildCompletionSummary('failed', 2, 'workflow'), 'workflow run failed (exit code 2)');
  });
});
