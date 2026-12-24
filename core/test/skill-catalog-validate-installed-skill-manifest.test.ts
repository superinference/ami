import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  isHexSha256, formatSkillSourceSuffix, hasUnsafeShape, candidateForms, isSafeSegment,
  isSafeRelativePath, isValidGitRef, extractCatalogVersion, extractCatalogOwner,
  validateInstalledSkillManifest, compareSemver, MAX_TAGS_PER_SKILL,
} from '../src/skill-catalog-validate-installed-skill-manifest';

describe('skill-catalog-validate-installed-skill-manifest', () => {
  it('isHexSha256', () => {
    assert.equal(isHexSha256('a'.repeat(64)), true);
    assert.equal(isHexSha256('A'.repeat(64)), false);
    assert.equal(isHexSha256(1), false);
  });

  it('formatSkillSourceSuffix', () => {
    assert.equal(formatSkillSourceSuffix(null), '');
    assert.equal(formatSkillSourceSuffix({ tier: 'core', bundleName: 'pk' }), '(pk)');
    assert.equal(formatSkillSourceSuffix({ tier: 'core' }), '(bundled)');
    assert.equal(formatSkillSourceSuffix({ tier: 'installed' }), '(installed)');
    assert.equal(formatSkillSourceSuffix({ tier: 'user' }), '(user)');
    assert.equal(formatSkillSourceSuffix({ tier: 'project' }), '(project)');
    assert.equal(formatSkillSourceSuffix({ tier: 'other' as never }), '');
  });

  it('segment and path safety', () => {
    for (const s of ['', '.', '..', 'a\0b', 'a/b', 'a\\b']) assert.equal(hasUnsafeShape(s), true);
    assert.equal(hasUnsafeShape('ok'), false);
    assert.deepEqual(candidateForms('%252F'), ['%252F', '%2F', '/']);
    assert.deepEqual(candidateForms('%E0%A4%A'), ['%E0%A4%A']);
    assert.ok(candidateForms('．．').includes('..'));
    assert.equal(isSafeSegment(''), false);
    assert.equal(isSafeSegment('a'.repeat(256)), false);
    assert.equal(isSafeSegment('%2e%2e'), false);
    assert.equal(isSafeSegment('skill'), true);
    assert.equal(isSafeRelativePath(''), false);
    assert.equal(isSafeRelativePath('/abs'), false);
    assert.equal(isSafeRelativePath('../x'), false);
    assert.equal(isSafeRelativePath('a/%2e%2e'), false);
    assert.equal(isSafeRelativePath('a/b.md'), true);
  });

  it('isValidGitRef', () => {
    for (const r of ['', 'a'.repeat(256), 'a..b', 'a//b', 'a/', 'a.', '-x']) assert.equal(isValidGitRef(r), false, r);
    assert.equal(isValidGitRef('feature/x-1.2'), true);
  });

  it('catalog version/owner extraction', () => {
    assert.equal(extractCatalogVersion({ version: '1' }), '1');
    assert.equal(extractCatalogVersion({ metadata: { version: '2' } }), '2');
    assert.equal(extractCatalogVersion({ metadata: { version: 3 } }), undefined);
    assert.equal(extractCatalogVersion({ metadata: [] }), undefined);
    assert.equal(extractCatalogOwner({ owner: 'o' }), 'o');
    assert.equal(extractCatalogOwner({ owner: { name: 'n' } }), 'n');
    assert.equal(extractCatalogOwner({ owner: { name: ' ' }, author: 'a' }), 'a');
    assert.equal(extractCatalogOwner({ owner: [], author: ' ' }), undefined);
    assert.equal(extractCatalogOwner({ owner: ' ' }), undefined);
  });

  it('validateInstalledSkillManifest', () => {
    assert.equal(validateInstalledSkillManifest(null), null);
    assert.equal(validateInstalledSkillManifest([]), null);
    assert.equal(validateInstalledSkillManifest({ skills: [] }), null);
    assert.equal(validateInstalledSkillManifest({ url: 'u' }), null);
    assert.equal(validateInstalledSkillManifest({ url: 'u', skills: [], schemaVersion: 2 }), null);
    const bare = validateInstalledSkillManifest({ url: 'u', skills: [null, { name: 5 }, { name: '../x' }, { name: 'a' }] })!;
    assert.deepEqual(bare, {
      url: 'u', catalogName: undefined, catalogVersion: undefined, owner: undefined, schemaVersion: undefined,
      fetchedAt: '', catalogChecksum: undefined,
      skills: [{ name: 'a', version: undefined, category: undefined, tags: undefined }],
    });
    const full = validateInstalledSkillManifest({
      url: 'u', catalogName: 'c', catalogVersion: '1', owner: 'o', schemaVersion: 1, fetchedAt: 't', catalogChecksum: 'x',
      skills: [
        { name: 'b', version: '1', category: 'cat', tags: ['t', ' ', 3, ...Array(MAX_TAGS_PER_SKILL + 5).fill('z')] },
        { name: 'c', tags: [' '] },
      ],
    })!;
    assert.equal(full.schemaVersion, 1);
    assert.equal(full.skills[0]!.tags!.length, MAX_TAGS_PER_SKILL);
    assert.equal(full.skills[1]!.tags, undefined);
  });

  it('compareSemver', () => {
    assert.equal(compareSemver('v1.2.3', '1.2.3-beta'), 0);
    assert.equal(compareSemver('1.10', '1.9.9'), 1);
    assert.equal(compareSemver('1', '1.0.1'), -1);
    assert.equal(compareSemver('x.1', '0.1'), 0);
  });
});
