/**
 * Gitignore filtering and URI rendering edges: a check-ignore result without
 * stdout, items with no URI, and an empty URI rendering.
 */
import { it, afterEach, mock } from 'node:test';
import assert from 'node:assert/strict';
import { filterGitIgnoredLocations, _gitIgnoreFilterHooks } from '../src/tools/lsp-gitignore-filter';
import { formatUri } from '../src/tools/lsp-operations';

afterEach(() => mock.restoreAll());

it('items without any URI are returned untouched', async () => {
  const items = [{ u: undefined }, { u: '' }];
  assert.equal(await filterGitIgnoredLocations(items, (i) => i.u, '/'), items);
});

it('a check-ignore success without stdout ignores nothing', async () => {
  mock.method(_gitIgnoreFilterHooks, 'execFileAsync', async () => ({}) as never);
  const items = [{ u: 'file:///proj/a.ts' }];
  assert.equal(await filterGitIgnoredLocations(items, (i) => i.u, '/'), items);
});

it('ignored paths drop their items and keep URI-less ones', async () => {
  mock.method(_gitIgnoreFilterHooks, 'execFileAsync', async () => ({ stdout: '/proj/a.ts\n' }) as never);
  const items = [{ u: 'file:///proj/a.ts' }, { u: undefined }, { u: 'file:///proj/b.ts' }];
  assert.deepEqual(await filterGitIgnoredLocations(items, (i) => i.u, '/'), [{ u: undefined }, { u: 'file:///proj/b.ts' }]);
});

it('formatUri renders an empty URI as unknown', () => {
  assert.equal(formatUri(''), '<unknown location>');
  assert.equal(formatUri(undefined), '<unknown location>');
});
