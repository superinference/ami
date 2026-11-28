import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { getModelDisplayName, getModelDescription, getModelDescriptionForModel, getNewerVersionHint, getModelMetadata, getAgentModelDisplay } from '../src/model-registry-get-agent-model-options';
import { parseGptMajorVersion, parseCacheFile, sameCacheModels } from '../src/model-capabilities-parse-claude-version';
import { resolveNonClobberingPath, buildMemoryHeader, isSuppressedToolReference, computeRelevanceScore, parseFrontmatter } from '../src/memory-parse-frontmatter';
import { asyncRewakeDeliveryMessage, tryParseHookJson, parseElicitationResult, substituteHookArguments, sortMatchersByPriority } from '../src/hooks-async-rewake-delivery-message';
import { truncateToolInputValue, getFileExtensionForAnalytics, sanitizeAnalyticsValue, resolveLocalOnlyFields } from '../src/analytics-truncate-tool-input-value';
import { sleepSync, retryOnGitLockContention, computeGitDir, parsePRReference, _tmuxHooks } from '../src/worktree-manager-parse-pr-reference';

const temp = (fn: (dir: string) => void) => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-small-'));
  try { fn(dir); } finally { fs.rmSync(dir, { recursive: true, force: true }); }
};

describe('model lookups', () => {
  it('tolerate a missing id', () => {
    const missing = undefined as never;
    assert.equal(getModelDescription(missing), undefined);
    assert.equal(getModelDescriptionForModel(missing), undefined);
    assert.equal(getNewerVersionHint(missing), undefined);
    assert.equal(typeof getModelDisplayName(missing), 'string');
    assert.equal(getModelMetadata(missing).description, undefined);
    assert.equal(getAgentModelDisplay(null), 'Inherit from parent (default)');
    assert.equal(getAgentModelDisplay('house-model'), 'house-model');
  });

  it('parse versions and cache files defensively', () => {
    assert.equal(parseGptMajorVersion('gpt-x'), null);
    assert.equal(parseGptMajorVersion('gpt-5'), 5);
    assert.equal(parseGptMajorVersion('gpt-' + '9'.repeat(400)), null);
    assert.equal(parseCacheFile([1]), null);
    const parsed = parseCacheFile({ timestamp: 1, models: [null, [1], 'x', { id: '' }, { id: 'a', maxOutputTokens: 5 }] });
    assert.deepEqual(parsed?.models, [{ id: 'a', maxOutputTokens: 5 }]);
    assert.equal(sameCacheModels([], [{ id: 'a' }]), false);
  });
});

describe('memory frontmatter helpers', () => {
  it('reuse the file that already holds the same memory, even without a name', () => {
    temp((dir) => {
      fs.writeFileSync(path.join(dir, 'n.md'), 'no frontmatter');
      assert.equal(resolveNonClobberingPath(dir, 'n.md', ''), path.join(dir, 'n.md'));
      assert.equal(resolveNonClobberingPath(dir, 'n.md', 'other'), path.join(dir, 'n-2.md'));
    });
  });

  it('name a header after its file and score with default weights', () => {
    const header = buildMemoryHeader('/m/topic.md', 'topic.md', 'body', 1, 4);
    assert.equal(header.name, 'topic');
    assert.equal(header.description, undefined);
    assert.equal(isSuppressedToolReference({ content: 'plain' } as never, ['bash']), false);
    assert.ok(computeRelevanceScore(['a', 'b'], ['a', 'missing'], new Map()) > 0);
    assert.equal(parseFrontmatter(': no key\n').frontmatter.name, undefined);
  });
});

describe('hook text helpers', () => {
  it('ignore absent results', () => {
    assert.equal(asyncRewakeDeliveryMessage(undefined as never), undefined);
    assert.equal(tryParseHookJson(undefined as never), undefined);
    assert.deepEqual(parseElicitationResult('{"blockingError":"stop","content":[1]}'), { blockingError: 'stop' });
    assert.equal(parseElicitationResult('{"action":"maybe","blockingError":""}'), undefined);
  });

  it('substitute positional arguments and order matchers by source', () => {
    assert.equal(substituteHookArguments('$0 $9 $ARGUMENTS[7]|', 'one two'), 'one  |');
    assert.equal(substituteHookArguments('x', ''), 'x');
    assert.deepEqual(sortMatchersByPriority(['z', 'a', 'b'], { a: ['unheard-of'], b: ['unheard-of'] }), ['a', 'b', 'z']);
  });
});

describe('analytics value helpers', () => {
  it('summarise wide objects and skip private keys', () => {
    const wide = Object.fromEntries(Array.from({ length: 80 }, (_, i) => [`k${i}`, i]));
    assert.match(JSON.stringify(truncateToolInputValue(wide)), /80 keys/);
    assert.deepEqual(sanitizeAnalyticsValue({ _private: 'x', ok: 1 }), { ok: 1 });
    assert.equal(getFileExtensionForAnalytics('/'), '');
    assert.equal(getFileExtensionForAnalytics('name.'), '');
  });

  it('build a local-only matcher from names, a prefix, or neither', () => {
    assert.equal(resolveLocalOnlyFields({}), null);
    assert.deepEqual(resolveLocalOnlyFields({}, { localOnlyFieldPrefix: 'x_' }), { prefix: 'x_' });
    assert.deepEqual([...resolveLocalOnlyFields({}, { localOnlyFields: ['', 'a'] })!.names!], ['a']);
  });
});

describe('git helpers', () => {
  it('do not sleep for a zero delay and honour an abort between retries', () => {
    const started = Date.now();
    sleepSync(0);
    assert.ok(Date.now() - started < 1000);
    const locked = () => { throw new Error("fatal: Unable to create '/r/.git/index.lock': File exists."); };
    assert.throws(() => retryOnGitLockContention(locked, [1], () => true), /aborted/);
    assert.throws(() => retryOnGitLockContention(locked, []), /index\.lock/);
  });

  it('reject a gitdir pointer that is empty, missing or not a file', () => {
    temp((dir) => {
      fs.writeFileSync(path.join(dir, '.git'), 'gitdir:   ');
      assert.equal(computeGitDir(dir), null);
      fs.mkdirSync(path.join(dir, 'real'));
      fs.writeFileSync(path.join(dir, '.git'), `gitdir: ${path.join(dir, 'real')}\n`);
      assert.equal(computeGitDir(dir), path.join(dir, 'real'));
      fs.writeFileSync(path.join(dir, '.git'), 'gitdir: real');
      assert.equal(computeGitDir(dir), path.join(dir, 'real'));
    });
    temp((dir) => {
      fs.symlinkSync('/dev/null', path.join(dir, '.git'));
      assert.equal(computeGitDir(dir), null);
    });
  });

  it('only accept well-formed pull request URLs', () => {
    assert.equal(parsePRReference('https://h/o/r/pull/7/'), 7);
    assert.equal(parsePRReference('https://h/o/r/pull'), null);
    assert.equal(parsePRReference('https://h/o/r/pull/x'), null);
  });

  it('describe a tmux failure that carries no stderr', () => {
    const result = _tmuxHooks.run(['-L', 'ami-nonexistent-socket-for-test', 'has-session', '-t', 'none']);
    assert.equal(result.ok, false);
    assert.equal(typeof result.error, 'string');
  });
});
