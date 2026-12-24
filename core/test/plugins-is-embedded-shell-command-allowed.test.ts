import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'path';
import {
  GIT_NO_PROMPT_ENV, isScpLikeGitSource, TRANSPORT_HELPER_RE, redactUrlCredentials, parseGitRef,
  buildGitCloneArgs, assertPathWithinBase, resolvePluginDir, parseCommandShell,
  isEmbeddedShellCommandAllowed, parsePluginHintTags, stripPluginHintTags, parsePluginIdentifier,
  evaluatePluginHint, formatPluginHintNote,
} from '../src/plugins-is-embedded-shell-command-allowed';

describe('plugins-is-embedded-shell-command-allowed', () => {
  it('git source helpers', () => {
    assert.equal(GIT_NO_PROMPT_ENV.GIT_TERMINAL_PROMPT, '0');
    assert.equal(isScpLikeGitSource(' git@github.com:o/r.git '), true);
    assert.equal(isScpLikeGitSource('https://x'), false);
    assert.equal(isScpLikeGitSource(5 as never), false);
    assert.equal(TRANSPORT_HELPER_RE.test('ext::sh'), true);
    assert.equal(redactUrlCredentials(''), '');
    assert.equal(redactUrlCredentials(5 as never), 5);
    assert.equal(redactUrlCredentials('see https://u:p@h/x'), 'see https://***@h/x');
    assert.deepEqual(parseGitRef('u#v1'), { url: 'u', ref: 'v1' });
    assert.deepEqual(parseGitRef('u# '), { url: 'u', ref: undefined });
    assert.deepEqual(parseGitRef('#x'), { url: '#x' });
    assert.deepEqual(buildGitCloneArgs('u', 'd'), ['clone', '--depth', '1', '--', 'u', 'd']);
    assert.deepEqual(buildGitCloneArgs('u', 'd', 'r'), ['clone', '--depth', '1', '--branch', 'r', '--', 'u', 'd']);
  });

  it('path containment', () => {
    const base = path.resolve('/tmp/base');
    assert.equal(assertPathWithinBase(base, '.'), base);
    assert.equal(assertPathWithinBase(base, 'a'), path.join(base, 'a'));
    assert.throws(() => assertPathWithinBase(base, '../x'), /Path traversal/);
    assert.throws(() => resolvePluginDir(base, '..'), /Unsafe plugin name/);
    assert.equal(resolvePluginDir(base, 'p'), path.join(base, 'p'));
  });

  it('parseCommandShell', () => {
    assert.equal(parseCommandShell(1), undefined);
    assert.equal(parseCommandShell(' '), undefined);
    assert.equal(parseCommandShell(' Bash '), 'bash');
    assert.equal(parseCommandShell('zsh'), undefined);
  });

  it('isEmbeddedShellCommandAllowed', () => {
    assert.equal(isEmbeddedShellCommandAllowed(' ', ['bash']), false);
    assert.equal(isEmbeddedShellCommandAllowed('ls', undefined), false);
    assert.equal(isEmbeddedShellCommandAllowed('ls', []), false);
    assert.equal(isEmbeddedShellCommandAllowed('ls', [5 as never, ' ', 'read', 'bash']), true);
    assert.equal(isEmbeddedShellCommandAllowed('git status', ['Bash(git status:*)']), true);
    assert.equal(isEmbeddedShellCommandAllowed('rm -rf x', ['Bash(git status:*)']), false);
  });

  it('hint tags', () => {
    assert.deepEqual(parsePluginHintTags('nothing'), []);
    const err = 'a\n<ami-hint type="plugin" value="p@m" sourceCommand="mk"></ami-hint>\n\n<ami-hint type="plugin"/>\n<ami-hint type="x" value="v">';
    assert.deepEqual(parsePluginHintTags(err), [
      { value: 'p@m', type: 'plugin', sourceCommand: 'mk' },
      { value: 'v', type: 'x' },
    ]);
    assert.equal(stripPluginHintTags('plain'), 'plain');
    assert.equal(stripPluginHintTags('a\n<ami-hint type="x"></ami-hint>\n\nb'), 'a\nb');
  });

  it('parsePluginIdentifier', () => {
    assert.equal(parsePluginIdentifier('@m'), null);
    assert.equal(parsePluginIdentifier('p@'), null);
    assert.equal(parsePluginIdentifier(' @m'), null);
    assert.deepEqual(parsePluginIdentifier('p@m'), { pluginName: 'p', marketplaceName: 'm' });
  });

  it('evaluatePluginHint + formatPluginHintNote', () => {
    assert.equal(evaluatePluginHint({ type: 'x', value: 'p@m' }), null);
    assert.equal(evaluatePluginHint({ type: 'plugin', value: 'bad' }), null);
    assert.equal(evaluatePluginHint({ type: 'plugin', value: 'p@m' }, { officialMarketplaces: new Set(['o']) }), null);
    assert.equal(evaluatePluginHint({ type: 'plugin', value: 'p@m' }, { installedPlugins: new Set(['p@m']) }), null);
    const seen = new Set<string>();
    const rec = evaluatePluginHint({ type: 'plugin', value: 'p@m' }, { seen, officialMarketplaces: new Set(['m']) });
    assert.deepEqual(rec, { pluginName: 'p', marketplaceName: 'm', sourceCommand: '' });
    assert.equal(evaluatePluginHint({ type: 'plugin', value: 'p@m' }, { seen }), null);
    assert.equal(evaluatePluginHint({ type: 'plugin', value: 'p@m', sourceCommand: 'c' })!.sourceCommand, 'c');
    assert.equal(formatPluginHintNote(rec!), 'suggested plugin: p from m');
    assert.equal(
      formatPluginHintNote({ ...rec!, sourceCommand: 'c', pluginDescription: 'd' }),
      "the 'c' command suggests installing p from m — d",
    );
  });
});
