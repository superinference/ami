import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { estimateBraceExpansions } from '../src/brace-expansion';
import { backupTimestamp } from '../src/config-resolve-tool-output-max-chars';
import { getSSLErrorHint } from '../src/error-classifier-friendly-error-message';
import { resolvePluginId, formatHookDenyReason } from '../src/hooks-validate-hook-decision-output';
import { createPromptLineScanner } from '../src/hooks-create-prompt-line-scanner';
import { stopHookDisplayFromConfig, firstHookJsonLine } from '../src/hooks-with-frontmatter-hook-plugin-root';
import { getModelMaxOutputTokens } from '../src/model-capabilities';
import { classifyDiscoveryDiagnostic, connectivityProbeTarget } from '../src/model-registry-detect-provider';
import { normalizeAlias, rankClosestMatches } from '../src/model-registry-model-env-toggles';
import { collectToolInputText } from '../src/permissions-permission-prompt-result';
import { safeCompileRegex, isSafeRegex } from '../src/safe-regex';
import { parseCompactBoundaryLine } from '../src/session-session';
import { wordAlignedCommonPrefix } from '../src/tools/command-prefix';
import { detectCompoundCdGit } from '../src/tools/bash-build-bash-input-schema';
import { unescapeXml } from '../src/xml-escape';
import { agentDisplayName, formatTaskStatus } from '../src/tools/task-list';
import { extensionForMimeType, isBinaryContentType } from '../src/tools/web-fetch-http-status-text';
import { get256Color } from '../src/utils/ansi-parse';
import { takeFsInbox, inboxFilePath } from '../src/tools/mailbox-fs';

describe('small text parsers', () => {
  it('counts brace expansions with stray closers', () => {
    assert.equal(estimateBraceExpansions('}a{b,c}'), 2);
    assert.equal(backupTimestamp('config.json'), null);
    assert.equal(unescapeXml('&#1114112; &#x41; &amp;'), '&#1114112; A &');
    assert.equal(detectCompoundCdGit('cd x && sudo   '), null);
    assert.equal(wordAlignedCommonPrefix(['git status', 'git log']), 'git');
    assert.equal(wordAlignedCommonPrefix(['git status', 'npm test']), 'git');
  });

  it('gives TLS hints for revoked certificates and unknown input', () => {
    assert.match(getSSLErrorHint('CERT_REVOKED'), /revoked/);
    assert.match(getSSLErrorHint(undefined as never), /^SSL\/TLS certificate error/);
  });

  it('keeps hook identifiers and reasons sensible', () => {
    assert.equal(resolvePluginId('  '), undefined);
    assert.equal(resolvePluginId('/'), undefined);
    assert.equal(formatHookDenyReason('postToolUse'), 'PostToolUse hook blocked the result');
    assert.deepEqual(Object.keys(stopHookDisplayFromConfig({ type: 'agent', prompt: 'p' } as never)), ['promptText']);
    assert.deepEqual(firstHookJsonLine('{"a":1} trailing\n{"b":2}'), { b: 2 });
    assert.equal(firstHookJsonLine(''), undefined);
  });

  it('waits for a complete line before looking for a prompt request', () => {
    const seen: unknown[] = [];
    const scanner = createPromptLineScanner((request) => seen.push(request));
    scanner.feed('\n\n');
    scanner.feed('{"prompt":"p","message":"m","options":[{"key":"a","label":"A"}]}');
    assert.equal(seen.length, 0);
    scanner.feed('\n');
    assert.equal(seen.length, 1);
  });
});

describe('model and provider helpers', () => {
  it('tolerate missing values', () => {
    assert.ok(getModelMaxOutputTokens(undefined as never));
    assert.equal(classifyDiscoveryDiagnostic(null), 'none');
    assert.equal(normalizeAlias(7 as never), '');
    assert.deepEqual(rankClosestMatches(['abcd', 'ab', 'Abc'], 'abc'), ['Abc', 'ab', 'abcd']);
    assert.equal(connectivityProbeTarget('anthropic', {} as never)?.url.startsWith('https://api.anthropic.com/v1'), true);
    assert.equal(connectivityProbeTarget('anthropic', {} as never)?.headers['x-api-key'], undefined);
    assert.equal(collectToolInputText(null), '');
    assert.equal(collectToolInputText(3), '');
  });
});

describe('records and display', () => {
  it('rejects non-object compaction lines', () => {
    for (const line of ['nope', '5', '[1]', '{}']) assert.equal(parseCompactBoundaryLine(line), null);
  });

  it('labels tasks and content types', () => {
    assert.equal(agentDisplayName({ command: '', description: '' }), '');
    assert.match(formatTaskStatus({ status: 'pending', exitCode: null } as never), /pending/);
    assert.equal(extensionForMimeType(' ;charset=x'), 'bin');
    assert.equal(typeof isBinaryContentType(';'), 'boolean');
    assert.deepEqual(get256Color(15), { r: 255, g: 255, b: 255 });
    assert.deepEqual(get256Color(1.5), get256Color(999));
  });

  it('refuses nested repetition and accepts a plain optional group', () => {
    assert.equal(String(safeCompileRegex('((ab)c)')), '/((ab)c)/');
    assert.equal(isSafeRegex('((a+)b)+'), false);
  });

  it('takes nothing from an inbox with no records', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-inbox-'));
    try {
      const loc = { teamsRoot: dir, teamName: 'a' };
      assert.deepEqual(takeFsInbox(loc, 'w', new Set()), []);
      fs.mkdirSync(path.dirname(inboxFilePath(loc, 'w')), { recursive: true });
      fs.writeFileSync(inboxFilePath(loc, 'w'), '\n');
      assert.deepEqual(takeFsInbox(loc, 'w', new Set()), []);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});
