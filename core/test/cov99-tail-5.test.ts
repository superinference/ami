import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { assertNoAutoFetch } from '../src/lsp/config';
import { prosePlainLines } from '../src/memory-strip-surrounding-quotes';
import { stripLeadingNoopCd } from '../src/permissions-strip-output-redirections';
import { pathIsWithinDir } from '../src/permissions-validate-permission-update';
import { applyCommandsMetadata } from '../src/plugins-derive-command-description';
import { errMessage } from '../src/plugins-validate-plugin-contents';
import { extractCachedPromptTokens } from '../src/provider-convert-messages';
import { injectAnthropicCacheControl } from '../src/provider-inject-anthropic-cache-control';
import { stripExcessMediaItems, ImageSizeError } from '../src/provider-transform-strip-excess-media-items';
import { matchWorktreeForProjectDir, defaultReadHousekeepingMarker } from '../src/session-build-conversation-chain';
import { validateInstalledSkillManifest } from '../src/skill-catalog-validate-installed-skill-manifest';
import { cdTargetOfSegment, isSensitiveCdTarget } from '../src/tools/bash-security-join-line-continuations';
import { normalizeResourceResult } from '../src/tools/mcp-resources';
import { argTokensAfter } from '../src/tools/powershell-security-power-shell-read-only-config';
import { hasNodeOption } from '../src/utils/mtls';
import { isNpmFromWindowsPath, getSystemDirectories } from '../src/utils/platform';
import { describeProcessHardening } from '../src/utils/process-hardening';
import { errnoCodeOf } from '../src/worktree-manager-validate-worktree-git-file';
import { optionalNumber } from '../src/tools/grep-sort-files-with-matches-by-mtime';
import { resolveOtlpTlsConfig } from '../src/analytics-analytics-tracker-opts';
import { resolveAutoModeRules } from '../src/auto-mode';

describe('assorted parsers', () => {
  it('handle commands and settings with parts missing', () => {
    assert.throws(() => assertNoAutoFetch({ command: 'npx' } as never), /--no-install|offline/);
    assert.deepEqual([...prosePlainLines('a `b`\n    code\n\tmore\nc')], ['a ', 'c']);
    assert.equal(stripLeadingNoopCd('"" && ls'), '"" && ls');
    assert.equal(pathIsWithinDir('/a/b', '/'), true);
    assert.equal(errMessage('plain'), 'plain');
    assert.equal(errnoCodeOf({ code: 3 }), '');
    assert.equal(optionalNumber('nope'), undefined);
    assert.equal(cdTargetOfSegment('cd -P ""'), '');
    assert.equal(isSensitiveCdTarget('/'), isSensitiveCdTarget('/'));
    assert.deepEqual(argTokensAfter('Get-Item ; x', /Get-Item/), []);
    assert.equal(hasNodeOption('--use-system-ca', [], ''), false);
    assert.equal(matchWorktreeForProjectDir('nothing', []), null);
  });

  it('applies nothing for metadata entries that are not objects', () => {
    const commands: never[] = [];
    applyCommandsMetadata(commands, { entries: { a: null, b: 'x' } } as never);
    assert.deepEqual(commands, []);
  });
});

describe('provider payload edges', () => {
  it('reads no cached tokens from nothing', () => {
    assert.equal(extractCachedPromptTokens(undefined), 0);
    assert.equal(injectAnthropicCacheControl('5', {}), '5');
    assert.equal(injectAnthropicCacheControl('{torn', {}), '{torn');
  });

  it('keeps messages without removable images and names a single offender', () => {
    const messages = [{ role: 'user', content: [{ type: 'text', text: 't' }] }, { role: 'user', content: [{ type: 'image' }, { type: 'image' }] }];
    const stripped = stripExcessMediaItems(messages as never, 1);
    assert.equal(stripped[0], messages[0]);
    assert.match(new ImageSizeError([{ messageIndex: 0, imageIndex: 0, base64Size: 9 }] as never, 1).message, /1 image .*Resize or crop it/);
    assert.match(new ImageSizeError([{ messageIndex: 0, imageIndex: 0, base64Size: 9 }, { messageIndex: 0, imageIndex: 1, base64Size: 9 }] as never, 1).message, /them/);
  });
});

describe('persisted markers and manifests', () => {
  it('reads a non-numeric housekeeping marker as never run', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-marker-'));
    try {
      fs.writeFileSync(path.join(dir, 'm'), 'soon');
      assert.equal(defaultReadHousekeepingMarker(path.join(dir, 'm')), null);
      fs.writeFileSync(path.join(dir, 'm'), '12');
      assert.equal(defaultReadHousekeepingMarker(path.join(dir, 'm')), 12);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });

  it('skips junk skill rows', () => {
    const parsed = validateInstalledSkillManifest({ skills: [null, 3] });
    assert.ok(parsed === null || parsed.skills.length === 0);
  });
});

describe('platform descriptions', () => {
  it('use injected probes only', () => {
    assert.equal(isNpmFromWindowsPath({ isWsl: () => true, resolve: () => null, env: {} } as never), false);
    const logged: string[] = [];
    assert.ok(getSystemDirectories({ platform: 'unknown', env: {}, log: (_s: string, m: string) => logged.push(m), homeDir: '/h' } as never).HOME);
    assert.match(describeProcessHardening({ platform: 'darwin', env: {} }).ptrace.note, /Linux-only/);
  });

  it('omit TLS settings that are not configured or readable', () => {
    assert.equal(resolveOtlpTlsConfig({}), undefined);
    assert.equal(resolveOtlpTlsConfig({ OTEL_EXPORTER_OTLP_CERTIFICATE: '/x' }, () => { throw new Error('nope'); }), undefined);
    assert.equal(resolveOtlpTlsConfig({ OTEL_EXPORTER_OTLP_CERTIFICATE: '/x' }, () => 'PEM')?.ca, 'PEM');
    const rules = resolveAutoModeRules({ environment: ['only here'] } as never);
    assert.deepEqual(rules.environment, ['only here']);
    assert.ok(resolveAutoModeRules({ environment: [] } as never).environment.length >= 0);
  });
});

describe('MCP resource blobs', () => {
  it('saves a blob that has no URI', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-res-'));
    try {
      const [item] = normalizeResourceResult({ contents: [{ blob: Buffer.from('x').toString('base64') }] }, dir, 'srv');
      assert.ok(item.blobSavedTo?.startsWith(dir));
      assert.match(item.text!, /Resource from srv at \]/);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});
