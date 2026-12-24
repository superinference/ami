import { afterEach, before, describe, it, mock } from 'node:test';
import assert from 'node:assert/strict';
import { computeLineDiff } from '../src/line-diff';
import {
  FAULT_INJECTION_ENV,
  consumeFault,
  maybeThrowFault,
  resetFaultInjection,
} from '../src/fault-injection';
import { catalogSessionMatchesApiFamily, resolveCatalogWirePlan } from '../src/catalog-wire-plan';
import { catalogFactFromRow } from '../src/catalog-fact-from-row';
import { mergeInstalledModelFacts } from '../src/model-facts';
import { ArchiveSafetyError, extractZip, isArchivePathSafe } from '../src/archive-safety';
import { backupTimestamp, findMostRecentConfigBackup, listConfigBackups } from '../src/config-resolve-tool-output-max-chars';
import { clearCACertsCache, getCACertificates } from '../src/ca-certs';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import { findCredentials, redactCredentials } from '../src/credential-guard';
import { validateBoundedIntEnvVar } from '../src/config-validate-bounded-int-env-var';
import { fieldSpecificConfigTip } from '../src/config-config-diagnostic';
import { collectConfigDiagnostics, loadConfigFileChecked } from '../src/config-load-file-checked';
import { fsHooks } from '../src/config-fs-hooks';
import { mapCatalogReasoningEffort } from '../src/catalog-fact-from-row';
import { validateProjectConfigValues } from '../src/config-validate-project-config-values';
import { _resetPricingCache, estimateUsageCost } from '../src/cost-tracker';
import { extractConversationMeta } from '../src/conversation-summary';
import { postOtlpPayload } from '../src/analytics-analytics-tracker-opts';
import { AnalyticsTracker } from '../src/analytics';
import { formatCronSchedule } from '../src/cron-scheduler';
import { localTimeZoneLabel, validateCronField } from '../src/cron-match-field';
import { isGitInvocationReadOnly } from '../src/git-invocation';
import { hasProjectFormatterConfig } from '../src/formatter';
import { collectReadFileStatesFromTranscript } from '../src/file-cache-seed';
import { FileCache } from '../src/file-cache';
import { captureApiRequest, getLastApiRequests, MAX_CACHED_API_REQUESTS, resetApiRequestCache } from '../src/logger-capture-api-request';
import { getSessionEffort, restoreAttributionStore } from '../src/tools/attribution-store';
import { normalizeAttributionPath } from '../src/tools/attribution-store-compute-agent-char-contribution';
import { dedicatedToolAdvisory } from '../src/tools/bash-advice';
import * as http from 'node:http';
import { runHttpHookForManager, type HookManagerEngineHttpRunHost } from '../src/hooks-hook-manager-engine-http-run';
import { LspHealthMonitor } from '../src/lsp/health-monitor';
import { unwrapWrapperChain } from '../src/tools/command-prefix';
import { coerceValue, setValueByPath } from '../src/tools/config-tool-generate-model-section';
import { maybeBuildShellImageOutput } from '../src/tools/bash-format-output';
import { endConversationTool, resetEndedConversations } from '../src/tools/end-conversation';
import { bareGitRepoDenyPaths } from '../src/tools/docker-sandbox-docker-sandbox-config';
import { FILE_HISTORY_MAX_SNAPSHOTS, trackFileHistory } from '../src/tools/file-history';
import { projectStateDir } from '../src/reference-journal';
import { formatUri } from '../src/tools/lsp-operations';
import { builtinHandoffClassifier } from '../src/tools/handoff-review';
import { listDirTool } from '../src/tools/list-dir';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

describe('computeLineDiff — LCS row carries the left neighbour', () => {
  it('counts a shifted line as one delete plus one add', () => {
    // After trimming nothing, the DP hits a cell where curr[j-1] > prev[j].
    assert.deepEqual(computeLineDiff('x\ny', 'y\nz'), { linesAdded: 1, linesRemoved: 1 });
  });
});

describe('maybeThrowFault — errorType in the diagnostic', () => {
  const saved = process.env[FAULT_INJECTION_ENV];
  afterEach(() => {
    if (saved === undefined) delete process.env[FAULT_INJECTION_ENV];
    else process.env[FAULT_INJECTION_ENV] = saved;
    resetFaultInjection();
  });

  it('throws an error carrying the label of a queued fault', () => {
    process.env[FAULT_INJECTION_ENV] = 'probe-target:transient:503:2';
    resetFaultInjection();
    const live = consumeFault('probe-target');
    assert.ok(live);
    live.errorType = 'overloaded_error';
    assert.throws(() => maybeThrowFault('probe-target'), /HTTP 503: \[injected transient fault\] overloaded_error probe-target/);
    assert.equal(consumeFault('probe-target'), null);
  });
});

describe('catalog wire plan — url arms', () => {
  before(() => {
    installBakedCatalogForCoreTests();
    mergeInstalledModelFacts({
      'al-cov-openai-fixture': catalogFactFromRow({ mode: 'chat', litellm_provider: 'deepseek', max_input_tokens: 64_000 }),
    });
  });

  it('an unknown session with no url and no family match is incompatible', () => {
    assert.equal(catalogSessionMatchesApiFamily('zzcat', 'zzcfg'), false);
    assert.equal(catalogSessionMatchesApiFamily('zzcat', 'zzcfg', '   '), false);
    assert.equal(catalogSessionMatchesApiFamily('zzcat', 'zzcfg', 'https://api.deepseek.com/v1'), false);
  });

  it('a base url naming the session provider (not the row maker) is checked too', () => {
    const plan = resolveCatalogWirePlan('al-cov-openai-fixture', {
      configuredProvider: 'groq',
      baseUrl: 'https://api.groq.com/openai/v1',
    });
    assert.ok(plan);
    assert.notEqual(plan.sdkKind, 'native');
  });

  it('native provider with an unrecognised base url is not native', () => {
    const plan = resolveCatalogWirePlan('al-cov-openai-fixture', {
      configuredProvider: 'deepseek',
      baseUrl: 'https://llm.internal.invalid/v1',
    });
    assert.ok(plan);
    assert.notEqual(plan.sdkKind, 'native');
  });

  it('native provider whose base url names the session provider stays native', () => {
    const plan = resolveCatalogWirePlan('al-cov-openai-fixture', {
      configuredProvider: 'deepseek',
      baseUrl: 'https://api.deepseek.com/v1',
    });
    assert.ok(plan);
    assert.equal(plan.sdkKind, 'native');
  });
});

// ---------------------------------------------------------------------------
// archive-safety: hand-built malformed archives
// ---------------------------------------------------------------------------

function eocd(entryCount: number, cdOffset: number): Buffer {
  const b = Buffer.alloc(22);
  b.writeUInt32LE(0x06054b50, 0);
  b.writeUInt16LE(entryCount, 8);
  b.writeUInt16LE(entryCount, 10);
  b.writeUInt32LE(cdOffset >>> 0, 16);
  return b;
}

function centralEntry(name: string, localHeaderOffset: number, hostOs = 3): Buffer {
  const nameBuf = Buffer.from(name, 'utf8');
  const b = Buffer.alloc(46);
  b.writeUInt32LE(0x02014b50, 0);
  b.writeUInt16LE((hostOs << 8) | 20, 4);
  b.writeUInt16LE(nameBuf.length, 28);
  b.writeUInt32LE(localHeaderOffset >>> 0, 42);
  return Buffer.concat([b, nameBuf]);
}

describe('extractZip — malformed structures', () => {
  it('rejects a buffer with no end-of-central-directory record', () => {
    assert.throws(() => extractZip(new Uint8Array(64)), ArchiveSafetyError);
  });

  it('rejects ZIP64 markers in either the entry count or the directory offset', () => {
    assert.throws(() => extractZip(eocd(0xffff, 0)), /ZIP64/);
    assert.throws(() => extractZip(eocd(1, 0xffffffff)), /ZIP64/);
  });

  it('stops reading the directory at a bad signature or past the end', () => {
    // cdOffset 0 points at the EOCD itself: not a central-directory signature.
    assert.equal(extractZip(eocd(1, 0)).fileCount, 0);
    // cdOffset past the end of the buffer.
    assert.equal(extractZip(eocd(1, 4)).fileCount, 0);
  });

  it('rejects an entry whose local header is missing or out of bounds', () => {
    const outOfBounds = centralEntry('a.txt', 10_000);
    const z1 = Buffer.concat([outOfBounds, eocd(1, 0)]);
    assert.throws(() => extractZip(z1), /Malformed local header/);
    // In bounds, but the bytes there are not a local-file signature (DOS host: no mode).
    const wrongSig = centralEntry('b.txt', 0, 0);
    const z2 = Buffer.concat([wrongSig, Buffer.alloc(40), eocd(1, 0)]);
    assert.throws(() => extractZip(z2), /Malformed local header/);
  });

  it('path safety: a relative dotted name that normalizes cleanly stays safe', () => {
    assert.equal(isArchivePathSafe('a/./b/c.txt'), true);
    assert.equal(isArchivePathSafe('a/../b'), false);
    assert.equal(isArchivePathSafe('/etc/x'), false);
  });
});

describe('config backups — names without a timestamp', () => {
  it('parses, rejects and orders backup names', () => {
    assert.equal(backupTimestamp('/x/settings.json'), null);
    assert.equal(backupTimestamp('/x/settings.json.backup-notanumber'), null);
    assert.equal(backupTimestamp('/x/settings.json.backup-42'), 42);
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-bk-'));
    try {
      const file = path.join(dir, 'settings.json');
      for (const n of ['settings.json.backup-junk', 'settings.json.backup-100', 'settings.json.backup-oops', 'other.backup-5']) {
        fs.writeFileSync(path.join(dir, n), '{}');
      }
      const list = listConfigBackups(file).map((p) => path.basename(p));
      assert.equal(list[0], 'settings.json.backup-100');
      assert.equal(list.length, 3);
      assert.equal(path.basename(findMostRecentConfigBackup(file)!), 'settings.json.backup-100');
      assert.deepEqual(listConfigBackups(path.join(dir, 'missing-dir', 'f.json')), []);
      assert.equal(findMostRecentConfigBackup(path.join(dir, 'missing-dir', 'f.json')), null);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('ca-certs — memo, deps bypass and cache clear', () => {
  it('uses the deps path, memoizes the system-store signature and clears 1 or many entries', () => {
    const deps = { rootCertificates: ['ROOT'], getSystemCACertificates: () => ['SYS'], execArgv: [] as string[] };
    assert.deepEqual(getCACertificates({ NODE_OPTIONS: '--use-system-ca' }, deps), ['ROOT', 'SYS']);
    clearCACertsCache();
    clearCACertsCache(); // empty cache: nothing logged
    const a = getCACertificates({ NODE_OPTIONS: '--use-system-ca' });
    assert.ok(Array.isArray(a));
    assert.equal(getCACertificates({ NODE_OPTIONS: '--use-system-ca' }), a);
    clearCACertsCache(); // one entry
    getCACertificates({});
    getCACertificates({ NODE_OPTIONS: '--use-system-ca' });
    clearCACertsCache(); // two entries
  });
});

describe('credential-guard — header, url and gated assignments', () => {
  it('finds header and url-userinfo spans', () => {
    const text = 'curl -H "x-api-key: opaquevalue1" https://alice:hunter22@example.invalid/x';
    const found = findCredentials(text);
    const header = found.find((f) => f.type === 'header_secret');
    assert.ok(header);
    assert.equal(text.slice(header.start, header.start + header.length), 'opaquevalue1');
    const url = found.find((f) => f.type === 'url_credentials');
    assert.ok(url);
    assert.equal(text.slice(url.start, url.start + url.length), 'alice:hunter22');
  });

  it('skips boolean flag values and low-entropy *_key placeholders', () => {
    const text = 'token=true api_key=placeholder password=x1';
    const found = findCredentials(text).filter((f) => f.type === 'generic_secret');
    assert.equal(found.length, 1);
    assert.equal(text.slice(found[0].start, found[0].start + found[0].length), 'x1');
    const red = redactCredentials(text);
    assert.match(red, /token=true/);
    assert.match(red, /api_key=placeholder/);
    assert.doesNotMatch(red, /password=x1/);
  });
});

describe('validateBoundedIntEnvVar — unnamed values', () => {
  it('labels an unnamed invalid or capped value generically', () => {
    const bad = validateBoundedIntEnvVar('', 'nope', { default: 7 });
    assert.equal(bad.status, 'invalid');
    assert.match(bad.message!, /^bounded int="nope"/);
    const big = validateBoundedIntEnvVar('', '99', { default: 7, max: 10 });
    assert.equal(big.status, 'capped');
    assert.equal(big.effective, 10);
    assert.match(big.message!, /^bounded int=99 exceeds/);
  });
});

describe('fieldSpecificConfigTip — enum-only tips for non-enum problems', () => {
  it('returns no specific tip for a type error on an enum-tipped field', () => {
    for (const f of ['permissionMode', 'defaultShell', 'diffTool']) {
      assert.equal(fieldSpecificConfigTip(f, { kind: 'type', type: 'string' }), undefined);
      assert.match(fieldSpecificConfigTip(f, { kind: 'enum', allowed: ['a'] })!, /^Valid values: "a"\./);
    }
  });
});

describe('loadConfigFileChecked — corrupt file variants', () => {
  it('reports a restore hint and no backup when the quarantine write fails', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-cfg-'));
    try {
      const file = path.join(dir, 'config.json');
      fs.writeFileSync(file, '{ not json');
      fs.writeFileSync(`${file}.backup-123`, '{}');
      const w = mock.method(fsHooks, 'writeFileSync', () => { throw new Error('disk full'); });
      try {
        const { config, diagnostic } = loadConfigFileChecked(file);
        assert.equal(config, null);
        assert.equal(diagnostic?.kind, 'parse-error');
        assert.equal(diagnostic?.backupPath, undefined);
        assert.match(diagnostic!.restoreHint!, /\.backup-123/);
        assert.equal(diagnostic?.intendedKeys, undefined);
      } finally {
        w.mock.restore();
      }
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });

  it('collects one diagnostic per distinct broken tier', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-cfg2-'));
    try {
      fs.mkdirSync(path.join(dir, '.ami'));
      fs.writeFileSync(path.join(dir, '.ami', 'config.json'), '[1]');
      fs.writeFileSync(path.join(dir, '.ami', 'config.local.json'), '[1]');
      const diags = collectConfigDiagnostics(dir).filter((d) => d.path.startsWith(dir));
      assert.equal(diags.length, 2);
      assert.deepEqual(diags.map((d) => d.kind), ['not-object', 'not-object']);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('mapCatalogReasoningEffort / policyRestrictions entries', () => {
  it('maps every catalog spelling', () => {
    assert.equal(mapCatalogReasoningEffort(' None '), 'off');
    assert.equal(mapCatalogReasoningEffort('minimal'), 'low');
    assert.equal(mapCatalogReasoningEffort('xhigh'), 'max');
    assert.equal(mapCatalogReasoningEffort('high'), 'high');
    assert.equal(mapCatalogReasoningEffort('bogus'), undefined);
    assert.equal(mapCatalogReasoningEffort(3), undefined);
  });

  it('flags null, scalar and array restriction entries', () => {
    const issues = validateProjectConfigValues({
      policyRestrictions: { a: null, b: 'x', c: [], d: { allowed: 'yes' }, e: { allowed: true } },
    } as never);
    const fields = issues.map((i) => i.field).sort();
    assert.deepEqual(fields, ['policyRestrictions.a', 'policyRestrictions.b', 'policyRestrictions.c', 'policyRestrictions.d.allowed']);
  });
});

describe('estimateUsageCost — tier steps and fallbacks', () => {
  before(() => {
    _resetPricingCache();
    mergeInstalledModelFacts({
      'al-cov-tiered-fixture': {
        inputPerMillion: 1,
        outputPerMillion: 2,
        priceTiers: [{ aboveTokens: 100, outputPerMillion: 4 }],
      },
    });
  });

  it('a tier without an input price keeps the base input price', () => {
    const u = { uncachedPromptTokens: 1_000_000, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 1_000_000 };
    assert.equal(estimateUsageCost('al-cov-tiered-fixture', u), 1 + 4);
    const small = { uncachedPromptTokens: 50, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 0 };
    assert.equal(estimateUsageCost('al-cov-tiered-fixture', small), 50 / 1_000_000);
  });

  it('an unknown model with an unknown fallback uses the generic default', () => {
    const u = { uncachedPromptTokens: 10, cachedPromptTokens: 0, cacheCreationTokens: 0, completionTokens: 10 };
    const generic = estimateUsageCost('al-cov-unknown-a', u);
    assert.equal(estimateUsageCost('al-cov-unknown-a', u, 'al-cov-unknown-b'), generic);
    assert.equal(estimateUsageCost('al-cov-unknown-a', u, 'al-cov-tiered-fixture'), 10 / 1_000_000 + 20 / 1_000_000);
  });
});

describe('extractConversationMeta — null args and content-less tool errors', () => {
  it('treats a JSON null argument payload as empty args and buckets an empty error', () => {
    const meta = extractConversationMeta([
      { role: 'assistant', content: '', tool_calls: [{ id: 'c1', type: 'function', function: { name: 'bash', arguments: 'null' } }] },
      { role: 'tool', tool_call_id: 'c1', isError: true },
    ] as never);
    assert.equal(meta.totalToolCalls, 1);
    assert.equal(meta.toolErrors, 1);
  });
});

describe('postOtlpPayload — every exit clears its timer', () => {
  it('ok, non-ok without headers, and thrown fetch', async () => {
    const ok = await postOtlpPayload('http://127.0.0.1:9/x', {}, { fetchImpl: (async () => ({ ok: true, status: 200 })) as never, dispatcher: {} });
    assert.equal(ok.ok, true);
    const bad = await postOtlpPayload('http://127.0.0.1:9/x', {}, { fetchImpl: (async () => ({ ok: false, status: 503 })) as never, headers: { a: 'b' } });
    assert.equal(bad.retryable, true);
    const thrown = await postOtlpPayload('http://127.0.0.1:9/x', {}, { fetchImpl: (async () => { throw new Error('net'); }) as never, timeoutMs: 50 });
    assert.deepEqual(thrown, { ok: false, retryable: true });
  });
});

describe('AnalyticsTracker — git cwd default and unserializable console dumps', () => {
  it('resolves the git email from the process cwd when no cwd is given', () => {
    let seenCwd = '';
    new AnalyticsTracker(undefined, {
      otlpEndpoint: 'https://c.invalid',
      env: {} as NodeJS.ProcessEnv,
      includeGitUser: true,
      gitEmailResolver: (cwd: string) => { seenCwd = cwd; return undefined; },
    });
    assert.equal(seenCwd, process.cwd());
  });

  it('skips the console dump of a payload that cannot be serialized', () => {
    const lines: string[] = [];
    const t = new AnalyticsTracker(undefined, {
      env: { OTEL_LOGS_EXPORTER: 'console' } as NodeJS.ProcessEnv,
      consoleSink: (l: string) => lines.push(l),
      redact: false,
    });
    t.log('ok-event');
    assert.equal(lines.length, 1);
    t.log('big-event', { n: 1n } as never);
    assert.equal(lines.length, 1);
  });
});

describe('cron formatting and field validation', () => {
  it('describes minute steps combined with hour steps', () => {
    assert.equal(formatCronSchedule('*/5 */1 * * *'), 'every 5 minutes, every hour');
    assert.equal(formatCronSchedule('*/5 */3 * * *'), 'every 5 minutes, every 3 hours');
    assert.match(formatCronSchedule('*/5 * * * 1-5'), /on Weekdays \(Mon to Fri\)$/);
  });

  it('rejects malformed and out-of-bounds ranges', () => {
    assert.match(validateCronField('5-x', 0, 59)!, /invalid range/);
    assert.match(validateCronField('1-99', 0, 59)!, /out of bounds/);
    assert.match(validateCronField('0-5', 1, 12)!, /out of bounds/);
    assert.equal(validateCronField('1-5', 0, 59), null);
  });

  it('falls back to "local" when the runtime reports no time zone', () => {
    const m = mock.method(Intl.DateTimeFormat.prototype, 'resolvedOptions', () => ({ timeZone: '' }) as never);
    try {
      assert.equal(localTimeZoneLabel(), 'local');
    } finally {
      m.mock.restore();
    }
  });
});

describe('isGitInvocationReadOnly — bare git and branch flags', () => {
  it('bare git (with only harmless globals) is read-only', () => {
    assert.equal(isGitInvocationReadOnly(['git']), true);
    assert.equal(isGitInvocationReadOnly(['git', '--no-pager']), true);
  });

  it('skips the value of a value flag and ignores other read flags', () => {
    assert.equal(isGitInvocationReadOnly(['git', 'branch', '--sort', 'committerdate']), true);
    assert.equal(isGitInvocationReadOnly(['git', 'branch', '--format=%(refname)', '-v']), true);
    assert.equal(isGitInvocationReadOnly(['git', 'tag', '--points-at', 'HEAD', '-n']), true);
    assert.equal(isGitInvocationReadOnly(['git', 'branch', '-v', 'newbranch']), false);
  });
});

describe('formatter project markers — unreadable package.json', () => {
  it('ignores a package.json that is not valid JSON', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-fmt-'));
    try {
      fs.writeFileSync(path.join(dir, 'package.json'), '{ broken');
      const cfg = { extensions: ['.js'], command: 'x', args: [], check: 'x', projectConfigMarkers: ['package.json#prettier'] };
      assert.equal(hasProjectFormatterConfig(cfg, path.join(dir, 'a.js')), false);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('collectReadFileStatesFromTranscript — path keys', () => {
  it('accepts a path argument and skips calls with no usable path', () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-seed-'));
    try {
      fs.writeFileSync(path.join(dir, 'f.txt'), 'hello');
      const out = collectReadFileStatesFromTranscript([
        { role: 'assistant', content: '', tool_calls: [
          { id: 'r1', type: 'function', function: { name: 'file_read', arguments: JSON.stringify({ path: 'f.txt' }) } },
          { id: 'r2', type: 'function', function: { name: 'file_read', arguments: JSON.stringify({ file_path: 7 }) } },
        ] },
        { role: 'tool', tool_call_id: 'r1', content: 'hello' },
        { role: 'tool', tool_call_id: 'r2', content: 'x' },
      ] as never, dir);
      assert.equal(out.length, 1);
      assert.equal(out[0].path ?? (out[0] as { filePath?: string }).filePath, path.join(dir, 'f.txt'));
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});

describe('FileCache — merge and verbatim reload', () => {
  it('adopts only missing or strictly newer entries from another cache', () => {
    const a = new FileCache();
    const b = new FileCache();
    a.set('/w/old.ts', 'a-old', 10);
    a.set('/w/same.ts', 'a-same', 20);
    b.set('/w/old.ts', 'b-new', 11);
    b.set('/w/same.ts', 'b-same', 20);
    b.set('/w/only-b.ts', 'b-only', 5);
    a.mergeFrom(b);
    const got = new Map(a.entries().map(([k, v]) => [k, v.content]));
    assert.equal(got.get('/w/old.ts'), 'b-new');
    assert.equal(got.get('/w/same.ts'), 'a-same');
    assert.equal(got.get('/w/only-b.ts'), 'b-only');
  });

  it('evicts the least recently used entries when the entry bound is hit', () => {
    const c = new FileCache(1_000_000, 2);
    c.set('/w/1', 'one', 1);
    c.set('/w/2', 'two', 1);
    c.set('/w/3', 'three', 1);
    assert.deepEqual(c.listPaths(), ['/w/2', '/w/3']);
    const tiny = new FileCache(4, 10);
    tiny.set('/w/a', 'aaa', 1);
    tiny.set('/w/b', 'bbb', 1);
    assert.deepEqual(tiny.listPaths(), ['/w/b']);
  });
});

describe('recent API request ring', () => {
  it('keeps the newest entries, returns copies and resets', () => {
    resetApiRequestCache();
    for (let i = 0; i < MAX_CACHED_API_REQUESTS + 2; i++) captureApiRequest({ i, note: 'plain text' });
    const got = getLastApiRequests();
    assert.equal(got.length, MAX_CACHED_API_REQUESTS);
    assert.equal(got[0].params.i, 2);
    got[0].params.i = 99;
    assert.equal(getLastApiRequests()[0].params.i, 2);
    resetApiRequestCache();
    assert.deepEqual(getLastApiRequests(), []);
  });
});

describe('attribution restore and path keys', () => {
  it('defaults every missing counter in an older snapshot to zero', () => {
    assert.equal(restoreAttributionStore('al-cov-sess', []), false);
    assert.equal(restoreAttributionStore('al-cov-sess', [{ fileStates: {} } as never]), true);
    const e = getSessionEffort('al-cov-sess');
    assert.equal(e.promptCount, 0);
    assert.equal(e.escapeCountAtLastCommit, 0);
  });

  it('falls back to the unresolved root for a not-yet-created file under a symlinked root', () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-attr-'));
    try {
      const real = path.join(base, 'real');
      fs.mkdirSync(real);
      const link = path.join(base, 'link');
      fs.symlinkSync(real, link);
      assert.equal(normalizeAttributionPath(path.join(link, 'sub', 'new.ts'), link), 'sub/new.ts');
      assert.equal(normalizeAttributionPath(link, link), '');
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });
});

describe('dedicatedToolAdvisory — in-place sed', () => {
  it('gives no read hint for sed -n combined with -i', () => {
    assert.equal(dedicatedToolAdvisory("sed -n -i 's/a/b/' f.txt"), '');
    assert.match(dedicatedToolAdvisory("sed -n '1,5p' f.txt"), /file_read/);
  });
});

describe('HTTP hook — response stream torn down mid-body', () => {
  it('reports a failure when the response errors after headers', async () => {
    const srv = http.createServer((req, res) => {
      req.resume();
      req.on('end', () => {
        res.writeHead(200, { 'Content-Length': '1000' });
        res.write('partial');
        setTimeout(() => res.socket?.destroy(), 20);
      });
    });
    await new Promise<void>((r) => srv.listen(0, '127.0.0.1', () => r()));
    const port = (srv.address() as { port: number }).port;
    const errors: string[] = [];
    try {
      const host = {
        _engineFactory: null, _providerConfig: undefined, _cwd: os.tmpdir(), _hookEnginePermissionMode: 'ask',
        _engineHookDepth: 0, _httpHookPolicy: {},
        _validateUrlSafety: (async () => ({ resolvedIP: '127.0.0.1' })) as HookManagerEngineHttpRunHost['_validateUrlSafety'],
        _proxiedHookFetch: undefined, resolveHookTranscriptPath: () => undefined,
        emitHookError: (_c: unknown, m: string) => { errors.push(m); }, emit: () => true,
      } as unknown as HookManagerEngineHttpRunHost;
      const r = await runHttpHookForManager(host, { type: 'http', url: `http://127.0.0.1:${port}/h`, onFailure: 'block' }, '{"event":"stop"}');
      assert.match(String(r), /^DENY:/);
    } finally {
      await new Promise<void>((r) => srv.close(() => r()));
    }
  });
});

describe('LspHealthMonitor — stop before start', () => {
  it('is a no-op when never started', () => {
    let cleared = 0;
    const m = new LspHealthMonitor({
      getStatus: () => ({ status: 'not-started' }) as never,
      getServers: () => [],
      scheduler: { setInterval: () => 1, clearInterval: () => { cleared++; } },
    });
    m.stop();
    assert.equal(cleared, 0);
    m.start();
    m.stop();
    assert.equal(cleared, 1);
  });
});

describe('unwrapWrapperChain — env flags', () => {
  it('skips the safe env flags and the --unset= form', () => {
    assert.deepEqual(unwrapWrapperChain('env -i FOO=1 git status'), { wrappers: ['env'], inner: 'git status' });
    assert.deepEqual(unwrapWrapperChain('env --unset=FOO -0 git log'), { wrappers: ['env'], inner: 'git log' });
    assert.equal(unwrapWrapperChain('env -S "git status"'), null);
  });
});

describe('config tool value helpers', () => {
  it('coerces a "false" string and replaces non-object parents', () => {
    assert.deepEqual(coerceValue('boolean', ' FALSE '), { value: false });
    const cfg: Record<string, unknown> = { a: 'scalar', b: [1], c: { keep: 1 } };
    setValueByPath(cfg, ['a', 'x'], 1);
    setValueByPath(cfg, ['b', 'y'], 2);
    setValueByPath(cfg, ['c', 'z'], 3);
    assert.deepEqual(cfg, { a: { x: 1 }, b: { y: 2 }, c: { keep: 1, z: 3 } });
  });
});

describe('maybeBuildShellImageOutput — empty decode', () => {
  it('returns null for a payload that decodes to no bytes', async () => {
    assert.equal(await maybeBuildShellImageOutput('data:image/png;base64,===='), null);
    assert.equal(await maybeBuildShellImageOutput('plain text'), null);
  });
});

describe('end_conversation status line with a summary', () => {
  it('appends the summary to the terminal status line', async () => {
    resetEndedConversations();
    const seen: string[] = [];
    await endConversationTool.execute({ reason: 'done', summary: 'handoff' }, {
      cwd: os.tmpdir(), abortSignal: new AbortController().signal, onStatus: (d: string) => seen.push(d),
    } as never);
    assert.equal(seen.length, 1);
    assert.match(seen[0], /Ending conversation \(done\) — handoff/);
    resetEndedConversations();
  });
});

describe('bareGitRepoDenyPaths — empty cwd', () => {
  it('treats an empty cwd as the process cwd', () => {
    assert.deepEqual(bareGitRepoDenyPaths(''), bareGitRepoDenyPaths(process.cwd()));
  });
});

describe('trackFileHistory — failure tolerance', () => {
  const saved = process.env.SUPERINFERENCE_DATA_DIR;
  afterEach(() => {
    if (saved === undefined) delete process.env.SUPERINFERENCE_DATA_DIR;
    else process.env.SUPERINFERENCE_DATA_DIR = saved;
  });

  it('keeps going when an old snapshot cannot be removed, and swallows an unusable state dir', async () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-hist-'));
    try {
      process.env.SUPERINFERENCE_DATA_DIR = path.join(base, 'data');
      const cwd = path.join(base, 'proj');
      fs.mkdirSync(cwd);
      const dir = projectStateDir(cwd, 'file-history');
      fs.mkdirSync(dir, { recursive: true });
      // The oldest "snapshot" is a directory, so unlinking it fails.
      fs.mkdirSync(path.join(dir, 'a.txt.0000000000001.bak'));
      for (let i = 2; i <= FILE_HISTORY_MAX_SNAPSHOTS; i++) {
        fs.writeFileSync(path.join(dir, `a.txt.${String(i).padStart(13, '0')}.bak`), 'x');
      }
      await trackFileHistory(path.join(cwd, 'a.txt'), 'orig', cwd);
      assert.ok(fs.existsSync(path.join(dir, 'a.txt.0000000000001.bak')));
      assert.equal(fs.readdirSync(dir).length, FILE_HISTORY_MAX_SNAPSHOTS + 1);

      const blocker = path.join(base, 'blocker');
      fs.writeFileSync(blocker, 'not a dir');
      process.env.SUPERINFERENCE_DATA_DIR = blocker;
      await assert.doesNotReject(trackFileHistory(path.join(cwd, 'a.txt'), 'orig', cwd));
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });
});

describe('formatUri — missing uri', () => {
  it('renders a placeholder for an absent uri', () => {
    assert.equal(formatUri(undefined), '<unknown location>');
    assert.equal(formatUri(''), '<unknown location>');
  });
});

describe('builtinHandoffClassifier — variable-target rm', () => {
  it('flags an rm whose target is an unexpanded variable (string classification only, never run)', async () => {
    const r = await builtinHandoffClassifier('/nonexistent/al-cov-proj')([{ tool: 'bash', command: 'rm -rf ${X}' }]);
    assert.equal(r.flagged, true);
    assert.match(r.reason!, /^dangerous rm:/);
  });
});

describe('list_dir — unreadable dirs and external read roots', () => {
  it('reports a readdir failure and filters ignored names outside cwd', async () => {
    const base = fs.mkdtempSync(path.join(os.tmpdir(), 'al-cov-ls-'));
    try {
      const cwd = path.join(base, 'proj');
      const ext = path.join(base, 'ext');
      fs.mkdirSync(cwd);
      fs.mkdirSync(ext);
      fs.writeFileSync(path.join(ext, 'secret.key'), 'x');
      fs.writeFileSync(path.join(ext, 'ok.txt'), 'x');
      const ctx = { cwd, abortSignal: new AbortController().signal, allowedReadRoots: [ext], readIgnorePatterns: ['*.key'] } as never;
      const r = await listDirTool.execute({ path: ext }, ctx);
      assert.equal(r.isError, undefined);
      assert.match(r.output, /ok\.txt/);
      assert.doesNotMatch(r.output, /secret\.key/);

      if (typeof process.getuid === 'function' && process.getuid() !== 0) {
        const locked = path.join(cwd, 'locked');
        fs.mkdirSync(locked);
        fs.chmodSync(locked, 0o000);
        try {
          const e = await listDirTool.execute({ path: 'locked' }, { cwd, abortSignal: new AbortController().signal } as never);
          assert.equal(e.isError, true);
          assert.match(e.output, /^Error reading directory:/);
        } finally {
          fs.chmodSync(locked, 0o755);
        }
      }
    } finally {
      fs.rmSync(base, { recursive: true, force: true });
    }
  });
});
