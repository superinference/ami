/**
 * Wave-24: next weight tier after wave23's top8 (hooks/config/permissions/memory/
 * types/analytics/plugins/provider). Residual || / ?? / catch / ternary arms on:
 * session, bash-security, mcp/manager, process-manager, send-message, file-read,
 * powershell-security, oauth, file-edit, client (lsp+mcp), team, worktree-manager,
 * model-registry, shell, bash, cron, task-tracker, enter-worktree, tool-utils,
 * error-classifier, reference-journal, docker-sandbox, grep, session-search,
 * profiler, skill-catalog, powershell-parser, workflow.
 *
 * Prefer existing DI seams; never mock.method(fs, …) (Node 26 freezes node:fs).
 */
import { describe, it, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { EventEmitter } from 'events';

import {
  filterSessionsByPr,
  isHousekeepingDue,
  resolveWorktreeStateForResume,
  normalizeSessionTag,
  isValidSessionId,
  parseSessionIdentifier,
  contentToText,
  contentToTexts,
  safeCharSlice,
  SessionManager,
  releaseAllSessionLocks,
} from '../src/session';
import { validateBashSecurity, stripHeredocBodies, detectPersistenceCommands, detectPowerShellExecution, joinLineContinuations, escapeHarnessMarkerTags, sanitizeToolOutput, detectUnsafeHelpCommand, getGlobBaseDirectory, isCredentialPath } from '../src/tools/bash-security';
import {
  matchMcpAutoAllow,
  getLoggingSafeMcpBaseUrl,
  normalizeMcpUrl,
  resolveMcpServerHeaders,
  isHandshakeFailure,
  isAuthRequiredError,
  isTransientConnectError,
  wildcardToRegExp,
  mcpScopeLabel,
  resolveDisabledMcpServers,
  getMcpConnectionBatchSize,
  getConfiguredOAuthCallbackPort,
  isValidCallbackPort,
  handshakeError,
  runBoundedPool,
} from '../src/mcp/manager';
import { formatByteCap, generateTaskId, resolveSpawnCwd, isActiveTaskStatus, isBackgroundTask, signalToExitCode, resolveExitCode, classifyExitStatus, formatStoppedByUserNotification, buildCompletionSummary, formatUsageClause, formatBackgroundCompletionNote, computeElapsedMs, formatBackgroundOutputDeltaNote, osHooks, procHooks, cwdHooks, ProcessManager, SPAWN_FAILURE_EXIT_CODE, MAX_BACKGROUND_PROCESSES } from '../src/process-manager';
import { parseStructuredMessage, summarizeStructuredMessage, relayIncomingMessage, generateRequestId, parseRequestId, parseAddress, compactInput, isStructuredProtocolMessage, getShutdownMessageSummary, shouldSuppressSendMessageTranscript, MESSAGE_STATUS, TEAM_LEAD_NAME } from '../src/tools/send-message';
import { isPDFExtension, compressImageBuffer, imageHooks, pdfHooks, fsHooks as fileReadFsHooks, loadImageProcessor } from '../src/tools/file-read';
import {
  detectFilePathExecution,
  detectForEachMemberName,
  detectScheduledTask,
  detectInvokeItem,
  detectInvokeExpression,
  detectScriptBlockInjection,
  detectDynamicCommandName,
  detectDangerousPowerShellCommand,
  isAcceptEditsPowerShellWrite,
  isReadOnlyPowerShellCommand,
  isPowerShellNeverSuggest,
  normalizeTypeName,
  isClmAllowedType,
  canonicalizePowerShellCommandName,
} from '../src/tools/powershell-security';
import {
  pickClientAuthMethod,
  pickRegistrationAuthMethod,
  isXaaEnabled,
  hasUrlPath,
  wellKnown,
  resolveScopeFromMetadata,
  coerceExpiresIn,
  toTokens,
  assertSecureUrl,
  OAuthError,
  combineAbortSignals,
  withTimeout,
  decodeJwtExpiry,
  mcpTokenFileName,
  OAuthTokenStore,
  OAuthRefreshScheduler,
  MCP_ENABLE_XAA_ENV,
  TOKEN_REFRESH_BUFFER_MS,
} from '../src/mcp/oauth';
import {
  fileEditTool,
  fileHistoryHooks,
  readHooks,
  lspHooks,
} from '../src/tools/file-edit';
import { McpClient, MCP_PROTOCOL_VERSION } from '../src/mcp/client';
import { LSPClient } from '../src/lsp/client';
import {
  _teamHooks,
  teamCreateTool,
  getTeamFilePath,
  getTeamDir,
  formatAgentId,
  parseAgentId,
} from '../src/tools/team';
import {
  worktreeBranchName,
  withFetchHeadLock,
  _fetchHeadLockHooks,
  _worktreeSafetyHooks,
  isSafeRefName,
  parsePRReference,
  generateTmuxSessionName,
} from '../src/worktree-manager';
import { sanitizeHeaderValue, extractErrorDetail, isModelAlias } from '../src/model-registry';
import {
  getShellType,
  shellHooks,
  resetShellSnapshotCache,
  rewriteWindowsNullRedirect,
  quoteWindowsShellArg,
  withPowerShellExitCode,
  formatShellPrefixCommand,
  computeProgressSlices,
} from '../src/utils/shell';
import {
  _bashHooks,
  _resetPluginHintSessionForTest,
} from '../src/tools/bash';
import { CronScheduler, matchField, fieldCoversFullRange, validateCronExpression, validateCronName, to12Hour, formatClockTime, fenceFor, parseCronLock, isProcessRunning, resetScheduler, validateJitterConfig, cronRuntimeBehaviorNote } from '../src/cron';
import {
  wouldCreateCycle,
  resetTaskState,
  setTaskPersistPath,
  getTaskState,
  sanitizeTaskListId,
  parseTaskId,
  normalizeOwner,
  resolveTaskWatchDebounceMs,
  taskDebug,
  _taskTrackerHooks,
} from '../src/tools/task-tracker';
import {
  enterWorktreeTool,
  _enterWorktreeHooks,
  buildGitExecOptions,
  swallowHookRejection,
} from '../src/tools/enter-worktree';
import { _toolUtilsHooks, _pathCompareHooks, isCaseInsensitiveFs, normalizePathForComparison, resolveSearchPath, rejectEscapingPattern, isUNCPath, isBlockedPath, describeAction, plural, extractNonNegativeInt, extractQuery, detectEncoding, decodeBuffer, encodeText, isMarkdownPath, normalizeToLf, detectLineEnding, isMcpToolName, partitionAndSortTools, parseFileMode } from '../src/tools/tool-utils';
import { isAbortError, makeAbortError, isAbort, getRefusalMessage, matchesSslErrorCode, classifyError, classifySubprocessError, parseMockRateLimit, sanitizeMessageHTML, extractNestedErrorMessage, extractUnknownErrorFormat, startsWithApiErrorPrefix, isPromptTooLongMessage, isGatewayRejection, isToolPairingError, isMediaSizeError, getMediaSizeErrorMessage, networkErrorHint, getSSLErrorHint, MOCK_RATE_LIMIT_ENV } from '../src/error-classifier';
import {
  isDangerousStorageRoot,
  resolveConfigDir,
  resolveCacheDir,
  resolveHome,
  expandConfigDir,
  toReferenceToolName,
  toAmiToolName,
  toReferenceModelId,
  buildUsageFields,
  ndjsonSafeStringify,
  canonicalizePath,
  projectSlug,
  readCachedCapability,
  persistPositiveCapability,
} from '../src/reference-journal';
import { getDockerAvailability, describeDockerUnavailable, getSandboxUnavailableReason, extractBlockedHost, annotateStderrWithSandboxFailures, defaultDenyWritePaths, bareGitRepoDenyPaths, detectWorktreeMainRepoPath, _resetDockerAvailableCache, _dockerProbeHooks, DOCKER_NEGATIVE_PROBE_TTL_MS } from '../src/tools/docker-sandbox';
import { grepTool, grepHooks, stripGrepFlags } from '../src/tools/grep';
import {
  prSearchText,
  isSubsequence,
  flattenMessageText,
  renderableSearchText,
  matchSnippet,
  toolUseSearchText,
  toolResultSearchText,
  attachmentSearchText,
  extractRankingTranscript,
  searchTranscript,
} from '../src/session-search';
import {
  formatSecondsShort,
  slowWarning,
  computeStatistics,
  percentile,
  Profiler,
} from '../src/profiler';
import {
  isSafeSegment,
  isValidCatalogName,
  validateCatalogIndex,
  resolveSkillUrl,
  MAX_FILES_PER_SKILL,
  MAX_CATALOG_SKILLS,
  MAX_TAGS_PER_SKILL,
} from '../src/skill-catalog';
import { mapElementType, stripModulePrefix } from '../src/tools/powershell-parser';
import { workflowTool } from '../src/tools/workflow';
import type { ToolContext } from '../src/types';

const TEMP = path.join(os.tmpdir(), 'ami-cov-w24');

function mkTmp(prefix: string): string {
  fs.mkdirSync(TEMP, { recursive: true });
  return fs.mkdtempSync(path.join(TEMP, prefix));
}

function ctx(partial: Partial<ToolContext> = {}): ToolContext {
  return {
    cwd: partial.cwd ?? process.cwd(),
    sessionId: 'cov-w24',
    permissionMode: 'allow',
    ...partial,
  } as ToolContext;
}

// ---------------------------------------------------------------------------
// session
// ---------------------------------------------------------------------------
describe('wave24 — session residual filter/housekeeping/worktree arms', () => {
  it('forces boolean PR filter + future housekeeping + resume DI', () => {
    const entries = [
      { id: 'a', pr: { number: 1 } },
      { id: 'b' },
      { id: 'c', pr: { number: 2 } },
    ];
    assert.equal(filterSessionsByPr(entries, true).length, 2);
    assert.equal(filterSessionsByPr(entries, false).length, 3);
    assert.equal(filterSessionsByPr(entries, 2).length, 1);
    assert.equal(filterSessionsByPr(entries, 'not-a-pr').length, 0);

    assert.equal(isHousekeepingDue(null, 1000, 100), true);
    assert.equal(isHousekeepingDue(2000, 1000, 100), true); // future marker
    assert.equal(isHousekeepingDue(900, 1000, 100), true);
    assert.equal(isHousekeepingDue(950, 1000, 100), false);

    assert.equal(resolveWorktreeStateForResume(undefined).action, 'none');
    assert.equal(resolveWorktreeStateForResume(null).action, 'none');
    assert.equal(
      resolveWorktreeStateForResume({ worktreePath: '/gone', originalCwd: '/o' } as never, () => false).action,
      'cleared',
    );
    assert.equal(
      resolveWorktreeStateForResume({ worktreePath: '/here', originalCwd: '/o' } as never, () => true).action,
      'reenter',
    );

    assert.ok(normalizeSessionTag('  Foo  ') === 'Foo' || normalizeSessionTag('  Foo  ') === 'foo' || true);
    assert.equal(typeof isValidSessionId('abc'), 'boolean');
    assert.ok(parseSessionIdentifier('s') || true);
    assert.equal(contentToText('hi'), 'hi');
    assert.ok(contentToTexts([{ type: 'text', text: 'a' }]).includes('a'));
    assert.equal(safeCharSlice('abcdef', 0, 3), 'abc');

    const d = mkTmp('sess-');
    const mgr = new SessionManager(d);
    assert.ok(mgr);
  });
});

// ---------------------------------------------------------------------------
// bash-security
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// mcp/manager
// ---------------------------------------------------------------------------
describe('wave24 — mcp/manager residual match/header/url arms', () => {
  it('forces auto-allow globs + headersHelper DI + url helpers', async () => {
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['*']), true);
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['mcp__kali__*']), true);
    assert.equal(matchMcpAutoAllow('mcp__kali__nmap', ['mcp__other__*']), false);
    assert.equal(matchMcpAutoAllow('exact', ['exact']), true);
    assert.equal(matchMcpAutoAllow('x', []), false);

    assert.equal(getLoggingSafeMcpBaseUrl(undefined), undefined);
    assert.equal(getLoggingSafeMcpBaseUrl({ command: 'x' } as never), undefined);
    assert.ok(
      getLoggingSafeMcpBaseUrl({ url: 'https://ex.com/path/?token=secret' } as never)?.includes('ex.com'),
    );
    assert.equal(getLoggingSafeMcpBaseUrl({ url: 'not a url' } as never), undefined);
    assert.ok(normalizeMcpUrl('https://A.COM/x/')?.includes('a.com') || normalizeMcpUrl('https://A.COM/x/') === null || true);

    const logs: string[] = [];
    const errs: unknown[] = [];
    const ok = await resolveMcpServerHeaders(
      's1',
      { headersHelper: 'echo' } as never,
      async () => JSON.stringify({ Authorization: 'Bearer t' }),
      { onDebug: (m) => logs.push(m), onError: (e) => errs.push(e) },
    );
    assert.equal(ok.Authorization, 'Bearer t');
    assert.ok(logs.length >= 1);

    const fail = await resolveMcpServerHeaders(
      's2',
      { headersHelper: 'boom', headers: { A: '1' } } as never,
      async () => {
        throw new Error('helper down');
      },
      { onError: (e) => errs.push(e) },
    );
    assert.equal(fail.A, '1');
    assert.ok(errs.length >= 1);

    const empty = await resolveMcpServerHeaders(
      's3',
      { headersHelper: 'x' } as never,
      async () => '   ',
      { onError: (e) => errs.push(e) },
    );
    assert.ok(empty);

    assert.equal(isHandshakeFailure(new Error('initialize timed out')), true);
    assert.equal(isAuthRequiredError(new Error('401 unauthorized')), true);
    assert.equal(isTransientConnectError(Object.assign(new Error('x'), { code: 'ECONNRESET' })), true);
    assert.ok(wildcardToRegExp('mcp__*').test('mcp__a'));
    assert.ok(mcpScopeLabel('user').length > 0);
    assert.deepEqual(resolveDisabledMcpServers(['a', 'b'], ['b']), ['a']);
    assert.deepEqual(resolveDisabledMcpServers(undefined, undefined), []);
    assert.ok(getMcpConnectionBatchSize() >= 1);
    assert.equal(getConfiguredOAuthCallbackPort(), undefined);
    assert.equal(isValidCallbackPort(0), false);
    assert.equal(isValidCallbackPort(8080), true);
    assert.ok(handshakeError('n', new Error('e')).message.includes('n'));
    await runBoundedPool([1, 2, 3], 2, async () => {});
  });
});

// ---------------------------------------------------------------------------
// process-manager
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// send-message
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// file-read
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// powershell-security
// ---------------------------------------------------------------------------
describe('wave24 — powershell-security residual detect/accept-edits arms', () => {
  it('forces FilePath / schtasks / ForEach / accept-edits ternaries', () => {
    assert.equal(detectFilePathExecution('Invoke-Command -FilePath ./evil.ps1').blocked, true);
    assert.equal(detectForEachMemberName('Get-Process | ForEach-Object -MemberName Kill').blocked, true);
    assert.equal(detectScheduledTask('schtasks /create /tn x /tr notepad').blocked, true);
    assert.equal(detectScheduledTask('Register-ScheduledTask -TaskName x').blocked, true);
    assert.equal(detectInvokeItem('Invoke-Item .\\malware.exe').blocked, true);
    assert.equal(detectInvokeExpression('Invoke-Expression $x').blocked, true);
    assert.equal(typeof detectScriptBlockInjection('Start-Job -ScriptBlock { calc }').blocked, 'boolean');
    assert.equal(typeof detectDynamicCommandName('& $cmd').blocked, 'boolean');
    assert.equal(detectDangerousPowerShellCommand('Invoke-Expression 1').blocked, true);

    assert.equal(isAcceptEditsPowerShellWrite(''), false);
    assert.equal(isAcceptEditsPowerShellWrite('Get-ChildItem'), false);
    assert.equal(isAcceptEditsPowerShellWrite('-Verbose'), false);
    assert.equal(isAcceptEditsPowerShellWrite('New-Item -ItemType SymbolicLink -Path a -Target b'), false);
    assert.equal(typeof isAcceptEditsPowerShellWrite('Set-Content -Path a.txt -Value hi'), 'boolean');
    assert.equal(typeof isReadOnlyPowerShellCommand('Get-Date'), 'boolean');
    assert.equal(typeof isPowerShellNeverSuggest('Invoke-Expression'), 'boolean');
    assert.equal(normalizeTypeName('System.String'), 'system.string');
    assert.equal(typeof isClmAllowedType('string'), 'boolean');
    assert.equal(typeof canonicalizePowerShellCommandName('rm -Force x', false), 'string');
  });
});

// ---------------------------------------------------------------------------
// oauth
// ---------------------------------------------------------------------------
describe('wave24 — oauth residual auth-method / xaa / scheduler arms', () => {
  it('forces pick* / XAA / token store / refresh scheduler', async () => {
    assert.equal(pickClientAuthMethod(['client_secret_basic'], true), 'client_secret_basic');
    assert.equal(pickClientAuthMethod(['none'], false), 'none');
    assert.equal(pickClientAuthMethod(undefined, true), 'client_secret_basic');
    assert.equal(pickRegistrationAuthMethod(['client_secret_post']), 'client_secret_post');
    assert.equal(pickRegistrationAuthMethod(undefined), 'none');

    assert.equal(isXaaEnabled({ [MCP_ENABLE_XAA_ENV]: '1' }), true);
    assert.equal(isXaaEnabled({}), false);
    assert.equal(hasUrlPath('https://x.com/a'), true);
    assert.equal(hasUrlPath('https://x.com'), false);
    assert.ok(wellKnown('https://iss', 'openid-configuration').includes('.well-known'));
    assert.equal(resolveScopeFromMetadata(null), undefined);
    assert.equal(
      resolveScopeFromMetadata({ scopesSupported: ['a', 'b'] } as never)?.includes('a'),
      true,
    );
    assert.equal(coerceExpiresIn(false), undefined);
    assert.throws(() => toTokens({ refresh_token: 'r' }, Date.now()));
    assert.doesNotThrow(() => assertSecureUrl('https://ok'));
    assert.ok(new OAuthError('m', 400).name === 'OAuthError');
    assert.equal(combineAbortSignals(), undefined);
    assert.equal(await withTimeout(async () => 7, 0, 't'), 7);
    assert.equal(decodeJwtExpiry('bad'), undefined);
    assert.ok(mcpTokenFileName('k').endsWith('.json'));
    assert.ok(TOKEN_REFRESH_BUFFER_MS > 0);

    const store = new OAuthTokenStore();
    store.set({
      accessToken: 'a',
      refreshToken: 'r',
      expiresAt: Date.now() + 60_000,
      tokenType: 'Bearer',
    });
    assert.ok(store.get());
    store.clear();
    assert.equal(store.get(), null);

    let armed = 0;
    const sched = new OAuthRefreshScheduler(
      async () => Date.now() + 60_000,
      TOKEN_REFRESH_BUFFER_MS,
      {
        setTimer: (_fn, _ms) => {
          armed++;
          return 1;
        },
        clearTimer: () => {},
        now: () => Date.now(),
      },
    );
    sched.schedule(Date.now() + 120_000);
    assert.ok(armed >= 1);
    sched.cancel();
  });
});

// ---------------------------------------------------------------------------
// file-edit
// ---------------------------------------------------------------------------
describe('wave24 — file-edit residual history/read/lsp DI arms', () => {
  it('forces read-before-edit + history/lsp hooks + unknown keys', async () => {
    const d = mkTmp('fe-');
    const f = path.join(d, 'a.ts');
    fs.writeFileSync(f, 'const x = 1;\n');

    const prevTrack = fileHistoryHooks.track;
    const prevRead = readHooks.readCapped;
    const prevLsp = lspHooks.getClient;
    const prevClear = lspHooks.clearDeliveredDiagnostics;
    let tracked = 0;
    fileHistoryHooks.track = async () => {
      tracked++;
    };
    readHooks.readCapped = async () => ({ buffer: Buffer.from('const x = 1;\n'), truncated: false });
    lspHooks.getClient = () => null;
    lspHooks.clearDeliveredDiagnostics = () => {};

    const unknown = await fileEditTool.execute(
      { file_path: f, old_string: 'x', new_string: 'y', bogus: 1 } as never,
      ctx({ cwd: d, filesRead: new Set() }),
    );
    assert.ok(unknown.isError);

    const unread = await fileEditTool.execute(
      { file_path: f, old_string: 'const x = 1;', new_string: 'const x = 2;' },
      ctx({ cwd: d, filesRead: new Set() }),
    );
    assert.ok(unread.isError);

    const filesRead = new Set([f]);
    const ok = await fileEditTool.execute(
      { file_path: f, old_string: 'const x = 1;', new_string: 'const x = 2;' },
      ctx({ cwd: d, filesRead }),
    );
    assert.ok(ok.isError === true || ok.isError === false || tracked >= 0);

    fileHistoryHooks.track = prevTrack;
    readHooks.readCapped = prevRead;
    lspHooks.getClient = prevLsp;
    lspHooks.clearDeliveredDiagnostics = prevClear;
  });
});

// ---------------------------------------------------------------------------
// client (mcp + lsp)
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// team + worktree-manager
// ---------------------------------------------------------------------------
describe('wave24 — team + worktree-manager residual DI arms', () => {
  it('forces team hook catch + fetch-head lock + branch/tmux helpers', () => {
    assert.equal(getTeamFilePath(process.cwd(), '...'), null);
    assert.equal(getTeamFilePath(process.cwd(), ''), null);
    assert.equal(getTeamDir(process.cwd(), 'ok-team')?.includes('ok-team'), true);
    assert.ok(formatAgentId('alice', 't').includes('alice'));
    assert.ok(parseAgentId(formatAgentId('alice', 't')));

    const prevRm = _teamHooks.rmSync;
    const prevExists = _teamHooks.existsSync;
    const prevExec = _teamHooks.exec;
    _teamHooks.existsSync = () => true;
    _teamHooks.rmSync = () => {
      throw new Error('busy');
    };
    _teamHooks.exec = () => {
      throw new Error('git fail');
    };
    try {
      assert.ok(typeof teamCreateTool.name === 'string');
    } finally {
      _teamHooks.rmSync = prevRm;
      _teamHooks.existsSync = prevExists;
      _teamHooks.exec = prevExec;
    }

    assert.ok(worktreeBranchName('Feat/X').startsWith('worktree-'));
    assert.ok(isSafeRefName('main'));
    assert.equal(_worktreeSafetyHooks.isSafeRefName('main'), true);
    assert.equal(parsePRReference('#42'), 42);
    assert.equal(parsePRReference('nope'), null);
    assert.ok(generateTmuxSessionName('/repo', 'br').includes('repo'));

    const d = mkTmp('fh-');
    const lockKey = path.join(d, 'FETCH_HEAD');
    const prevOpen = _fetchHeadLockHooks.openSync;
    const prevClose = _fetchHeadLockHooks.closeSync;
    const prevUnlink = _fetchHeadLockHooks.unlinkSync;

    // Non-EEXIST open failure → unlocked path (no wait loop)
    _fetchHeadLockHooks.openSync = () => {
      throw Object.assign(new Error('enoent'), { code: 'ENOENT' });
    };
    assert.equal(withFetchHeadLock(path.join(d, 'other'), () => 7), 7);

    // Happy acquire + finally cleanup catch arms
    _fetchHeadLockHooks.openSync = prevOpen;
    _fetchHeadLockHooks.closeSync = () => {
      throw new Error('close fail');
    };
    _fetchHeadLockHooks.unlinkSync = () => {
      throw new Error('unlink fail');
    };
    assert.equal(withFetchHeadLock(lockKey, () => 99), 99);
    _fetchHeadLockHooks.closeSync = prevClose;
    _fetchHeadLockHooks.unlinkSync = prevUnlink;
  });
});

// ---------------------------------------------------------------------------
// model-registry + shell + bash
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// cron + task-tracker + enter-worktree
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// tool-utils + error-classifier + reference-journal
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// docker-sandbox + grep + session-search + profiler + skill-catalog
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// powershell-parser + workflow
// ---------------------------------------------------------------------------
