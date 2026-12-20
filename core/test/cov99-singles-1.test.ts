/** One-off fallback branches across small pure modules. */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as os from 'node:os';
import * as path from 'node:path';
import '../src/permissions';
import { FailedBatchStore } from '../src/analytics-failed-batch-store';
import { expandBraces } from '../src/brace-expansion';
import { initFingerprint } from '../src/dump-prompts';
import { computeTopLevelEntries } from '../src/file-index';
import { stopHookInfoLabel } from '../src/hooks-stop-hook-summary';
import { debugBody } from '../src/logger-http-error-context';
import { is403RevokedToken } from '../src/mcp/client-validate-mcp-notification-params';
import { LineageGraph } from '../src/orchestration/depth';
import { partitionAllowedPromptRules } from '../src/permissions-get-skill-scope-rule';
import { parsePluginIdentifier } from '../src/plugins-is-embedded-shell-command-allowed';
import { buildCompletionSummary } from '../src/process-manager-build-completion-summary';
import { collectMeaningfulPrompts } from '../src/session-unescape-json-string';
import { scopedToolAllowRules } from '../src/skills-classify-agent-mcp-server-specs';
import { skillPluginRoot } from '../src/skills-resolve-skill-name';
import { normalizeNameList } from '../src/skills-validate-skill-args';
import { formatRelativeTime } from '../src/utils/format';
import { parseSleepDuration } from '../src/tools/sleep';
import { parseTaskId } from '../src/tools/task-tracker-emit-task-updated';
import { sanitizeSandboxPolicy } from '../src/types-delivery-hold';
import { TurnMetrics } from '../src/turn-metrics';
import { pathIsWithin } from '../src/tools/bash-sandbox-build-network-allowlist';
import { formatUri } from '../src/tools/lsp-operations';
import { filterGitIgnoredLocations } from '../src/tools/lsp-gitignore-filter';
import { disclaimSymlinkTarget } from '../src/tools/file-edit-verify-write-target';
import { stripTrailingWhitespace } from '../src/tools/tool-utils-write-file-atomic-sync';
import { findToolByName } from '../src/tools/tool-registry-guard';
import { parseWorkflowMeta } from '../src/tools/workflow-runtime-validate-structured-output';
import { skillBaseDir } from '../src/tools/skill-resolve-skill-target';

describe('text and path fallbacks', () => {
  it('pads negative range members and sorts equal-length entries', () => {
    const negative = expandBraces('f{-02..-01}');
    assert.equal(negative.length, 2);
    assert.ok(negative.every((s) => /^f-0+[12]$/.test(s)), negative.join());
    assert.deepEqual(computeTopLevelEntries(['b/x', 'a/y', 'a/z', '/lead'], 10).map((r) => r.path.replace(/\/$/, '')), ['a', 'b']);
  });

  it('measures system prompts in either shape or none', () => {
    const empty = initFingerprint({});
    assert.notEqual(initFingerprint({ system: [{ text: 'abc' }, {}] }), empty);
    assert.notEqual(initFingerprint({ system: 'abcd' }), empty);
  });

  });

describe('list normalisation', () => {
    it('keeps an empty seccomp block when the profile path is unusable', () => {
    assert.deepEqual(sanitizeSandboxPolicy({ seccomp: { profilePath: 3 } } as never).seccomp, {});
  });

  it('skips junk model rows when restoring metrics', () => {
    const metrics = new TurnMetrics();
    metrics.restore({ byModel: { a: null as never, b: {} as never } });
    assert.deepEqual(Object.keys(metrics.snapshot().byModel), ['b']);
  });
});

describe('filesystem fallbacks', () => {
  it('has no disclaimer for ordinary files and returns locations without URIs unchanged', async () => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-singles-'));
    try {
      fs.writeFileSync(path.join(dir, 'f'), '');
      assert.equal(disclaimSymlinkTarget(path.join(dir, 'f'), dir), '');
      const items = [{ n: 1 }];
      assert.equal(await filterGitIgnoredLocations(items, () => undefined, dir), items);
      const store = new FailedBatchStore(path.join(dir, 'spool'));
      assert.equal(store.spool([undefined as never]), null);
    } finally { fs.rmSync(dir, { recursive: true, force: true }); }
  });
});

describe('hang watchdog and lineage', () => {
    it('stops walking ancestors at an unknown parent', () => {
    const tracker = new LineageGraph();
    (tracker as unknown as { byId: Map<string, unknown> }).byId.set('child', { id: 'child', parentId: 'vanished' });
    assert.deepEqual(tracker.ancestors('child'), []);
  });
});
