import { test } from 'node:test';
import assert from 'node:assert/strict';
import * as path from 'node:path';
import { mergeConfigs, normalizeTrustPath, applyConfigEnv } from '../src/config-merge-configs.ts';

/** A layer that defines every key it is asked about (array value, accepted by
 *  scalar, list and object merges alike), so each per-field copy runs. */
function everyKeyLayer(tag: string): Record<string, unknown> {
  return new Proxy({}, { get: (_t, k) => (typeof k === 'string' ? [`${tag}-${k}`] : undefined) });
}

test('mergeConfigs copies every declared field from a layer', () => {
  const merged = mergeConfigs(everyKeyLayer('cli') as never, {}, null, null) as Record<string, unknown>;
  for (const k of ['model', 'diffTool', 'autoMode', 'strictKnownMarketplaces', 'deepLinkTerminal', 'policyRefresh', 'verbose', 'memoryWarningRssBytes']) {
    assert.ok(k in merged, k);
  }
  assert.deepEqual(merged.model, ['cli-model']);
});

test('mergeConfigs: managed tier is authoritative for policy keys', () => {
  const managed = {
    enforceAvailableModels: true, disableBypassPermissionsMode: true, disableAllHooks: true,
    allowManagedHooksOnly: true, enabledPlugins: { p: false }, allowManagedModsOnly: true,
    allowedMcpServers: ['m'], deniedMcpServers: ['d'], managedMcpServers: { s: {} },
    sandboxExcludedCommands: ['ls'], allowManagedSandboxDomainsOnly: true,
    policyRestrictions: { x: { allowed: false } }, permissionMode: 'ask', safeMode: true,
  };
  const project = { deniedMcpServers: ['p'], sandboxExcludedCommands: ['rm'], policyRestrictions: { x: { allowed: true } }, permissionMode: 'auto-allow', safeMode: false };
  const m = mergeConfigs({}, {}, project as never, null, null, managed as never) as Record<string, unknown>;
  assert.equal(m.disableAllHooks, true);
  assert.equal(m.allowManagedHooksOnly, true);
  assert.equal(m.allowManagedModsOnly, true);
  assert.equal(m.allowManagedSandboxDomainsOnly, true);
  assert.equal(m.disableBypassPermissionsMode, true);
  assert.deepEqual(m.enabledPlugins, { p: false });
  assert.deepEqual(m.allowedMcpServers, ['m']);
  assert.deepEqual(m.sandboxExcludedCommands, ['ls']);
  assert.ok((m.deniedMcpServers as string[]).includes('d') && (m.deniedMcpServers as string[]).includes('p'));
  assert.deepEqual(m.policyRestrictions, { x: { allowed: false } });
  assert.equal(m.permissionMode, 'ask');
  assert.equal(m.safeMode, true);
  const bare = mergeConfigs({}, {}, null, null, null, { deniedMcpServers: ['d'] } as never) as Record<string, unknown>;
  assert.deepEqual(bare.deniedMcpServers, ['d']);
});

test('normalizeTrustPath resolves to an absolute path', () => {
  assert.equal(normalizeTrustPath('a/../b/'), path.resolve('b'));
});

test('applyConfigEnv applies trusted env to the target and reports rejections', () => {
  const target: NodeJS.ProcessEnv = {};
  const r = applyConfigEnv({ global: { env: { AMI_X_TEST: '1' } } as never, project: { env: { NOT_SAFE_VAR_X: '2' } } as never }, target);
  assert.equal(target.AMI_X_TEST, '1');
  assert.equal(r.applied.AMI_X_TEST, '1');
  assert.ok(r.rejected.some((x) => x.key === 'NOT_SAFE_VAR_X' && x.tier === 'project'));
});
