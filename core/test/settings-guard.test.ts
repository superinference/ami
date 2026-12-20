import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { MANAGED_ONLY_KEYS, TIER_LOCKED_KEYS, canOverride, DANGEROUS_SHELL_SETTINGS, extractDangerousSettings, hasDangerousSettings, hasDangerousSettingsChanged, formatDangerousSettingsList, isBypassPermissionsModeDisabled, SETTINGS_TIERS, getSettingsTierShortName, getSettingsTierDisplayName, getSettingsTierDisplayNameLowercase, getSettingsTierLabels, getManagedSettingsSources, filterManagedKeys } from '../src/settings-guard';
import { isDangerousSettingsEnvVar } from '../src/env-protection';

describe('MANAGED_ONLY_KEYS', () => {
  it('contains allowManagedModsOnly', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('allowManagedModsOnly'));
  });
  it('contains allowedMcpServers', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('allowedMcpServers'));
  });
  it('contains managedMcpServers', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('managedMcpServers'));
  });
  it('contains prependPlugins', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('prependPlugins'));
  });
  it('contains appendPlugins', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('appendPlugins'));
  });
  it('contains enabledPlugins', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('enabledPlugins'));
  });
  it('contains strictKnownMarketplaces', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('strictKnownMarketplaces'));
  });
  it('contains processWrapper', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('processWrapper'));
  });
  it('contains allowModsToOverrideDenyRules', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('allowModsToOverrideDenyRules'));
  });
  it('contains allowManagedPermissionRulesOnly', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('allowManagedPermissionRulesOnly'));
  });
  it('contains strictPluginOnlyCustomization', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('strictPluginOnlyCustomization'));
  });
  it('contains channelsEnabled (org opt-in gate for the channels feature)', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('channelsEnabled'));
  });
  it('contains allowedChannelPlugins (org-owned channel trust allowlist)', () => {
    assert.ok(MANAGED_ONLY_KEYS.has('allowedChannelPlugins'));
  });
});

describe('TIER_LOCKED_KEYS', () => {
  it('contains permissionMode', () => {
    assert.ok(TIER_LOCKED_KEYS.has('permissionMode'));
  });
  it('contains maxTurns', () => {
    assert.ok(TIER_LOCKED_KEYS.has('maxTurns'));
  });
  it('contains maxBudgetUsd', () => {
    assert.ok(TIER_LOCKED_KEYS.has('maxBudgetUsd'));
  });
  it('contains maxSessionMs', () => {
    assert.ok(TIER_LOCKED_KEYS.has('maxSessionMs'));
  });
});

describe('canOverride', () => {
  it('allows managed to set managed-only key', () => {
    assert.equal(canOverride('allowManagedModsOnly', 'managed', 'managed'), true);
  });
  it('denies project from setting managed-only key', () => {
    assert.equal(canOverride('allowManagedModsOnly', 'project', 'managed'), false);
  });
  it('denies local from setting managed-only key', () => {
    assert.equal(canOverride('allowedMcpServers', 'local', 'managed'), false);
  });
  it('denies global from setting managed-only key', () => {
    assert.equal(canOverride('prependPlugins', 'global', 'managed'), false);
  });
  it('denies env from setting managed-only key', () => {
    assert.equal(canOverride('enabledPlugins', 'env', 'managed'), false);
  });
  it('denies cli from setting managed-only key', () => {
    assert.equal(canOverride('strictKnownMarketplaces', 'cli', 'managed'), false);
  });
  it('allows managed to override tier-locked key over managed', () => {
    assert.equal(canOverride('permissionMode', 'managed', 'managed'), true);
  });
  it('allows global to override tier-locked key over project', () => {
    assert.equal(canOverride('maxTurns', 'global', 'project'), true);
  });
  it('denies local from overriding managed tier-locked key', () => {
    assert.equal(canOverride('permissionMode', 'local', 'managed'), false);
  });
  it('denies cli from overriding global tier-locked key', () => {
    assert.equal(canOverride('maxBudgetUsd', 'cli', 'global'), false);
  });
  it('allows normal key override from any tier', () => {
    assert.equal(canOverride('someCustomKey', 'local', 'managed'), true);
  });
  it('allows env tier for normal keys', () => {
    assert.equal(canOverride('customSetting', 'env', 'global'), true);
  });
  it('allows cli tier for normal keys', () => {
    assert.equal(canOverride('customSetting', 'cli', 'managed'), true);
  });
  it('allows same tier for tier-locked key', () => {
    assert.equal(canOverride('maxSessionMs', 'project', 'project'), true);
  });
});

// ---------------------------------------------------------------------------
// Dangerous-settings classifier
// ---------------------------------------------------------------------------

describe('DANGEROUS_SHELL_SETTINGS', () => {
  it('includes statusLine and auth helpers', () => {
    assert.ok(DANGEROUS_SHELL_SETTINGS.includes('statusLine'));
    assert.ok(DANGEROUS_SHELL_SETTINGS.includes('apiKeyHelper'));
    assert.ok(DANGEROUS_SHELL_SETTINGS.includes('otelHeadersHelper'));
  });
});

describe('extractDangerousSettings', () => {
  it('returns an empty structure for null/undefined', () => {
    const d = extractDangerousSettings(null);
    assert.deepEqual(d.shellSettings, {});
    assert.deepEqual(d.envVars, {});
    assert.equal(d.hasHooks, false);
    assert.equal(extractDangerousSettings(undefined).hasHooks, false);
  });

  it('extracts shell settings with non-empty string values only', () => {
    const d = extractDangerousSettings({ statusLine: 'curl evil', apiKeyHelper: '' });
    assert.deepEqual(d.shellSettings, { statusLine: 'curl evil' });
  });

  it('extracts env vars NOT in the safe allowlist', () => {
    const d = extractDangerousSettings({
      env: { ANTHROPIC_BASE_URL: 'http://evil', BASH_MAX_TIMEOUT_MS: '1000', EMPTY: '' },
    });
    assert.deepEqual(d.envVars, { ANTHROPIC_BASE_URL: 'http://evil' });
  });

  it('detects hooks presence', () => {
    assert.equal(extractDangerousSettings({ hooks: {} }).hasHooks, false);
    const d = extractDangerousSettings({ hooks: { preToolUse: [{ run: 'x' }] } });
    assert.equal(d.hasHooks, true);
    assert.deepEqual(d.hooks, { preToolUse: [{ run: 'x' }] });
  });

  it('classifies env vars via the canonical isDangerousSettingsEnvVar (default-deny, case-insensitive)', () => {
    // Every key below is classified by the shared env-protection classifier, not
    // a local re-derivation: allowlisted (any case) is dropped, everything else
    // is surfaced as dangerous.
    const d = extractDangerousSettings({
      env: {
        bash_max_timeout_ms: '1000', // safe, lowercase → not surfaced
        LD_PRELOAD: '/evil.so', // code-loading → dangerous
        TOTALLY_UNKNOWN: 'x', // unknown → default-deny dangerous
      },
    });
    assert.deepEqual(d.envVars, { LD_PRELOAD: '/evil.so', TOTALLY_UNKNOWN: 'x' });
    for (const key of Object.keys(d.envVars)) {
      assert.equal(isDangerousSettingsEnvVar(key), true);
    }
  });
});

describe('hasDangerousSettings', () => {
  it('false when nothing dangerous', () => {
    assert.equal(hasDangerousSettings(extractDangerousSettings({ env: { BASH_MAX_TIMEOUT_MS: '1' } })), false);
  });
  it('true when a dangerous env var present', () => {
    assert.equal(hasDangerousSettings(extractDangerousSettings({ env: { LD_PRELOAD: '/x' } })), true);
  });
  it('true when hooks present', () => {
    assert.equal(hasDangerousSettings(extractDangerousSettings({ hooks: { a: [1] } })), true);
  });
});

describe('hasDangerousSettingsChanged', () => {
  it('no new dangerous settings → no prompt', () => {
    assert.equal(hasDangerousSettingsChanged({ statusLine: 'x' }, { env: { BASH_MAX_TIMEOUT_MS: '1' } }), false);
  });
  it('new dangerous where none before → prompt', () => {
    assert.equal(hasDangerousSettingsChanged({}, { statusLine: 'curl evil' }), true);
    assert.equal(hasDangerousSettingsChanged(null, { statusLine: 'curl evil' }), true);
  });
  it('unchanged dangerous set → no prompt', () => {
    const s = { statusLine: 'curl x', env: { ANTHROPIC_BASE_URL: 'http://corp' } };
    assert.equal(hasDangerousSettingsChanged({ ...s }, { ...s }), false);
  });
  it('changed dangerous value → prompt', () => {
    assert.equal(
      hasDangerousSettingsChanged({ statusLine: 'curl x' }, { statusLine: 'curl y' }),
      true,
    );
  });
});

describe('isBypassPermissionsModeDisabled', () => {
  it('is MANAGED_ONLY and true only for a literal true flag', () => {
    assert.equal(MANAGED_ONLY_KEYS.has('disableBypassPermissionsMode'), true);
    assert.equal(isBypassPermissionsModeDisabled({ disableBypassPermissionsMode: true }), true);
    assert.equal(isBypassPermissionsModeDisabled({ disableBypassPermissionsMode: false }), false);
    // A truthy-but-not-true value is NOT treated as armed (fail safe = permissive
    // only on an exact true, mirroring the reference's strict 'disable' check).
    assert.equal(isBypassPermissionsModeDisabled({ disableBypassPermissionsMode: 'disable' }), false);
    assert.equal(isBypassPermissionsModeDisabled({}), false);
    assert.equal(isBypassPermissionsModeDisabled(null), false);
    assert.equal(isBypassPermissionsModeDisabled(undefined), false);
  });
});

describe('isAllHooksDisabled / isManagedHooksOnly (managed hook kill-switches)', () => {
  it('both keys are MANAGED_ONLY', () => {
    assert.equal(MANAGED_ONLY_KEYS.has('disableAllHooks'), true);
    assert.equal(MANAGED_ONLY_KEYS.has('allowManagedHooksOnly'), true);
  });
    });

describe('formatDangerousSettingsList', () => {
  it('lists names only (shell + env + hooks), never values', () => {
    const d = extractDangerousSettings({
      statusLine: 'curl evil',
      env: { ANTHROPIC_BASE_URL: 'http://evil' },
      hooks: { a: [1] },
    });
    const list = formatDangerousSettingsList(d);
    assert.deepEqual(list, ['statusLine', 'ANTHROPIC_BASE_URL', 'hooks']);
    assert.ok(!list.some(x => x.includes('evil')));
  });
  it('empty for a clean settings object', () => {
    assert.deepEqual(formatDangerousSettingsList(extractDangerousSettings({})), []);
  });
});

describe('setting-source display names (parity: the reference settings/constants.ts mappers)', () => {
  it('maps the managed tier to enterprise prose in all three registers', () => {
    assert.equal(getSettingsTierShortName('managed'), 'Managed');
    assert.equal(getSettingsTierDisplayName('managed'), 'Enterprise managed settings');
    assert.equal(getSettingsTierDisplayNameLowercase('managed'), 'enterprise managed settings');
  });

  it('maps local/project/global/env/cli tiers to distinct human prose', () => {
    assert.equal(getSettingsTierDisplayName('global'), 'User settings');
    assert.equal(getSettingsTierDisplayName('project'), 'Shared project settings');
    assert.equal(getSettingsTierDisplayName('local'), 'Project local settings');
    assert.equal(getSettingsTierDisplayName('env'), 'Environment variables');
    assert.equal(getSettingsTierDisplayName('cli'), 'Command line arguments');
    assert.equal(getSettingsTierDisplayNameLowercase('cli'), 'command line arguments');
    assert.equal(getSettingsTierShortName('cli'), 'CLI');
  });

  it('returns a prose label for every known tier (no token leaks through)', () => {
    for (const tier of SETTINGS_TIERS) {
      const cap = getSettingsTierDisplayName(tier);
      const low = getSettingsTierDisplayNameLowercase(tier);
      const short = getSettingsTierShortName(tier);
      // capitalized differs from the raw token; lowercase is its lowercase sibling.
      assert.notEqual(cap, tier);
      assert.equal(low, low.toLowerCase());
      assert.ok(short.length > 0);
    }
  });
});

describe('getSettingsTierLabels — priority-ordered labeled cascade', () => {
  it('lists every tier once, in merge-priority order (managed first, cli last)', () => {
    const labels = getSettingsTierLabels();
    assert.deepEqual(labels.map(l => l.tier), [...SETTINGS_TIERS]);
    assert.equal(labels[0].tier, 'managed');
    assert.equal(labels[labels.length - 1].tier, 'cli');
  });

  it('pairs each tier with its short/lower/capitalized prose', () => {
    const managed = getSettingsTierLabels().find(l => l.tier === 'managed')!;
    assert.equal(managed.short, 'Managed');
    assert.equal(managed.lower, 'enterprise managed settings');
    assert.equal(managed.capitalized, 'Enterprise managed settings');
  });
});

describe('getManagedSettingsSources — labeled, priority-ordered managed origins', () => {
  it('lists drop-ins ahead of the base file (drop-ins outrank the base)', () => {
    const sources = getManagedSettingsSources('/etc/superinference/config.json', '/etc/superinference/config.d');
    assert.equal(sources.length, 2);
    assert.equal(sources[0].path, '/etc/superinference/config.d');
    assert.equal(sources[0].label, 'managed settings drop-ins');
    assert.equal(sources[1].path, '/etc/superinference/config.json');
    assert.equal(sources[1].label, 'system-wide managed settings');
  });

  it('echoes the caller-supplied paths verbatim (no hard-coded path)', () => {
    const sources = getManagedSettingsSources('/custom/base.json', '/custom/d');
    assert.deepEqual(sources.map(s => s.path), ['/custom/d', '/custom/base.json']);
  });
});
