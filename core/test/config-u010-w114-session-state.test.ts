import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { mergeConfigs, findUnknownConfigKeys, validateProjectConfigValues, getConfigJSONSchema, resetConfigCache, loadProjectConfig, loadGlobalConfig, KNOWN_CONFIG_KEYS, getProjectConfigPath, getLocalConfigPath, resolveDeepLinkTerminal, saveDeepLinkTerminal, resetConfigSnapshot, type ProjectConfig } from '../src/config';

// ---------------------------------------------------------------------------
// U010 (w114) — durable session/project STATE fields + preference knobs added to
// ProjectConfig: lastSessionMetrics (StatsProvider exit flush), projectOnboarding
// fatigue control (seen-count cap + completion flag), deepLinkTerminal preference,
// interaction-recency background-deferral knobs, and a session-startup config
// snapshot primitive. Parity targets: context/stats.tsx, projectOnboardingState.ts,
// utils/deepLink/terminalLauncher.ts, utils/backgroundHousekeeping.ts,
// utils/swarm/backends/teammateModeSnapshot.ts, utils/settings/settings.ts.
// ---------------------------------------------------------------------------

let cwdDir: string;
let homeDir: string;
const savedHome = process.env.HOME;
const savedManaged = process.env.SUPERINFERENCE_MANAGED_CONFIG;
const savedDemo = process.env.IS_DEMO;

function mkTmp(prefix: string): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), prefix));
}

function seedProjectConfig(dir: string, cfg: ProjectConfig, name = 'config.json'): void {
  fs.mkdirSync(path.join(dir, '.ami'), { recursive: true });
  fs.writeFileSync(path.join(dir, '.ami', name), JSON.stringify(cfg), 'utf-8');
  resetConfigCache();
}

beforeEach(() => {
  cwdDir = mkTmp('si-u010-w114-cwd-');
  homeDir = mkTmp('si-u010-w114-home-');
  process.env.HOME = homeDir;
  // Isolate the managed tier from the host so the loaders are deterministic.
  process.env.SUPERINFERENCE_MANAGED_CONFIG = path.join(homeDir, 'no-managed.json');
  delete process.env.IS_DEMO;
  resetConfigCache();
  resetConfigSnapshot();
});

afterEach(() => {
  for (const d of [cwdDir, homeDir]) {
    try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ }
  }
  const restore = (k: string, v: string | undefined) => {
    if (v === undefined) delete process.env[k]; else process.env[k] = v;
  };
  restore('HOME', savedHome);
  restore('SUPERINFERENCE_MANAGED_CONFIG', savedManaged);
  restore('IS_DEMO', savedDemo);
  resetConfigCache();
  resetConfigSnapshot();
});

describe('U010/w114 — config schema recognition + JSON schema', () => {
  it('recognizes every new key (no unknown-key diagnostic)', () => {
    for (const k of [
      'lastSessionMetrics', 'projectOnboardingSeenCount', 'hasCompletedProjectOnboarding',
      'deepLinkTerminal', 'backgroundSlowOpDelayMs', 'backgroundInteractionRecencyMs',
    ]) {
      assert.ok(KNOWN_CONFIG_KEYS.has(k), `${k} should be a known key`);
    }
    assert.deepEqual(findUnknownConfigKeys({
      lastSessionMetrics: { a: 1 },
      projectOnboardingSeenCount: 2,
      hasCompletedProjectOnboarding: true,
      deepLinkTerminal: 'iTerm',
      backgroundSlowOpDelayMs: 1000,
      backgroundInteractionRecencyMs: 500,
    }), []);
  });

  it('emits the new keys in the JSON schema', () => {
    const schema = getConfigJSONSchema();
    assert.ok(schema.properties.lastSessionMetrics);
    assert.equal(schema.properties.projectOnboardingSeenCount!.type, 'number');
    assert.equal(schema.properties.hasCompletedProjectOnboarding!.type, 'boolean');
    assert.equal(schema.properties.deepLinkTerminal!.type, 'string');
    assert.equal(schema.properties.backgroundSlowOpDelayMs!.type, 'number');
  });
});

describe('U010/w114 — value validation', () => {
  it('accepts valid values and flags bad scalar types', () => {
    assert.equal(validateProjectConfigValues({
      projectOnboardingSeenCount: 3, hasCompletedProjectOnboarding: false,
      deepLinkTerminal: 'Alacritty', backgroundSlowOpDelayMs: 600000,
    }).length, 0);
    const bad = validateProjectConfigValues({
      projectOnboardingSeenCount: 'x' as unknown as number,
      deepLinkTerminal: 5 as unknown as string,
    });
    const fields = bad.map(i => i.field).sort();
    assert.deepEqual(fields, ['deepLinkTerminal', 'projectOnboardingSeenCount']);
  });

  it('validates lastSessionMetrics nested counters as non-negative numbers', () => {
    assert.equal(validateProjectConfigValues({ lastSessionMetrics: { turns: 4, cost: 0 } }).length, 0);
    const bad = validateProjectConfigValues({
      lastSessionMetrics: { turns: -1, bad: 'nope' as unknown as number },
    });
    assert.equal(bad.length, 2);
    assert.ok(bad.every(i => i.field.startsWith('lastSessionMetrics.')));
  });
});

describe('U010/w114 — mergeConfigs precedence', () => {
  it('merges deepLinkTerminal + background knobs last-wins; leaves state fields unmerged', () => {
    const merged = mergeConfigs(
      {}, {},
      { deepLinkTerminal: 'iTerm', backgroundSlowOpDelayMs: 1, projectOnboardingSeenCount: 2 }, // project
      { deepLinkTerminal: 'Terminal', backgroundSlowOpDelayMs: 9 },                              // global (lower)
      { backgroundInteractionRecencyMs: 42 },                                                    // local (higher)
    );
    assert.equal(merged.deepLinkTerminal, 'iTerm');       // project > global
    assert.equal(merged.backgroundSlowOpDelayMs, 1);      // project > global
    assert.equal(merged.backgroundInteractionRecencyMs, 42);
    // Durable per-project STATE is read directly from the project file, never merged.
    assert.equal(merged.projectOnboardingSeenCount, undefined);
  });
});

describe('U010/w114 — deepLinkTerminal preference (parity: terminalLauncher.ts)', () => {
  it('persists to global config and resolves from global or a passed config', () => {
    assert.equal(resolveDeepLinkTerminal(), undefined);
    assert.equal(saveDeepLinkTerminal('iTerm'), true);
    assert.equal(saveDeepLinkTerminal('iTerm'), false); // unchanged — no write
    assert.equal(resolveDeepLinkTerminal(), 'iTerm');
    assert.equal(loadGlobalConfig()?.deepLinkTerminal, 'iTerm');
    // A passed config takes precedence over the global read.
    assert.equal(resolveDeepLinkTerminal({ deepLinkTerminal: 'Alacritty' }), 'Alacritty');
    assert.equal(resolveDeepLinkTerminal({ deepLinkTerminal: '  ' }), undefined);
    assert.equal(saveDeepLinkTerminal('   '), false);
  });
});

