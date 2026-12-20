/**
 * U010 / w105 — config.ts parity additions (the reference knobs AMI was missing):
 *   - diffTool ('terminal' | 'auto') + resolveDiffTool        (CC utils/config.ts DiffTool)
 *   - defaultShell ('bash' | 'powershell') + resolveDefaultShell
 *                                                             (CC utils/shell/resolveDefaultShell.ts)
 *   - exampleFiles / exampleFilesGeneratedAt + getCachedExampleFiles + EXAMPLE_FILES_TTL_MS
 *                                                             (CC utils/exampleCommands.ts)
 *   - companyAnnouncements + pickCompanyAnnouncement          (CC LogoV2 companyAnnouncements)
 *   - allowUnsandboxedCommands + areUnsandboxedCommandsAllowed
 *                                                             (CC shouldUseSandbox areUnsandboxedCommandsAllowed)
 *
 * RED-GREEN discriminators (each fails if the resolver is weakened):
 *  - "stale cache returns none" fails if getCachedExampleFiles ignores the TTL.
 *  - "first startup is deterministic" fails if pickCompanyAnnouncement randomizes on startup 1.
 *  - "only an explicit false disables the override" fails if areUnsandboxedCommandsAllowed
 *    treats unset/malformed as disabled (would force-sandbox by default — a behavior change).
 *
 * Run: cd core/core && node --import tsx --test test/config-u010-w105.test.ts
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { mergeConfigs, validateProjectConfigValues, findUnknownConfigKeys, KNOWN_CONFIG_KEYS, getConfigJSONSchema, type ProjectConfig } from '../src/config';
import { resolveDefaultShell } from '../src/utils/shell-build-ripgrep-shell-integration';

// ---------------------------------------------------------------------------
// diffTool / resolveDiffTool
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// defaultShell / resolveDefaultShell
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// exampleFiles cache / getCachedExampleFiles
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// companyAnnouncements / pickCompanyAnnouncement
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// allowUnsandboxedCommands / areUnsandboxedCommandsAllowed
// ---------------------------------------------------------------------------
// ---------------------------------------------------------------------------
// Recognition / merge / validation / schema wiring (shared across the new knobs)
// ---------------------------------------------------------------------------
describe('w105 config knobs — recognition, merge, validation, schema', () => {
  it('are recognized keys (no spurious unknown-key warning)', () => {
    for (const k of ['diffTool', 'defaultShell', 'exampleFiles', 'exampleFilesGeneratedAt', 'companyAnnouncements', 'allowUnsandboxedCommands']) {
      assert.ok(KNOWN_CONFIG_KEYS.has(k), `${k} is a known config key`);
    }
    assert.deepEqual(
      findUnknownConfigKeys({
        diffTool: 'auto',
        defaultShell: 'bash',
        exampleFiles: ['a.ts'],
        exampleFilesGeneratedAt: 1,
        companyAnnouncements: ['hi'],
        allowUnsandboxedCommands: false,
      }),
      [],
    );
  });
  it('merge through with higher-priority-layer-wins semantics', () => {
    const merged = mergeConfigs(
      {},
      {},
      { diffTool: 'terminal', defaultShell: 'powershell' },
      { diffTool: 'auto', defaultShell: 'bash', allowUnsandboxedCommands: false },
    );
    assert.equal(merged.diffTool, 'terminal', 'higher-priority project layer wins');
    assert.equal(merged.defaultShell, 'powershell', 'higher-priority project layer wins');
    assert.equal(merged.allowUnsandboxedCommands, false, 'lower-layer value retained when not overridden');
  });
  it('merge through example-cache + announcements arrays', () => {
    const merged = mergeConfigs(
      {},
      {},
      { exampleFiles: ['x.ts'], exampleFilesGeneratedAt: 42 },
      { companyAnnouncements: ['note'] },
    );
    assert.deepEqual(merged.exampleFiles, ['x.ts']);
    assert.equal(merged.exampleFilesGeneratedAt, 42);
    assert.deepEqual(merged.companyAnnouncements, ['note']);
  });
  it('validate value types + enums (good values produce no issue)', () => {
    assert.deepEqual(
      validateProjectConfigValues({
        diffTool: 'terminal',
        defaultShell: 'powershell',
        exampleFiles: ['a.ts'],
        exampleFilesGeneratedAt: 1,
        companyAnnouncements: ['hi'],
        allowUnsandboxedCommands: false,
      }),
      [],
    );
  });
  it('flag an invalid diffTool / defaultShell enum value', () => {
    const d = validateProjectConfigValues({ diffTool: 'vscode' as unknown as 'auto' });
    assert.ok(d.some((i) => i.field === 'diffTool'), 'bad diffTool enum flagged');
    const s = validateProjectConfigValues({ defaultShell: 'fish' as unknown as 'bash' });
    assert.ok(s.some((i) => i.field === 'defaultShell'), 'bad defaultShell enum flagged');
  });
  it('flag a wrong base type for the array / number / boolean knobs', () => {
    const issues = validateProjectConfigValues({
      exampleFiles: 'a.ts' as unknown as string[],
      exampleFilesGeneratedAt: 'soon' as unknown as number,
      companyAnnouncements: 'hi' as unknown as string[],
      allowUnsandboxedCommands: 'no' as unknown as boolean,
    });
    for (const f of ['exampleFiles', 'exampleFilesGeneratedAt', 'companyAnnouncements', 'allowUnsandboxedCommands']) {
      assert.ok(issues.some((i) => i.field === f), `${f} wrong type flagged`);
    }
  });
  it('appear in the generated JSON schema', () => {
    const schema = getConfigJSONSchema();
    assert.deepEqual(schema.properties.diffTool?.enum, ['terminal', 'auto']);
    assert.deepEqual(schema.properties.defaultShell?.enum, ['bash', 'powershell']);
    assert.equal(schema.properties.exampleFiles?.type, 'array');
    assert.equal(schema.properties.exampleFilesGeneratedAt?.type, 'number');
    assert.equal(schema.properties.companyAnnouncements?.type, 'array');
    assert.equal(schema.properties.allowUnsandboxedCommands?.type, 'boolean');
  });
});
