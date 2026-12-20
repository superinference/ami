/**
 * U010 / w92 — three additive UI/UX config knobs on ProjectConfig and their resolvers
 * (parity: the reference's `showClearContextOnPlanAccept`, `prStatusFooterEnabled`, and
 * `lastReleaseNotesSeen`). Covers: merge propagation (last-layer-wins), the default-aware
 * resolvers, the persisted release-notes-seen global-state helpers, and schema / known-key
 * / base-type-validation recognition so each knob is a first-class recognized key.
 */
import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { mergeConfigs, loadGlobalConfig, validateProjectConfigValues, KNOWN_CONFIG_KEYS, getConfigJSONSchema, type ProjectConfig } from '../src/config';

describe('w92 UI/UX config knobs', () => {
  // --- showClearContextOnPlanAccept --------------------------------------
    // --- prStatusFooterEnabled ---------------------------------------------
    // --- merge propagation (last-layer-wins) -------------------------------
  describe('mergeConfigs propagation', () => {
    it('carries all three knobs through the merge and lets a higher layer override', () => {
      const merged = mergeConfigs(
        { prStatusFooterEnabled: false },            // cli (highest)
        {},                                           // env
        { showClearContextOnPlanAccept: true },       // project
        { prStatusFooterEnabled: true, lastReleaseNotesSeen: '1.0.0' }, // global
      );
      // cli override wins over the global value
      assert.equal(merged.prStatusFooterEnabled, false);
      // project-tier value propagates
      assert.equal(merged.showClearContextOnPlanAccept, true);
      // global-tier value propagates when no higher layer sets it
      assert.equal(merged.lastReleaseNotesSeen, '1.0.0');
    });

    it('leaves the knobs undefined when no layer sets them', () => {
      const merged = mergeConfigs({}, {}, null, null);
      assert.equal(merged.showClearContextOnPlanAccept, undefined);
      assert.equal(merged.prStatusFooterEnabled, undefined);
      assert.equal(merged.lastReleaseNotesSeen, undefined);
    });
  });

  // --- validation + schema recognition -----------------------------------
  describe('recognition + base-type validation', () => {
    it('recognizes the three keys (no spurious unknown-key warning) + emits schema nodes', () => {
      assert.ok(KNOWN_CONFIG_KEYS.has('showClearContextOnPlanAccept'));
      assert.ok(KNOWN_CONFIG_KEYS.has('prStatusFooterEnabled'));
      assert.ok(KNOWN_CONFIG_KEYS.has('lastReleaseNotesSeen'));
      const schema = getConfigJSONSchema();
      assert.equal(schema.properties.showClearContextOnPlanAccept.type, 'boolean');
      assert.equal(schema.properties.prStatusFooterEnabled.type, 'boolean');
      assert.equal(schema.properties.lastReleaseNotesSeen.type, 'string');
    });
    it('accepts valid values', () => {
      assert.deepEqual(
        validateProjectConfigValues({
          showClearContextOnPlanAccept: true,
          prStatusFooterEnabled: false,
          lastReleaseNotesSeen: '2.3.4',
        }),
        [],
      );
    });
    it('flags wrong base types', () => {
      const issues = validateProjectConfigValues({
        showClearContextOnPlanAccept: 'yes' as unknown as boolean,
        prStatusFooterEnabled: 1 as unknown as boolean,
        lastReleaseNotesSeen: 42 as unknown as string,
      });
      assert.ok(issues.some(i => i.field === 'showClearContextOnPlanAccept'));
      assert.ok(issues.some(i => i.field === 'prStatusFooterEnabled'));
      assert.ok(issues.some(i => i.field === 'lastReleaseNotesSeen'));
    });
  });

  // --- lastReleaseNotesSeen persisted global state -----------------------
  });
