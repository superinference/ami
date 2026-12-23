import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import {
  normalizePermissionMode,
  PERMISSION_MODE_ALIASES,
  PERMISSION_MODES,
  type PermissionMode,
} from '../src/permissions';

// ---------------------------------------------------------------------------
// Fix 1: normalizePermissionMode accepts the reference's `default` wire name and
//        other non-canonical spellings (additive acceptance).
//
// RED (revert fix): drop the alias lookup in normalizePermissionMode (restore
//   `if (m === 'dontAsk') return 'deny-all'; return includes(m) ? m : null;`).
//   `normalizePermissionMode('default')` then returns null → these assertions fail.
// GREEN: with the alias table it returns 'ask'.
// ---------------------------------------------------------------------------
describe('normalizePermissionMode — the reference wire-name + alias parity', () => {
  it("maps the reference's `default` mode to AMI's `ask` (not null)", () => {
    // Discriminator: the OLD code returned null here; the fix returns 'ask'.
    assert.equal(normalizePermissionMode('default'), 'ask');
  });

  it('accepts case-insensitive / kebab spellings of the mixed-naming modes', () => {
    assert.equal(normalizePermissionMode('acceptedits'), 'acceptEdits');
    assert.equal(normalizePermissionMode('accept-edits'), 'acceptEdits');
    assert.equal(normalizePermissionMode('bypass-permissions'), 'bypassPermissions');
    assert.equal(normalizePermissionMode('BYPASSPERMISSIONS'), 'bypassPermissions');
    assert.equal(normalizePermissionMode('denyall'), 'deny-all');
    assert.equal(normalizePermissionMode('autoallow'), 'auto-allow');
    assert.equal(normalizePermissionMode('plan-mode'), 'plan');
    assert.equal(normalizePermissionMode('normal'), 'ask');
    assert.equal(normalizePermissionMode('interactive'), 'ask');
  });

  it('trims whitespace before matching aliases', () => {
    assert.equal(normalizePermissionMode('  default  '), 'ask');
  });

  it('still accepts every canonical mode unchanged (no regression)', () => {
    for (const m of PERMISSION_MODES) assert.equal(normalizePermissionMode(m), m);
  });

  it('preserves the legacy dontAsk → deny-all mapping (exact camel spelling)', () => {
    assert.equal(normalizePermissionMode('dontAsk'), 'deny-all');
  });

  it('still rejects genuinely unknown strings (no silent widening)', () => {
    assert.equal(normalizePermissionMode('bogus'), null);
    assert.equal(normalizePermissionMode(''), null);
    assert.equal(normalizePermissionMode('allow-everything'), null);
  });

  it('every alias target is a real canonical mode (table integrity)', () => {
    for (const target of Object.values(PERMISSION_MODE_ALIASES)) {
      assert.ok(
        (PERMISSION_MODES as readonly string[]).includes(target),
        `alias target ${target} must be a canonical mode`,
      );
    }
  });

  it('no alias key collides with a canonical mode name (canonical wins first)', () => {
    for (const key of Object.keys(PERMISSION_MODE_ALIASES)) {
      assert.ok(
        !(PERMISSION_MODES as readonly string[]).includes(key),
        `alias key ${key} must not shadow a canonical mode`,
      );
    }
  });
});

// ---------------------------------------------------------------------------
// Fix 2: cyclePermissionMode — the reference shift-tab mode cycle parity.
//
// RED (revert fix): delete cyclePermissionMode / PERMISSION_MODE_CYCLE. The
//   import fails to resolve and the whole suite errors (red). Alternatively,
//   break the ordering (e.g. return current) and the order assertions fail.
// GREEN: the cycle advances default → acceptEdits → plan → default.
// ---------------------------------------------------------------------------
