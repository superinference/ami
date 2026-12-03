/**
 * Unit tests for migrateDeprecatedModelAlias — catalog-only policy keeps startup
 * migrations from rewriting pinned model ids; the function is an intentional no-op.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { migrateDeprecatedModelAlias } from '../src/reference-journal';

const tmpdirs: string[] = [];
function mkTmp(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'refjrnl-mm-'));
  tmpdirs.push(d);
  return d;
}
function cfgPath(obj: Record<string, unknown>): string {
  const dir = mkTmp();
  const p = path.join(dir, 'config.json');
  fs.writeFileSync(p, JSON.stringify(obj));
  return p;
}
afterEach(() => {
  for (const d of tmpdirs.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});

describe('migrateDeprecatedModelAlias', () => {
  it('does not rewrite deprecated ids (catalog is the allowlist)', async () => {
    const p = cfgPath({ model: 'claude-3-5-sonnet', permissionMode: 'ask' });
    assert.equal(await migrateDeprecatedModelAlias(p), null);
    const after = JSON.parse(fs.readFileSync(p, 'utf8'));
    assert.equal(after.model, 'claude-3-5-sonnet');
    assert.equal(after.permissionMode, 'ask');
  });

  it('is idempotent', async () => {
    const p = cfgPath({ model: 'claude-3-opus' });
    assert.equal(await migrateDeprecatedModelAlias(p), null);
    const before = fs.readFileSync(p, 'utf8');
    assert.equal(await migrateDeprecatedModelAlias(p), null);
    assert.equal(fs.readFileSync(p, 'utf8'), before);
  });

  it('is a no-op when the pinned model is already current', async () => {
    const p = cfgPath({ model: 'claude-sonnet-4-6' });
    assert.equal(await migrateDeprecatedModelAlias(p), null);
    assert.equal(JSON.parse(fs.readFileSync(p, 'utf8')).model, 'claude-sonnet-4-6');
  });

  it('is a no-op when no model is pinned, or the value is not a string', async () => {
    assert.equal(await migrateDeprecatedModelAlias(cfgPath({ permissionMode: 'ask' })), null);
    assert.equal(await migrateDeprecatedModelAlias(cfgPath({ model: 123 })), null);
    assert.equal(await migrateDeprecatedModelAlias(cfgPath({ model: '   ' })), null);
  });

  it('returns null when there is no resolvable global config path', async () => {
    assert.equal(await migrateDeprecatedModelAlias(null), null);
  });

  it('is a no-op when the config file does not exist yet', async () => {
    const p = path.join(mkTmp(), 'absent.json');
    assert.equal(await migrateDeprecatedModelAlias(p), null);
    assert.ok(!fs.existsSync(p));
  });

  it('refuses to rewrite a corrupt settings file and never throws', async () => {
    const dir = mkTmp();
    const p = path.join(dir, 'config.json');
    fs.writeFileSync(p, '{ this is not json');
    let out: unknown;
    await assert.doesNotReject(async () => { out = await migrateDeprecatedModelAlias(p); });
    assert.equal(out, null);
    assert.equal(fs.readFileSync(p, 'utf8'), '{ this is not json');
  });
});