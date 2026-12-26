// Commit attribution helpers: a model name that sanitizes to nothing, a journal
// holding only malformed lines, and a managed-policy source that fails closed.
// Temp dirs only; nothing is committed.
import { describe, it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  sanitizeModelName,
  countMemoriesRecalled,
  resolveCommitAttribution,
  CO_AUTHOR_TRAILER,
} from '../src/tools/git-commit-build-attribution-note';
import { journalPathFor } from '../src/reference-journal';
import { resetConfigCache } from '../src/config';

const dirs: string[] = [];
const mk = (p: string) => { const d = fs.mkdtempSync(path.join(os.tmpdir(), p)); dirs.push(d); return d; };
const saved = {
  data: process.env.SUPERINFERENCE_DATA_DIR,
  managed: process.env.SUPERINFERENCE_MANAGED_CONFIG,
  disable: process.env.SUPERINFERENCE_DISABLE_CO_AUTHOR,
};
const restore = (k: string, v: string | undefined) => { if (v === undefined) delete process.env[k]; else process.env[k] = v; };
after(() => {
  restore('SUPERINFERENCE_DATA_DIR', saved.data);
  restore('SUPERINFERENCE_MANAGED_CONFIG', saved.managed);
  restore('SUPERINFERENCE_DISABLE_CO_AUTHOR', saved.disable);
  resetConfigCache();
  for (const d of dirs) fs.rmSync(d, { recursive: true, force: true });
});

describe('attribution note edges', () => {
  it('a model name that strips to nothing is unknown', () => {
    assert.equal(sanitizeModelName('vendor/'), undefined);
    assert.equal(sanitizeModelName('@latest'), undefined);
  });

  it('a journal with only malformed lines recalls no memories', () => {
    process.env.SUPERINFERENCE_DATA_DIR = mk('attr-data-');
    const cwd = mk('attr-cwd-');
    const file = journalPathFor(cwd, 'sess-malformed');
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, '{not json\n\n   \nalso not json\n');
    assert.equal(countMemoriesRecalled(cwd, 'sess-malformed'), 0);
  });

  it('an untrusted managed policy falls back to the default trailer', () => {
    const cwd = mk('attr-managed-');
    const managed = path.join(cwd, 'managed.json');
    fs.writeFileSync(managed, JSON.stringify({ attribution: { commit: 'from managed' } }));
    fs.chmodSync(managed, 0o666); // world-writable → the loader refuses it
    process.env.SUPERINFERENCE_MANAGED_CONFIG = managed;
    delete process.env.SUPERINFERENCE_DISABLE_CO_AUTHOR;
    resetConfigCache();
    assert.equal(resolveCommitAttribution(cwd), CO_AUTHOR_TRAILER);
  });
});
