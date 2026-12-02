/**
 * Quality gate: bash-security.ts split chunks stay ≤1000 lines and the barrel
 * re-exports the public surface unchanged.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'node:fs';
import * as path from 'node:path';
import { resolveCoreSrcSubdir } from './resolve-core-src-path';

const LIMIT = 1000;
const TOOLS = resolveCoreSrcSubdir('tools');

describe('bash-security module split', () => {
  it('barrel file is under the file-size gate (not baselined)', () => {
    const barrel = path.join(TOOLS, 'bash-security.ts');
    const n = fs.readFileSync(barrel, 'utf8').split('\n').length;
    assert.ok(n <= LIMIT, `bash-security.ts barrel: ${n} lines (limit ${LIMIT})`);
  });

  it('every hand-split bash-security-*.ts chunk is ≤1000 lines', () => {
    const over: string[] = [];
    for (const name of fs.readdirSync(TOOLS)) {
      if (!name.startsWith('bash-security-') || !name.endsWith('.ts')) continue;
      const n = fs.readFileSync(path.join(TOOLS, name), 'utf8').split('\n').length;
      if (n > LIMIT) over.push(`${name}: ${n}`);
    }
    assert.deepEqual(over, [], `oversized bash-security chunks: ${over.join(', ')}`);
  });

  it('re-exports validateBashSecurity and stripSafeWrappers from the barrel', async () => {
    const mod = await import('../src/tools/bash-security.js');
    assert.equal(typeof mod.validateBashSecurity, 'function');
    assert.equal(typeof mod.stripSafeWrappers, 'function');
    assert.equal(typeof mod.detectNuclearCommand, 'function');
  });
});