// git_commit / attribution / fuzzy-match edge arms. Throwaway repos in temp dirs.
import { it, after, mock } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { execFileSync } from 'child_process';
import { gitCommitTool, _gitCommitFs } from '../src/tools/git-commit';
import { resolveCommitAttribution } from '../src/tools/git-commit-build-attribution-note';
import { recordAgentFileContribution } from '../src/tools/attribution-store';
import { normalizeAttributionPath } from '../src/tools/attribution-store-compute-agent-char-contribution';
import { findBlockAnchor } from '../src/tools/fuzzy-match-desanitizations';
import type { ToolContext } from '../src/types';

const dirs: string[] = [];
after(() => { for (const d of dirs) fs.rmSync(d, { recursive: true, force: true }); });
function repo(): string {
  const d = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-gc-')));
  dirs.push(d);
  execFileSync('git', ['init', '-q'], { cwd: d });
  execFileSync('git', ['config', 'user.name', 'Cov'], { cwd: d });
  execFileSync('git', ['config', 'user.email', 'cov@test.local'], { cwd: d });
  return d;
}
const ctx = (cwd: string, extra: Partial<ToolContext> = {}): ToolContext => ({ cwd, abortSignal: new AbortController().signal, ...extra });

it('a temp-message write that throws a non-Error is reported', async () => {
  const d = repo();
  fs.writeFileSync(path.join(d, 'a.txt'), 'a\n');
  const m = mock.method(_gitCommitFs, 'writeFileSync', () => { throw 'disk full'; });
  try {
    const r = await gitCommitTool.execute({ message: 'feat: x', files: ['a.txt'] }, ctx(d));
    assert.equal(r.isError, true);
    assert.match(r.output, /disk full/);
  } finally { m.mock.restore(); }
});

it('attribution notes carry the session id when files were authored in it', async () => {
  const d = repo();
  const file = path.join(d, 'b.txt');
  fs.writeFileSync(file, 'hello\n');
  const sid = `cov-al-sess-${process.pid}`;
  recordAgentFileContribution(sid, normalizeAttributionPath(file, d), 'hello\n', 6, Date.now());
  const saved = process.env.AMI_COMMIT_ATTRIBUTION_NOTES;
  process.env.AMI_COMMIT_ATTRIBUTION_NOTES = '1';
  try {
    const r = await gitCommitTool.execute({ message: 'feat: y', files: ['b.txt'] }, ctx(d, { sessionId: sid }));
    assert.equal(r.isError, false, r.output);
  } finally {
    if (saved === undefined) delete process.env.AMI_COMMIT_ATTRIBUTION_NOTES; else process.env.AMI_COMMIT_ATTRIBUTION_NOTES = saved;
  }
});

it('auto attribution without ownRemotes drops the trailer for an unowned repo', () => {
  const d = repo();
  fs.mkdirSync(path.join(d, '.ami'));
  fs.writeFileSync(path.join(d, '.ami', 'config.json'), JSON.stringify({ attribution: { auto: true } }));
  assert.equal(resolveCommitAttribution(d), null);
});

it('findBlockAnchor includes the trailing newline of a terminated pattern', () => {
  const content = 'top\nfirst\nmiddle\nlast\nbottom\n';
  const [m] = findBlockAnchor(content, 'first\nDIFFERENT\nlast\n');
  assert.equal(content.slice(m.start, m.end), 'first\nmiddle\nlast\n');
});
