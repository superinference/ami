// A `>` inside single quotes is literal text, not a redirect. The write-target gate in collectWriteTargets matched it
// with a raw regex, so every path argument of a read-only command became a "write target": in a recorded session,
// `git log --stat && git show --format='%h %an <%ae> %s' HEAD` was refused as a "write to bare-repo git-internal path
// HEAD". Single-quoted text is now ignored by that gate; double-quoted text is not, since `"$(cmd > f)"` redirects.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { collectWriteTargets } from '../src/tools/bash-security-extract-command-paths';
import { detectGitInternalWrite } from '../src/tools/bash-security-detect-compound-guards';

describe('a > inside single quotes is not a redirect', () => {
  const readOnly = [
    `git log --oneline --stat && git show --stat --format='%h %an <%ae> %s' HEAD && git status --short`,
    `git log --format='%an <%ae>' -1 HEAD`,
    `git log --format=$'%h\\t<%ae>' -1 HEAD`,
    `grep -n '=>' src/app.ts`,
  ];
  for (const cmd of readOnly) {
    it(`reads, never writes: ${cmd}`, () => {
      assert.deepEqual(collectWriteTargets(cmd), []);
      assert.equal(detectGitInternalWrite(cmd, 'linux').blocked, false);
    });
  }

  it('a real redirect next to a quoted > is still a write', () => {
    assert.ok(collectWriteTargets(`git show --format='<%ae>' HEAD > HEAD`).includes('HEAD'));
    assert.equal(detectGitInternalWrite(`echo 'a>b' > HEAD && git status`, 'linux').blocked, true);
  });

  it('a redirect inside double quotes (a command substitution) is still a write', () => {
    assert.equal(detectGitInternalWrite(`echo "$(echo ref: x > HEAD)" && git status`, 'linux').blocked, true);
  });

  it("a single quote inside double quotes does not open a quoted span", () => {
    assert.equal(detectGitInternalWrite(`echo "it's" > HEAD && git log`, 'linux').blocked, true);
  });

  it('an escaped quote outside quotes does not open a quoted span', () => {
    assert.equal(detectGitInternalWrite(`echo \\' > HEAD && git log \\'`, 'linux').blocked, true);
  });
});

describe('getOutputRedirections and substitution bodies', () => {
  it('finds a redirect inside a double-quoted substitution once, and an unquoted one once', async () => {
    const { getOutputRedirections } = await import('../src/tools/bash-parser-resolve-shell-word');
    assert.deepEqual(getOutputRedirections('echo "$(echo x > HEAD)"'), [{ target: 'HEAD', operator: '>' }]);
    assert.deepEqual(getOutputRedirections('echo $(echo x > HEAD)'), [{ target: 'HEAD', operator: '>' }]);
    assert.deepEqual(getOutputRedirections('echo "$(cat > f)" > f'), [{ target: 'f', operator: '>' }, { target: 'f', operator: '>' }]);
    assert.deepEqual(getOutputRedirections('echo data > "$(mktemp)"'), [{ target: '$(mktemp)', operator: '>' }]);
  });
});

it('finds a quoted substitution nested in an unquoted one', async () => {
  const { getOutputRedirections } = await import('../src/tools/bash-parser-resolve-shell-word');
  assert.deepEqual(getOutputRedirections('echo $(printf "$(echo x > HEAD)")'), [{ target: 'HEAD', operator: '>' }]);
  assert.deepEqual(getOutputRedirections('echo "`echo x > HEAD`"'), [{ target: 'HEAD', operator: '>' }]);
});
