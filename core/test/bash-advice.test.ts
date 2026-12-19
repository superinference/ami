import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { chainingAdvisory, dedicatedToolAdvisory } from '../src/tools/bash-advice';

// Regression: every `cd <dir> && cmd; echo ---; cmd` result got a "chains 3 commands…"
// note (token noise nudging MORE calls), and shell reads (sed -n / cat / grep) got no
// pointer to the dedicated tools, so the model kept using bash for reads.
describe('chainingAdvisory', () => {
  it('ignores the leading cd and short chains', () => {
    assert.equal(chainingAdvisory('cd /a/b && grep -rn x . ; echo ---; ls'), '');
    assert.equal(chainingAdvisory('make && make test'), '');
    assert.equal(chainingAdvisory('ls'), '');
  });
  it('still notes a genuinely long chain', () => {
    assert.match(chainingAdvisory('a && b && c && d'), /chains 4 commands/);
    assert.match(chainingAdvisory('cd /x && a && b && c && d'), /chains 4 commands/);
  });
});

describe('dedicatedToolAdvisory', () => {
  it('points reads at file_read', () => {
    for (const c of ["sed -n '1,120p' src/a.ts", 'cat src/a.ts', 'head -50 a.ts', 'cd /r && cat a.ts 2>/dev/null | head -20', 'tail -n 20 log.txt']) {
      assert.match(dedicatedToolAdvisory(c), /file_read/, c);
    }
  });
  it('points searches at grep and listings at glob', () => {
    assert.match(dedicatedToolAdvisory('cd /r && grep -rn "foo" src 2>/dev/null | head -20'), /grep tool/);
    assert.match(dedicatedToolAdvisory('rg foo'), /grep tool/);
    assert.match(dedicatedToolAdvisory('ls src'), /glob tool/);
    assert.match(dedicatedToolAdvisory('find . -name "*.ts"'), /glob tool/);
  });
  it('leaves real shell work alone', () => {
    for (const c of ['sed -i s/a/b/ f', 'sed s/a/b/ f', 'git grep foo', 'npm test | tail -20', 'cat <<EOF > f\nx\nEOF',
      'cat a > b', 'ls && rm x', 'grep foo a | wc -l', 'node script.js', 'git log --oneline', 'echo hi']) {
      assert.equal(dedicatedToolAdvisory(c), '', c);
    }
  });
});
