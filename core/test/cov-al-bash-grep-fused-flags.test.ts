/**
 * grep/rg/jq file operands behind fused pattern/program flags. A file named after a fused
 * `--regexp=`/`-e<pat>`/`--file=`/`-f<file>` flag, or after a bare `--color`,
 * must still be extracted as a path; before the fix it was mistaken for the
 * regex and never reached path validation. Commands are only parsed.
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { extractCommandPaths } from '../src/tools/bash-security-extract-command-paths';

describe('grep fused pattern flags', () => {
  const cases: Array<[string, string[]]> = [
    ['grep --regexp=secret /etc/shadow', ['/etc/shadow']],
    ['grep -esecret /etc/shadow', ['/etc/shadow']],
    ['grep --file=pats /etc/shadow', ['/etc/shadow']],
    ['grep -fpats /etc/shadow', ['/etc/shadow']],
    ['rg -esecret /etc/shadow', ['/etc/shadow']],
    ['grep -ie secret /etc/shadow', ['/etc/shadow']],
    ['grep --color secret /etc/shadow', ['/etc/shadow']],
    ['grep --color=always secret /etc/shadow', ['/etc/shadow']],
    ['grep -m5 secret /etc/shadow', ['/etc/shadow']],
    ['grep -m 5 secret /etc/shadow', ['/etc/shadow']],
    ['grep --max-count 5 secret /etc/shadow', ['/etc/shadow']],
    ['grep -in secret /etc/shadow', ['/etc/shadow']],
    ['grep -e x -- /etc/shadow', ['/etc/shadow']],
    ['grep -r secret', ['.']],
    ['jq --from-file=prog.jq /etc/shadow', ['/etc/shadow']],
    ['jq -f prog.jq /etc/shadow', ['/etc/shadow']],
  ];
  for (const [cmd, want] of cases) {
    it(cmd, () => assert.deepEqual(extractCommandPaths(cmd), want));
  }
});
