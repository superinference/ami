// User deny and allow rules judge the commands a substitution runs the same way in every rule-evaluated
// mode, whether the substitution is written plainly or inside a here-doc body. Pure checks on command
// strings: nothing here runs a command.
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { PermissionManager, type PermissionMode } from '../src/permissions';

const HEREDOC = 'cat <<EOF\n$(rm x)\nEOF';
const HEREDOC_DASH = 'cat <<-EOF\n\t$(rm x)\n\tEOF';
const BACKTICK_HEREDOC = 'cat <<EOF\n`rm x`\nEOF';
const QUOTED_HEREDOC = "cat <<'EOF'\n$(rm x)\nEOF";
const RULE_MODES: PermissionMode[] = ['ask', 'acceptEdits'];

function withRule(mode: PermissionMode, pattern: string, action: 'allow' | 'deny'): PermissionManager {
  const pm = new PermissionManager(mode);
  pm.addRule({ tool: 'bash', pattern, action });
  return pm;
}

describe('a deny rule reaches substitutions inside an unquoted here-doc body', () => {
  for (const mode of RULE_MODES) {
    for (const command of [HEREDOC, HEREDOC_DASH, BACKTICK_HEREDOC]) {
      it(`${mode}: ${JSON.stringify(command)} is denied like 'cat $(rm x)'`, async () => {
        const pm = withRule(mode, 'rm *', 'deny');
        assert.equal(await pm.check('bash', { command: 'cat $(rm x)' }), 'deny');
        assert.equal(await pm.check('bash', { command }), 'deny');
      });
    }
    it(`${mode}: a quoted here-doc body is text, so the deny rule does not fire on it`, async () => {
      const pm = withRule(mode, 'rm *', 'deny');
      assert.notEqual(await pm.check('bash', { command: QUOTED_HEREDOC }), 'deny');
    });
  }
});

describe('an allow rule does not approve a destructive substitution in acceptEdits', () => {
  for (const mode of RULE_MODES) {
    it(`${mode}: 'cat *' asks for 'cat $(rm x)' and its here-doc form`, async () => {
      const pm = withRule(mode, 'cat *', 'allow');
      assert.equal(await pm.check('bash', { command: 'cat $(rm x)' }), 'ask');
      assert.equal(await pm.check('bash', { command: HEREDOC }), 'ask');
    });
    it(`${mode}: 'cat *' still allows a plain cat and a harmless substitution`, async () => {
      const pm = withRule(mode, 'cat *', 'allow');
      assert.equal(await pm.check('bash', { command: 'cat a.txt' }), 'allow');
      assert.equal(await pm.check('bash', { command: 'cat $(date)' }), 'allow');
    });
  }
});
