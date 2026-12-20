import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

// Reproducer for demo-canary issues #69 and #77: under --yolo (auto-allow) an
// exploratory command that only redirects stderr to /dev/null stopped at a
// "Permission Required … Asked every time: Command writes to a system directory"
// prompt (and sat there until the auto-answer timer fired).
describe('auto-allow: a /dev/null redirect is not a system-directory write', () => {
  const commands = [
    'ls -la /tmp/ami-demo-8Dt4G7/.ami/ 2>/dev/null',
    'ls -la /tmp/ami-demo-home-THPp8Q 2>/dev/null || true',
    'cd /tmp/work && grep -rn "x" src >/dev/null 2>&1; echo $?',
  ];
  for (const command of commands) {
    it(`runs without asking: ${command}`, async () => {
      const pm = new PermissionManager('auto-allow', []);
      assert.equal(await pm.check('bash', { command }), 'allow');
      assert.equal(pm.promptsEveryTime('bash', { command }), false);
    });
  }

  it('still asks for a real system-directory write, even in auto-allow', async () => {
    const pm = new PermissionManager('auto-allow', []);
    const command = 'cp notes.txt /etc/hosts';
    assert.equal(pm.promptsEveryTime('bash', { command }), true);
    assert.equal(await pm.check('bash', { command }), 'ask');
  });
});

describe('a benign redirect never hides a real write in the same command', () => {
  const pm = () => new PermissionManager('auto-allow', []);
  const stillAsk = [
    'echo "touch" >> .git/hooks/pre-commit 2>/dev/null',
    'cp evil.json .vscode/tasks.json 2>/dev/null',
    'cat a > .vscode/settings.json 2>&1',
    'echo x >> ~/.bashrc 2>/dev/null',
  ];
  for (const command of stillAsk) {
    it(`asks: ${command}`, async () => {
      assert.equal(await pm().check('bash', { command }), 'ask');
    });
  }
  it('reads of config directories with benign redirects run unprompted', async () => {
    for (const command of ['ls -la .vscode/ 2>/dev/null', 'cat .git/config 2>&1 | head', 'grep -rn x .ami/ >/dev/null 2>&1; echo $?']) {
      assert.equal(await pm().check('bash', { command }), 'allow', command);
    }
  });
});
