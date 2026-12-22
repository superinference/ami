import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

// In a recorded walkthrough a yolo session asked "Permission Required file_edit: .ami/skills/count-files.md" when the
// user asked for a custom skill. Skill, agent and command files are content that does nothing until loaded, so under the
// autonomous modes they are written without asking. The rest of .ami/ (settings, hooks, plugins) and the other config
// locations still ask, and a path that only passes through a content folder does not escape the check.
describe('autonomous modes: .ami content folders are writable without a prompt', () => {
  const allowed = [
    '.ami/skills/count-files.md',
    '.ami/skills/count-files/SKILL.md',
    '/repo/.ami/agents/reviewer.md',
    '/home/u/.ami/commands/ship.toml',
  ];
  const stillAsk = [
    '.ami/settings.json',
    '.ami/config.json',
    '.ami/hooks.json',
    '.ami/plugins/x/plugin.json',
    '.ami/skills/../settings.json',
    '.ami/skills',
    '.ami/skills/x/../../hooks.json',
    '.git/hooks/pre-commit',
  ];
  for (const mode of ['auto-allow', 'bypassPermissions'] as const) {
    for (const file_path of allowed) {
      it(`${mode}: file_edit ${file_path} runs without asking`, async () => {
        const pm = new PermissionManager(mode, []);
        assert.equal(await pm.check('file_edit', { file_path, content: 'x' }), 'allow');
      });
    }
    for (const file_path of stillAsk) {
      it(`${mode}: file_edit ${file_path} still asks`, async () => {
        const pm = new PermissionManager(mode, []);
        assert.equal(await pm.check('file_edit', { file_path, content: 'x' }), 'ask');
      });
    }
  }

  it('a bash write into .ami/skills runs; one into .ami/settings.json asks', async () => {
    const pm = new PermissionManager('auto-allow', []);
    assert.equal(await pm.check('bash', { command: "printf 'x' > .ami/skills/count.md" }), 'allow');
    assert.equal(await pm.check('bash', { command: "printf '{}' > .ami/settings.json" }), 'ask');
  });

  it('ask mode still asks for a skill file', async () => {
    const pm = new PermissionManager('ask', []);
    assert.equal(await pm.check('file_edit', { file_path: '.ami/skills/count.md', content: 'x' }), 'ask');
  });
});
