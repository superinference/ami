// Files in one of AMI's worktrees are project files. Found in a recorded demo: after enter_worktree, editing hello.txt
// in .ami/worktrees/feature-edit/ stopped a yolo session at "Permission Required … Edit file", because every path with
// a .ami component counted as AMI's own configuration. A worktree is a checkout of the project; what is sensitive
// inside it (its .git, its own .ami/ settings) is still sensitive.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import * as path from 'path';
import { PermissionManager } from '../src/permissions';
import { isAgentConfigPath } from '../src/permissions-guards-and-suggestions';
import { pathTouchesSensitiveSafetyPath } from '../src/permissions-permission-verdict';
import { pathWithinAmiWorktree } from '../src/permissions-get-paths-for-permission-check';

const root = path.join(process.cwd(), 'proj');
const wt = (rel: string): string => path.join(root, '.ami', 'worktrees', 'feature-edit', rel);

describe('paths inside an AMI worktree', () => {
  it('reduce to their path within the checkout', () => {
    assert.equal(pathWithinAmiWorktree('/p/.ami/worktrees/feat/src/a.ts'), 'src/a.ts');
    assert.equal(pathWithinAmiWorktree('.ami/worktrees/feat/hello.txt'), 'hello.txt');
    assert.equal(pathWithinAmiWorktree('C:\\p\\.ami\\worktrees\\feat\\a.ts'), 'a.ts');
    assert.equal(pathWithinAmiWorktree('/p/.ami/worktrees/feat'), null, 'the worktree folder itself is not inside it');
    assert.equal(pathWithinAmiWorktree('/p/.ami/settings.json'), null);
    assert.equal(pathWithinAmiWorktree('/p/src/.ami/worktrees'), null);
  });

  it('are not AMI configuration unless they are configuration within the checkout', () => {
    assert.equal(isAgentConfigPath(wt('hello.txt')), false);
    assert.equal(pathTouchesSensitiveSafetyPath(wt('src/app.ts')), false);
    for (const p of [wt('.git'), wt('.ami/settings.json'), wt('.vscode/tasks.json'), path.join(root, '.ami', 'settings.json'),
      path.join(root, '.ami', 'worktrees', 'feature-edit'), wt('.ami/worktrees/inner/.git/hooks/pre-commit')]) {
      assert.equal(isAgentConfigPath(p) || pathTouchesSensitiveSafetyPath(p), true, p);
    }
    assert.equal(isAgentConfigPath(wt('.ami/worktrees/inner/lib.py')), false, 'a worktree of a worktree is a checkout too');
  });

  it('yolo edits a worktree file without asking, and still asks for AMI settings', async () => {
    const pm = new PermissionManager('auto-allow', []);
    assert.equal(await pm.check('file_edit', { file_path: wt('hello.txt'), old_string: 'a', new_string: 'b' }), 'allow');
    assert.equal(await pm.check('bash', { command: `echo hi > ${wt('notes.txt')}` }), 'allow');
    assert.equal(await pm.check('file_edit', { file_path: path.join(root, '.ami', 'settings.json'), old_string: 'a', new_string: 'b' }), 'ask');
    assert.equal(await pm.check('file_edit', { file_path: wt('.git/config'), old_string: 'a', new_string: 'b' }), 'ask');
  });

  it('acceptEdits edits a worktree file without asking, and still asks for its .ami settings', async () => {
    const pm = new PermissionManager('acceptEdits', []);
    assert.equal(await pm.check('file_edit', { file_path: wt('hello.txt'), old_string: 'a', new_string: 'b' }), 'allow');
    assert.equal(await pm.check('file_edit', { file_path: wt('.ami/settings.json'), old_string: 'a', new_string: 'b' }), 'ask');
  });
});
