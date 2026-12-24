import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { HookManager } from '../src/hooks';

describe('hook environment: the project root', () => {
  it('a command hook sees AMI_PROJECT_DIR and CLAUDE_PROJECT_DIR set to the project root', async () => {
    const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), 'hooks-projdir-')));
    try {
      fs.mkdirSync(path.join(dir, '.ami'), { recursive: true });
      const marker = path.join(dir, 'out.txt');
      fs.writeFileSync(path.join(dir, '.ami', 'hooks.json'), JSON.stringify({
        hooks: [{ event: 'preToolUse', hook: { type: 'command', command: `printf '%s|%s' "$AMI_PROJECT_DIR" "$CLAUDE_PROJECT_DIR" > '${marker}'`, timeout: 5000 } }],
      }));
      const hm = new HookManager();
      hm.setWorkspaceTrusted(true);
      hm.setCwd(dir);
      hm.loadFromFile(dir);
      await hm.executePreToolUse({ messages: [], turnCount: 0, toolName: 'bash', toolInput: { command: 'ls' } });
      assert.equal(fs.readFileSync(marker, 'utf-8'), `${dir}|${dir}`);
    } finally {
      fs.rmSync(dir, { recursive: true, force: true });
    }
  });
});
