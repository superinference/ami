import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { teamScratchpadNote } from '../src/tools/team';
import { createDefaultTools } from '../src/tools';

// The team scratchpad (<team dir>/memory) is granted prompt-free for the FILE tools only: a shell command that names
// it still asks, because the team dir sits under the sensitive `.ami/` folder (ui#88, a reviewer's
// `mkdir -p …/.ami/teams/<team>/memory && ls -l` prompted under --yolo). The note teammates are given has to say so.
describe('teamScratchpadNote', () => {
  const note = teamScratchpadNote('/work/.ami/teams/t/memory');
  it('names the folder and says it already exists', () => {
    assert.match(note, /\/work\/\.ami\/teams\/t\/memory/);
    assert.match(note, /already exists/i);
  });
  it('points teammates at the file tools and away from the shell', () => {
    assert.match(note, /file_read/);
    assert.match(note, /file_edit/);
    assert.match(note, /do not use the shell/i);
  });
  it('only names file tools that are registered (a teammate that calls an unknown tool wastes a turn)', () => {
    const registered = new Set(createDefaultTools(process.cwd()).getAll().map((tool: { name: string }) => tool.name));
    const named = note.match(/\bfile_[a-z_]+\b/g) ?? [];
    assert.ok(named.length >= 2);
    for (const name of named) assert.ok(registered.has(name), `${name} is not a registered tool`);
  });
  it('no longer promises an unqualified "no permission prompt"', () => {
    assert.doesNotMatch(note, /no permission prompt needed(?!\s+for the file tools)/i);
  });
});
