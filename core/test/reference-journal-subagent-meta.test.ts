// The file beside a subagent's transcript that names its type and team.
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { subagentMetaPath, writeSubagentMeta } from '../src/reference-journal';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-subagent-meta-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

describe('subagent sidecar', () => {
  it('sits beside the transcript, under the same name', () => {
    assert.equal(subagentMetaPath(path.join('p', 'agent-a.jsonl')), path.join('p', 'agent-a.meta.json'));
  });

  it('is written owner-only, before the transcript or its folder exists', () => {
    const journal = path.join(root, 'subagents', 'agent-a.jsonl');
    writeSubagentMeta(journal, { agentType: 'explore', teamName: 'docs' });
    const file = subagentMetaPath(journal);
    assert.deepEqual(JSON.parse(fs.readFileSync(file, 'utf8')), { agentType: 'explore', teamName: 'docs' });
    if (process.platform !== 'win32') assert.equal(fs.statSync(file).mode & 0o777, 0o600);
  });

  it('stops nothing where it cannot be written', () => {
    const plain = path.join(root, 'plain-file');
    fs.writeFileSync(plain, '');
    assert.doesNotThrow(() => writeSubagentMeta(path.join(plain, 'agent-b.jsonl'), { agentType: 'explore' }));
  });
});
