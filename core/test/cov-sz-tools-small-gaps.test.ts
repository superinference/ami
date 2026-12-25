import { describe, it, after, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import * as net from 'net';
import { parseTaskId } from '../src/tools/task-tracker-emit-task-updated';
import { sendToUdsSocket } from '../src/tools/send-message-send-to-uds-socket';
import { gitIndexMtime } from '../src/workspace-indexer-gitignore-to-ignore-globs';
import { orderSemver } from '../src/version';
import { rehydrateAgentRegistry, uniqueAgentName, resetAgentRegistry, agentNameRegistry, agentCwdRegistry } from '../src/tools/task-agent-registry';
import { agentRegistryPath } from '../src/tools/task-link-child-abort-to-parent';
import { resolveSkillTarget, skillBaseDir } from '../src/tools/skill-resolve-skill-target';
import type { SkillDefinition } from '../src/skills';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-sz-tools-'));
after(() => fs.rmSync(root, { recursive: true, force: true }));

describe('parseTaskId', () => {
  it('rejects a digit string past the safe-integer range', () => {
    assert.equal(parseTaskId('99999999999999999999'), null);
    assert.equal(parseTaskId(' 42 '), 42);
  });
});

describe('sendToUdsSocket', () => {
  it('does not double a trailing newline', async () => {
    const sock = path.join(root, 'u.sock');
    const chunks: string[] = [];
    const server = net.createServer((c) => { c.on('data', (d) => chunks.push(String(d))); });
    await new Promise<void>((r) => server.listen(sock, r));
    try {
      await sendToUdsSocket(sock, 'line\n');
      await new Promise((r) => setTimeout(r, 20));
      assert.equal(chunks.join(''), 'line\n');
    } finally {
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('gitIndexMtime', () => {
  it('is null when .git/index is not a regular file', () => {
    const repo = path.join(root, 'repo');
    fs.mkdirSync(path.join(repo, '.git', 'index'), { recursive: true });
    assert.equal(gitIndexMtime(repo), null);
  });
});

describe('orderSemver', () => {
  it('a longer prerelease list with an equal prefix sorts after the shorter one', () => {
    assert.equal(orderSemver('1.0.0-alpha.1', '1.0.0-alpha'), 1);
    assert.equal(orderSemver('1.0.0-alpha', '1.0.0-alpha.1'), -1);
  });
});

describe('task agent registry', () => {
  afterEach(() => resetAgentRegistry());
  it('rehydrates a persisted registry that has no cwds section', () => {
    const cwd = path.join(root, 'proj');
    const file = agentRegistryPath(cwd);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, JSON.stringify({ names: { dev: 'agent-1' } }));
    rehydrateAgentRegistry(cwd);
    assert.equal(agentNameRegistry.get('dev'), 'agent-1');
    assert.equal(agentCwdRegistry.size, 0);
  });
  it('uniqueAgentName skips live suffixes and reclaims a dead one', () => {
    agentNameRegistry.set('w', 'a1');
    agentNameRegistry.set('w-2', 'a2');
    agentNameRegistry.set('w-3', 'a3');
    assert.equal(uniqueAgentName('w', () => false), 'w-4');
    assert.equal(uniqueAgentName('w', (id) => id === 'a3'), 'w-3');
    assert.equal(uniqueAgentName('w'), 'w-4');
  });
});

describe('skill target helpers', () => {
  const skill = { name: 'x', filePath: 'x/' } as unknown as SkillDefinition;
  it('a namespaced name with an empty bare part does not resolve', () => {
    const manager = { getSkill: () => undefined } as never;
    assert.deepEqual(resolveSkillTarget('plugin:', manager), { skill: null, canonicalName: 'plugin:' });
  });
  it('a path whose directory is "." has no base dir', () => {
    assert.equal(skillBaseDir(skill), null);
    assert.equal(skillBaseDir({ ...skill, filePath: '/s/k/SKILL.md' } as SkillDefinition), '/s/k');
  });
});
