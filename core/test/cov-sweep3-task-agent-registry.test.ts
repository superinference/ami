/**
 * Agent registry persistence: write failures are swallowed, a missing or partial
 * snapshot is tolerated, and live entries win over the snapshot.
 */
import { describe, it, afterEach } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import {
  agentCwdRegistry, agentMetaRegistry, agentNameRegistry, agentSessionRegistry,
  persistAgentRegistry, rehydrateAgentRegistry, resetAgentRegistry,
} from '../src/tools/task-agent-registry';
import { agentRegistryPath } from '../src/tools/task-link-child-abort-to-parent';

const tmps: string[] = [];
afterEach(() => {
  resetAgentRegistry();
  for (const d of tmps.splice(0)) fs.rmSync(d, { recursive: true, force: true });
});

function project(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'sweep3-reg-'));
  tmps.push(d);
  return d;
}

describe('agent registry persistence', () => {
  it('never throws when the snapshot cannot be written', () => {
    const cwd = project();
    const file = agentRegistryPath(cwd);
    fs.mkdirSync(file, { recursive: true }); // a directory where the file belongs
    agentNameRegistry.set('a', 't1');
    assert.doesNotThrow(() => persistAgentRegistry(cwd));
    assert.ok(fs.statSync(file).isDirectory());
  });

  it('leaves the maps untouched when there is no snapshot', () => {
    rehydrateAgentRegistry(project());
    assert.equal(agentNameRegistry.size + agentSessionRegistry.size + agentCwdRegistry.size + agentMetaRegistry.size, 0);
  });

  it('accepts a snapshot with missing sections and keeps live entries', () => {
    const cwd = project();
    const file = agentRegistryPath(cwd);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, JSON.stringify({}));
    rehydrateAgentRegistry(cwd);
    assert.equal(agentNameRegistry.size, 0);

    fs.writeFileSync(file, JSON.stringify({
      names: { live: 'old', fresh: 't2' },
      sessions: { t1: 'old-s', t2: 's2' },
      cwds: { t1: '/old', t2: '/c2' },
      meta: { t1: { model: 'old' }, t2: { model: 'm2' } },
    }));
    agentNameRegistry.set('live', 't1');
    agentSessionRegistry.set('t1', 's1');
    agentCwdRegistry.set('t1', '/c1');
    agentMetaRegistry.set('t1', { model: 'm1' });
    rehydrateAgentRegistry(cwd);
    assert.deepEqual(Object.fromEntries(agentNameRegistry), { live: 't1', fresh: 't2' });
    assert.deepEqual(Object.fromEntries(agentSessionRegistry), { t1: 's1', t2: 's2' });
    assert.deepEqual(Object.fromEntries(agentCwdRegistry), { t1: '/c1', t2: '/c2' });
    assert.deepEqual(Object.fromEntries(agentMetaRegistry), { t1: { model: 'm1' }, t2: { model: 'm2' } });
  });
});
