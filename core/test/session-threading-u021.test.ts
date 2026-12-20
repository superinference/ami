/**
 * U021 — session.ts transcript-threading + resume parity additions:
 *  - selectNewestLeaf / buildConversationChain: parentUuid-DAG reconstruction
 *    (newest non-sidechain leaf, chronological order, cycle-safe, branch-aware);
 *  - getSessionMessages: includeSystemMessages / limit / offset filtering;
 *  - appendResumeSentinel + NO_RESPONSE_REQUESTED: synthetic assistant sentinel
 *    after a trailing user prompt on resume;
 *  - getSessionDisplayTitle: deterministic fallback chain (summary > defaultTitle >
 *    autonomous > sessionId.slice(0,8));
 *  - SessionManager.regenerateSessionId + parentSessionId lineage round-trip
 *    through save()/list();
 *  - getSessionLockInfo / getAllLockInfo: read-only lock diagnostics.
 */
import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { SessionManager, selectNewestLeaf, buildConversationChain, acquireSessionLock, type Session } from '../src/session';
import type { Message } from '../src/types';
import { asSessionId } from '../src/types';

const tmps: string[] = [];
function mkdir(): string {
  const d = fs.mkdtempSync(path.join(os.tmpdir(), 'ami-u021t-'));
  tmps.push(d);
  return d;
}
after(() => {
  for (const d of tmps) { try { fs.rmSync(d, { recursive: true, force: true }); } catch { /* ignore */ } }
});

function u(uuid: string, parentUuid?: string, extra: Partial<Message> = {}): Message {
  return { role: 'user', content: `m-${uuid}`, uuid, parentUuid, ...extra } as Message;
}

describe('selectNewestLeaf', () => {
  it('returns the last non-sidechain message with no child', () => {
    const msgs = [u('a'), u('b', 'a'), u('c', 'b')];
    assert.equal(selectNewestLeaf(msgs)?.uuid, 'c');
  });

  it('skips sidechain leaves and picks the main-thread leaf', () => {
    const msgs = [
      u('a'),
      u('b', 'a'),
      { role: 'user', content: 'side', uuid: 's1', parentUuid: 'a', isSidechain: true } as Message,
    ];
    assert.equal(selectNewestLeaf(msgs)?.uuid, 'b');
  });

  it('returns undefined for an empty list and for sidechain-only', () => {
    assert.equal(selectNewestLeaf([]), undefined);
    assert.equal(
      selectNewestLeaf([{ role: 'user', content: 'x', uuid: 's', isSidechain: true } as Message]),
      undefined,
    );
  });
});

describe('buildConversationChain', () => {
  it('reconstructs root→leaf order from the newest leaf', () => {
    const msgs = [u('c', 'b'), u('a'), u('b', 'a')]; // out of order on disk
    const chain = buildConversationChain(msgs);
    assert.deepEqual(chain.map(m => m.uuid), ['a', 'b', 'c']);
  });

  it('honours an explicit leafUuid and excludes a divergent branch', () => {
    // a → b → c (main) ; a → d (fork branch)
    const msgs = [u('a'), u('b', 'a'), u('c', 'b'), u('d', 'a')];
    const chain = buildConversationChain(msgs, 'd');
    assert.deepEqual(chain.map(m => m.uuid), ['a', 'd']);
  });

  it('is cycle-safe: a parentUuid cycle returns a partial chain, never loops', () => {
    // a ↔ b cycle
    const msgs = [u('a', 'b'), u('b', 'a')];
    const chain = buildConversationChain(msgs, 'b');
    // walk: b → a → (b already seen) stop → reversed
    assert.deepEqual(chain.map(m => m.uuid), ['a', 'b']);
  });

  it('returns [] when there is no resolvable leaf', () => {
    assert.deepEqual(buildConversationChain([]), []);
    assert.deepEqual(buildConversationChain([u('a')], 'missing'), []);
  });
});

describe('SessionManager.regenerateSessionId + parentSessionId lineage', () => {
  it('records the current session as parent when requested', () => {
    const current = asSessionId('session-parent-1');
    const { id, parentSessionId } = SessionManager.regenerateSessionId({ setCurrentAsParent: true, currentId: current });
    assert.notEqual(id, current);
    assert.equal(parentSessionId, current);
  });

  it('omits parent when not requested or when no currentId given', () => {
    assert.equal(SessionManager.regenerateSessionId().parentSessionId, undefined);
    assert.equal(SessionManager.regenerateSessionId({ setCurrentAsParent: true }).parentSessionId, undefined);
  });

  it('round-trips parentSessionId through save()/load()/list() end to end', () => {
    const dir = mkdir();
    const mgr = new SessionManager(dir, dir);
    const parent = asSessionId('session-old-abc');
    const { id, parentSessionId } = SessionManager.regenerateSessionId({ setCurrentAsParent: true, currentId: parent });
    const session: Session = {
      id,
      parentSessionId,
      messages: [{ role: 'user', content: 'fresh start' } as Message],
      createdAt: new Date().toISOString(),
      updatedAt: new Date().toISOString(),
      provider: { model: 'm', baseUrl: 'b' },
    };
    mgr.save(session);
    assert.equal(mgr.load(String(id))?.parentSessionId, parent);
    const entry = mgr.list().find(e => String(e.id) === String(id));
    assert.equal(entry?.parentSessionId, parent);
  });
});

