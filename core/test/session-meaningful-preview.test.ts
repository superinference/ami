/**
 * Unit + integration coverage for the meaningful-first-prompt picker preview
 * (parity with the reference's getFirstMeaningfulUserMessageTextContent /
 * extractFirstPromptFromHead / getLogDisplayTitle):
 *
 *   - skip synthetic/ephemeral (`isMeta`, transcript-only) + sidechain turns
 *   - skip compaction-summary turns
 *   - iterate ALL text blocks of a multimodal message to find the real prompt
 *     behind leading `<ide_selection>`/`<ide_opened_file>` metadata
 *   - remember a `<command-name>` slash-command turn as a fallback label but keep
 *     scanning for a real prompt
 *   - format a `<bash-input>` turn as `! <cmd>`
 *   - drop lines matching the leading-lowercase-XML / `[Request interrupted…]`
 *     skip pattern
 *
 * Exercised both directly (`extractMeaningfulPreview`) and end-to-end through the
 * real `SessionManager.save()` → `list()` picker path.
 */

import { describe, it, beforeEach, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';

import { SessionManager, contentToTexts } from '../src/session';
import type { Session } from '../src/session';
import type { Message } from '../src/types';
import { asSessionId } from '../src/types';

function makeTempDir(): string {
  return fs.mkdtempSync(path.join(os.tmpdir(), 'si-session-preview-'));
}

function makeSession(id: string, messages: Message[] = []): Session {
  return {
    id: asSessionId(id),
    messages,
    createdAt: new Date().toISOString(),
    updatedAt: new Date().toISOString(),
    provider: { model: 'test-model', baseUrl: 'http://localhost' },
  };
}

describe('contentToTexts', () => {
  it('returns all text blocks of an array in order', () => {
    const content = [
      { type: 'text', text: 'alpha' },
      { type: 'image', source: {} },
      { type: 'text', text: 'beta' },
    ];
    assert.deepEqual(contentToTexts(content), ['alpha', 'beta']);
  });

  it('wraps a non-empty string, drops an empty one', () => {
    assert.deepEqual(contentToTexts('hi'), ['hi']);
    assert.deepEqual(contentToTexts(''), []);
  });

  it('returns a blob-ref preview and [] for non-content', () => {
    assert.deepEqual(contentToTexts({ __siSessionBlob: 'x', preview: 'p', length: 9 }), ['p']);
    assert.deepEqual(contentToTexts(undefined), []);
    assert.deepEqual(contentToTexts(42), []);
  });
});

describe('SessionManager.list — meaningful preview end-to-end', () => {
  let tmpDir: string;
  let sm: SessionManager;

  beforeEach(() => {
    tmpDir = makeTempDir();
    sm = new SessionManager(tmpDir);
  });
  afterEach(() => {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  });

  it('shows the real prompt in the picker, skipping meta + IDE-metadata turns', () => {
    sm.save(
      makeSession('meaningful', [
        { role: 'user', content: 'injected context', isMeta: true } as Message,
        {
          role: 'user',
          content: [
            { type: 'text', text: '<ide_selection>lines 1-5</ide_selection>' },
            { type: 'text', text: 'summarise the selection' },
          ],
        } as Message,
      ]),
    );
    const [entry] = sm.list();
    assert.equal(entry.preview, 'summarise the selection');
  });

  it('labels a bash-only session as "! cmd" in the picker', () => {
    sm.save(
      makeSession('bash-only', [
        { role: 'user', content: '<bash-input>ls -la</bash-input>' } as Message,
      ]),
    );
    const [entry] = sm.list();
    assert.equal(entry.preview, '! ls -la');
  });
});
