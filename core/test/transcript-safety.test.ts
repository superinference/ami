import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { TRANSCRIPT_FILE_EXTENSION } from '../src/session';

describe('TRANSCRIPT_FILE_EXTENSION', () => {
  it('equals .jsonl', () => {
    assert.equal(TRANSCRIPT_FILE_EXTENSION, '.jsonl');
  });
});

