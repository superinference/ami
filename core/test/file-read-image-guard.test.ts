import { describe, it, before, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { MAX_IMAGE_FILE_BYTES } from '../src/tools/file-read';

describe('MAX_IMAGE_FILE_BYTES', () => {
  it('is 128 MiB', () => {
    assert.equal(MAX_IMAGE_FILE_BYTES, 128 * 1024 * 1024);
  });
});

