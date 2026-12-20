import { describe, it, after } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as path from 'path';
import * as os from 'os';
import { MAX_WORKTREES } from '../src/worktree-manager';

describe('MAX_WORKTREES', () => {
  it('is 10', () => {
    assert.equal(MAX_WORKTREES, 10);
  });
});

