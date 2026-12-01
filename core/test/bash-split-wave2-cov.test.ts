/**
 * Coverage for bash.ts split wave 2 (hooks, command prelude, execute chunk).
 */
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { _bashHooks, _resetPluginHintSessionForTest, _pluginHintSession } from '../src/tools/bash-hooks';
import {
  bashPreflightBlock,
  detectGitCommitKind,
  isSilentBashCommand,
  processPluginHints,
  resolveWorkingDirectory,
} from '../src/tools/bash-command-prelude';
import { executeBashTool } from '../src/tools/bash-execute';
import type { ToolContext } from '../src/types';

describe('bash split wave 2', () => {
  it('smoke', () => {
    assert.equal(detectGitCommitKind('git commit --amend -m x'), 'amended');
    assert.ok(typeof _bashHooks.classify('echo hi') === 'string');
  });
});
