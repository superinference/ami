import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { formatFile, execHooks, __clearFormatterCache, hasProjectFormatterConfig, getFormatterForExtension } from '../src/formatter';

// Regression: the post-edit auto-format ran `npx prettier --write` with DEFAULT options on
// any .ts/.js/.json/.md file, even in a project with no prettier config. That reflowed whole
// files (single → double quotes, re-wrapped lines) and made the agent's next edit fail on a
// stale read. A formatter with style options must only run when the project chose it.
describe('formatters with style options run only in projects that configure them', () => {
  let dir: string;
  let formatCalls: string[];
  beforeEach(() => {
    dir = fs.mkdtempSync(path.join(os.tmpdir(), 'fmtcfg-'));
    __clearFormatterCache();
    formatCalls = [];
    mock.method(execHooks, 'execSync', () => Buffer.from(''));
    mock.method(execHooks, 'execFileSync', (cmd: string) => { formatCalls.push(cmd); return Buffer.from(''); });
  });
  afterEach(() => { mock.restoreAll(); __clearFormatterCache(); fs.rmSync(dir, { recursive: true, force: true }); });

  it('does not run prettier with no project config', () => {
    assert.deepEqual(formatFile(path.join(dir, 'a.ts'), dir), { formatted: false });
    assert.deepEqual(formatCalls, []);
  });
  it('runs prettier for each way a project can configure it', () => {
    fs.writeFileSync(path.join(dir, '.prettierrc.json'), '{}');
    assert.equal(formatFile(path.join(dir, 'a.ts'), dir).formatted, true);
  });
  it('honours the "prettier" key in package.json but not an unrelated package.json', () => {
    fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: 'x' }));
    assert.equal(formatFile(path.join(dir, 'a.ts'), dir).formatted, false);
    fs.writeFileSync(path.join(dir, 'package.json'), JSON.stringify({ name: 'x', prettier: { singleQuote: true } }));
    assert.equal(formatFile(path.join(dir, 'a.ts'), dir).formatted, true);
  });
  it('finds a config in an ancestor directory', () => {
    fs.writeFileSync(path.join(dir, '.prettierrc'), '{}');
    const sub = path.join(dir, 'src', 'deep');
    fs.mkdirSync(sub, { recursive: true });
    assert.equal(formatFile(path.join(sub, 'a.ts'), dir).formatted, true);
  });
  it('requires the ruff section in pyproject.toml, not just the file', () => {
    fs.writeFileSync(path.join(dir, 'pyproject.toml'), '[project]\nname = "x"\n');
    assert.equal(formatFile(path.join(dir, 'a.py'), dir).formatted, false);
    fs.writeFileSync(path.join(dir, 'pyproject.toml'), '[tool.ruff]\nline-length = 100\n');
    assert.equal(formatFile(path.join(dir, 'a.py'), dir).formatted, true);
  });
  it('still runs formatters with one canonical style (gofmt) without config', () => {
    assert.equal(hasProjectFormatterConfig(getFormatterForExtension('.go')!, path.join(dir, 'a.go')), true);
    assert.equal(formatFile(path.join(dir, 'a.go'), dir).formatted, true);
  });
});
