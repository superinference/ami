// config tool: a reset whose write fails, and validators that refuse without a message.
import { it, after } from 'node:test';
import assert from 'node:assert/strict';
import * as fs from 'fs';
import * as os from 'os';
import * as path from 'path';
import { configTool, SUPPORTED_SETTINGS } from '../src/tools/config-tool';
import type { ToolContext } from '../src/types';

const root = fs.mkdtempSync(path.join(os.tmpdir(), 'cov-al-config-'));
after(() => { fs.rmSync(root, { recursive: true, force: true }); });

function project(name: string, cfg?: object): string {
  const dir = path.join(root, name);
  fs.mkdirSync(path.join(dir, '.ami'), { recursive: true });
  if (cfg) fs.writeFileSync(path.join(dir, '.ami', 'config.json'), JSON.stringify(cfg));
  return dir;
}

it('reset to default reports a write failure', async () => {
  const dir = project('ro', { statusLine: 'echo hi' });
  const cfgFile = path.join(dir, '.ami', 'config.json');
  // A directory where the lock lives makes the guarded write fail.
  fs.chmodSync(path.join(dir, '.ami'), 0o555);
  try {
    const r = await configTool.execute!({ action: 'set', key: 'statusLine', value: 'default' }, { cwd: dir } as ToolContext);
    assert.equal(r.isError, true);
    assert.match(r.output, /Error writing config/);
    assert.equal(JSON.parse(fs.readFileSync(cfgFile, 'utf-8')).statusLine, 'echo hi');
  } finally {
    fs.chmodSync(path.join(dir, '.ami'), 0o755);
  }
});

it('a sync validator refusing without a message gets a generic error', async () => {
  const cfg = SUPPORTED_SETTINGS.statusLine;
  const saved = cfg.validateOnWrite;
  cfg.validateOnWrite = () => ({ valid: false });
  try {
    const r = await configTool.execute!({ action: 'set', key: 'statusLine', value: 'echo x' }, { cwd: project('sync') } as ToolContext);
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Invalid value for statusLine.');
  } finally { cfg.validateOnWrite = saved; }
});

it('an async validator refusing without a message gets a generic error', async () => {
  const cfg = SUPPORTED_SETTINGS.statusLine;
  const saved = cfg.asyncValidateOnWrite;
  cfg.asyncValidateOnWrite = async () => ({ valid: false });
  try {
    const r = await configTool.execute!({ action: 'set', key: 'statusLine', value: 'echo x' }, { cwd: project('async') } as ToolContext);
    assert.equal(r.isError, true);
    assert.equal(r.output, 'Invalid value for statusLine.');
  } finally { cfg.asyncValidateOnWrite = saved; }
});
