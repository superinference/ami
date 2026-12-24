import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { ProcessManager, capStderrTail, STDERR_TAIL_CAP } from '../src/process-manager';

describe('stderr tail keeps multi-byte characters whole', () => {
  it('a character split across two stderr chunks is not turned into U+FFFD', async () => {
    const pm = new ProcessManager(process.cwd());
    // Write the 3 bytes of "€" in two writes, with a pause between them.
    const cmd = `node -e "process.stderr.write(Buffer.from([0xe2,0x82])); setTimeout(()=>process.stderr.write(Buffer.from([0xac,0x0a])),150)"`;
    const id = pm.spawn(cmd, { cwd: process.cwd() });
    await new Promise<void>((resolve) => {
      const t = setInterval(() => { const e = pm.get(id); if (e && e.status !== 'running') { clearInterval(t); resolve(); } }, 20);
    });
    const stderr = pm.getStderr(id);
    assert.equal(stderr.includes('�'), false, JSON.stringify(stderr));
    assert.match(stderr, /€/);
    pm.cleanup();
  });

  it('the capped tail never starts on half a surrogate pair', () => {
    const text = 'x' + '😀'.repeat(STDERR_TAIL_CAP);
    const capped = capStderrTail(text);
    assert.ok(capped.length <= STDERR_TAIL_CAP);
    const first = capped.charCodeAt(0);
    assert.ok(!(first >= 0xdc00 && first <= 0xdfff));
    assert.equal(capStderrTail('short'), 'short');
  });
});
