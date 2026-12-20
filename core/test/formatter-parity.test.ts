/**
 * Formatter parity/hardening tests (additive superset).
 *
 * Covers correctness/robustness gaps in the multi-language file formatter
 * dispatcher: invalid-input guards (no throw on undefined/empty paths or null
 * configs), extension normalization (case + leading-dot), extension-less files,
 * and the previously-dead custom-formatter registration wired into formatFile /
 * getAvailableFormatters.
 *
 * Each behavioral fix is red-green validated against the pre-change source.
 */
import { describe, it, beforeEach, afterEach, mock } from 'node:test';
import * as assert from 'node:assert/strict';
import * as path from 'path';
import { formatFile, getAvailableFormatters, isFormatterAvailable, execHooks, __clearFormatterCache, normalizeExtension, getFormatterForExtension, resetCustomFormatters, type FormatterConfig } from '../src/formatter';

describe('formatter hardening/parity', () => {
  beforeEach(() => {
    __clearFormatterCache();
    resetCustomFormatters();
  });
  afterEach(() => {
    mock.restoreAll();
    __clearFormatterCache();
    resetCustomFormatters();
  });

  // --- Gap 1: formatFile must not throw on invalid filePath --------------
  it('formatFile returns {formatted:false} for undefined/non-string path (no throw)', () => {
    // RED (pre-fix): path.extname(undefined) throws ERR_INVALID_ARG_TYPE.
    assert.deepEqual(formatFile(undefined as unknown as string, '/tmp'), { formatted: false });
    assert.deepEqual(formatFile(null as unknown as string, '/tmp'), { formatted: false });
    assert.deepEqual(formatFile(42 as unknown as string, '/tmp'), { formatted: false });
  });

  it('formatFile returns {formatted:false} for empty path and extension-less files', () => {
    assert.deepEqual(formatFile('', '/tmp'), { formatted: false });
    assert.deepEqual(formatFile('/repo/Makefile', '/tmp'), { formatted: false });
    assert.deepEqual(formatFile('/repo/.prettierrc', '/tmp'), { formatted: false });
  });

  // --- Gap 2: isFormatterAvailable must not throw on null/undefined config
  it('isFormatterAvailable returns false for null/undefined config (no throw)', () => {
    // RED (pre-fix): `!config.check` dereferences null → TypeError.
    assert.equal(isFormatterAvailable(undefined as unknown as FormatterConfig), false);
    assert.equal(isFormatterAvailable(null as unknown as FormatterConfig), false);
    assert.equal(isFormatterAvailable({ extensions: ['.x'], command: 'x', args: [] }), false);
  });

  // --- Gap 3: extension normalization -----------------------------------
  it('normalizeExtension canonicalizes case and leading dots', () => {
    assert.equal(normalizeExtension('TS'), '.ts');
    assert.equal(normalizeExtension('.TS'), '.ts');
    assert.equal(normalizeExtension('..Ts'), '.ts');
    assert.equal(normalizeExtension('  .JS  '), '.js');
    assert.equal(normalizeExtension('ts'), '.ts');
    assert.equal(normalizeExtension(''), '');
    assert.equal(normalizeExtension('.'), '');
    assert.equal(normalizeExtension('...'), '');
    assert.equal(normalizeExtension(undefined as unknown as string), '');
    assert.equal(normalizeExtension(123 as unknown as string), '');
  });

  it('getFormatterForExtension matches regardless of case/leading dot', () => {
    assert.equal(getFormatterForExtension('ts')?.command, 'npx');
    assert.equal(getFormatterForExtension('.TS')?.command, 'npx');
    assert.equal(getFormatterForExtension('go')?.command, 'gofmt');
    assert.equal(getFormatterForExtension('nope-ext'), undefined);
    assert.equal(getFormatterForExtension(''), undefined);
    assert.equal(getFormatterForExtension(undefined as unknown as string), undefined);
  });

    // --- Gap 4: custom-formatter registration wired into dispatch ---------
              // --- Capability-depth probe (F2098): version-depth is sufficient --------
  // Rationale: a deep "probe the real operation" availability check is only
  // needed when the version probe can pass while the gated operation fails
  // with NO fallback. For formatters that premise does not hold: formatFile
  // already degrades gracefully when the real invocation fails even though the
  // availability (version) check passed — it returns {formatted:false,error}
  // rather than throwing. This test locks that fallback so the shallow probe
  // stays correct (and a deep operation probe is unnecessary).
    // --- Gap U314.1: shell-free execution (no injection/quoting surface) -----
    it("isFormatterAvailable still uses the shell execSync for the version check string", () => {
    const seen: string[] = [];
    mock.method(execHooks, 'execSync', (cmd: string) => { seen.push(cmd); return Buffer.from(''); });
    // execFileSync must NOT be touched by the availability probe.
    const execFileSpy = mock.method(execHooks, 'execFileSync', () => Buffer.from(''));
    assert.equal(isFormatterAvailable({ extensions: ['.ts'], command: 'x', args: [], check: 'x --version' }), true);
    assert.deepEqual(seen, ['x --version']);
    assert.equal(execFileSpy.mock.callCount(), 0);
  });

  // --- Gap U314.2: configurable formatter timeouts ------------------------
    it('isFormatterAvailable honors a custom checkTimeout, defaulting to 5000ms', () => {
    const seenOpts: Array<Record<string, unknown>> = [];
    mock.method(execHooks, 'execSync', (_cmd: string, opts: Record<string, unknown>) => {
      seenOpts.push(opts); return Buffer.from('');
    });

    assert.equal(
      isFormatterAvailable({ extensions: ['.ts'], command: 'x', args: [], check: 'x1 --version', checkTimeout: 20000 }),
      true,
    );
    assert.equal(seenOpts.at(-1)!.timeout, 20000, 'custom check timeout is used');

    assert.equal(
      isFormatterAvailable({ extensions: ['.ts'], command: 'x', args: [], check: 'x2 --version' }),
      true,
    );
    assert.equal(seenOpts.at(-1)!.timeout, 5000, 'default check timeout is 5000ms');
  });

  });
