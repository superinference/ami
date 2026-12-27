// Provider detection helpers: header sanitizing, error-body detail, abort errors,
// diagnostic classification and the connectivity-probe target per provider.
import { describe, it, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import {
  classifyDiscoveryDiagnostic,
  connectivityProbeTarget,
  detectProvider,
  extractErrorDetail,
  isTransientModelListError,
  makeAbortError,
  sanitizeHeaderValue,
} from '../src/model-registry-detect-provider';

const saved = { ...process.env };
afterEach(() => {
  for (const k of ['SUPERINFERENCE_USE_FOUNDRY', 'CLAUDE_CODE_USE_FOUNDRY', 'SI_GEMINI_MODELS_URL']) {
    if (saved[k] === undefined) delete process.env[k];
    else process.env[k] = saved[k];
  }
});

describe('detect-provider helpers', () => {
  it('sanitizeHeaderValue strips CR/LF/NUL and maps a non-string to empty', () => {
    assert.equal(sanitizeHeaderValue('a\r\nb\x00c'), 'abc');
    assert.equal(sanitizeHeaderValue(undefined), '');
  });

  it('extractErrorDetail reads message, then error.message, else nothing', () => {
    assert.equal(extractErrorDetail(null), undefined);
    assert.equal(extractErrorDetail('text'), undefined);
    assert.equal(extractErrorDetail({ message: 'top' }), 'top');
    assert.equal(extractErrorDetail({ message: '  ', error: { message: 'inner' } }), 'inner');
    assert.equal(extractErrorDetail({ message: 5, error: { message: ' ' } }), undefined);
    assert.equal(extractErrorDetail({ error: { message: 7 } }), undefined);
    assert.equal(extractErrorDetail({ error: 'flat' }), undefined);
    assert.equal(extractErrorDetail({}), undefined);
  });

  it('an abort error carries ABORT_ERR and is not transient', () => {
    const e = makeAbortError() as Error & { code?: string };
    assert.equal(e.message, 'Aborted');
    assert.equal(e.code, 'ABORT_ERR');
    assert.equal(isTransientModelListError(e), false);
  });

  it('classifies every diagnostic family', () => {
    assert.equal(classifyDiscoveryDiagnostic(null), 'none');
    assert.equal(classifyDiscoveryDiagnostic('Authentication failed (HTTP 401)'), 'auth');
    assert.equal(classifyDiscoveryDiagnostic('Could not reach x'), 'network');
    assert.equal(classifyDiscoveryDiagnostic('Model list endpoint not found'), 'api');
    assert.equal(classifyDiscoveryDiagnostic('something else'), 'none');
  });

  it('the AMI Foundry toggle selects azure-openai', () => {
    delete process.env.CLAUDE_CODE_USE_FOUNDRY;
    process.env.SUPERINFERENCE_USE_FOUNDRY = '1';
    assert.equal(detectProvider({ apiKey: 'k' } as never), 'azure-openai');
  });
});

describe('connectivityProbeTarget', () => {
  it('google: base URL, env override, default; key header only when set', () => {
    assert.deepEqual(connectivityProbeTarget('google', { baseUrl: 'http://h/v1//', apiKey: 'g\nk' } as never), {
      url: 'http://h/v1/models', headers: { 'x-goog-api-key': 'gk' },
    });
    process.env.SI_GEMINI_MODELS_URL = 'http://override/models';
    assert.deepEqual(connectivityProbeTarget('google', {} as never), { url: 'http://override/models', headers: {} });
    delete process.env.SI_GEMINI_MODELS_URL;
    assert.equal(connectivityProbeTarget('google', {} as never)!.url, 'https://generativelanguage.googleapis.com/v1beta/models');
  });

  it('anthropic: default root and version header, key when set', () => {
    assert.deepEqual(connectivityProbeTarget('anthropic', {} as never), {
      url: 'https://api.anthropic.com/v1/models', headers: { 'anthropic-version': '2023-06-01' },
    });
    const t = connectivityProbeTarget('anthropic', { baseUrl: 'http://a', apiKey: 'k' } as never)!;
    assert.equal(t.url, 'http://a/models');
    assert.equal(t.headers['x-api-key'], 'k');
  });

  it('generic: no base means no target; bearer header when a key is set', () => {
    assert.equal(connectivityProbeTarget('openai', {} as never), undefined);
    assert.deepEqual(connectivityProbeTarget('openai', { baseUrl: 'http://o/' } as never), { url: 'http://o/models', headers: {} });
    assert.deepEqual(connectivityProbeTarget('openai', { baseUrl: 'http://o', apiKey: 'k' } as never), {
      url: 'http://o/models', headers: { Authorization: 'Bearer k' },
    });
  });
});
