/**
 * mTLS trust-store edges: a runtime without tls.getCACertificates, the default
 * (process) execArgv in describeCATrustStore, and a non-Error read failure.
 */
import { describe, it, mock, afterEach } from 'node:test';
import * as assert from 'node:assert/strict';
import tls from 'node:tls';
import fs from 'node:fs';
import { syncBuiltinESMExports } from 'node:module';
import { assembleCATrustStore, describeCATrustStore, getMTLSConfig } from '../src/utils/mtls';

afterEach(() => { mock.restoreAll(); syncBuiltinESMExports(); });

describe('mtls trust store edges', () => {
  it('adds no system certs when the runtime has no getCACertificates', () => {
    const real = tls.getCACertificates;
    (tls as { getCACertificates?: unknown }).getCACertificates = undefined;
    syncBuiltinESMExports();
    try {
      const out = assembleCATrustStore({ NODE_OPTIONS: '--use-system-ca' }, undefined, { rootCertificates: ['ROOT'], execArgv: [] });
      assert.deepEqual(out, ['ROOT']);
    } finally {
      tls.getCACertificates = real;
      syncBuiltinESMExports();
    }
  });

  it('reads the system store from the runtime when no accessor is injected', () => {
    const out = assembleCATrustStore({ NODE_OPTIONS: '--use-system-ca' }, undefined, { rootCertificates: ['ROOT'], execArgv: [] });
    assert.equal(out![0], 'ROOT');
  });

  it('describes the store using the process execArgv when none is injected', () => {
    const d = describeCATrustStore({}, 'CLIENT-CA', { rootCertificates: ['R1'] });
    assert.match(d!, /^2 CA cert\(s\) \[bundled(\+system)?\+client-ca\]$/);
  });

  it('labels a non-Error read failure of a PEM path', () => {
    mock.method(fs, 'readFileSync', () => { throw 'boom-string'; });
    syncBuiltinESMExports();
    assert.throws(
      () => getMTLSConfig({ AMI_CLIENT_CERT: '/sweep3/missing.pem' }),
      /mTLS: failed to read AMI_CLIENT_CERT from "\/sweep3\/missing\.pem": boom-string/,
    );
  });
});
