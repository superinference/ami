// file_read of any file under /etc, /usr, /var, /opt (and the other system directories) was refused in every mode as
// "a protected system or credential path", while `cat` of the same file ran in yolo: /etc/resolv.conf for a DNS
// question, /usr/include for a header. Files there are now ordinary out-of-workspace reads (ask first in the
// prompting modes, granted in yolo), except those that hold secrets, which stay refused, as do /proc, /sys and /dev.
import { describe, it } from 'node:test';
import * as assert from 'node:assert/strict';
import { PermissionManager } from '../src/permissions';

describe('classifyReadAccess for system files', () => {
  const pm = new PermissionManager('auto-allow', []);
  const readable = ['/etc/resolv.conf', '/etc/hostname', '/etc/os-release', '/etc/ssh/ssh_config', '/usr/include/stdio.h',
    '/usr/share/doc/bash/README', '/opt/app/README', '/var/log/syslog', '/lib/os-release', '/sbin/ldconfig'];
  for (const p of readable) {
    it(`readable after asking: ${p}`, () => assert.equal(pm.classifyReadAccess(p, '/tmp'), 'prompt'));
  }
  const refused = ['/etc', '/usr', '/etc/shadow', '/etc/shadow-', '/etc/gshadow', '/etc/passwd', '/etc/sudoers',
    '/etc/sudoers.d/admins', '/etc/ssh/ssh_host_ed25519_key', '/etc/ssh/ssh_host_rsa_key', '/etc/ssl/private/server.pem',
    '/etc/pki/tls/private/x', '/etc/krb5.keytab', '/etc/NetworkManager/system-connections/home.nmconnection',
    '/etc/wpa_supplicant/wpa_supplicant.conf', '/etc/kubernetes/admin.conf', '/etc/rancher/k3s/k3s.yaml',
    '/var/run/secrets/kubernetes.io/serviceaccount/token', '/var/lib/sss/db/cache', '/etc/security/opasswd',
    '/proc/self/environ', '/proc/cpuinfo', '/sys/class/net', '/dev/sda', '/boot/vmlinuz', '/etc/app/server.key'];
  for (const p of refused) {
    it(`still refused: ${p}`, () => assert.equal(pm.classifyReadAccess(p, '/tmp'), 'deny'));
  }
  it('a directory or a glob under a readable system directory is refused', () => {
    for (const p of ['/etc/ssl', '/etc/ssl/', '/usr/share', '/etc/*', '/etc/ssl/*.pem', '/var/log/{a,b}']) {
      assert.equal(pm.classifyReadAccess(p, '/tmp'), 'deny', p);
    }
  });
  it('a path that walks out of a readable directory into a refused one is refused', () => {
    assert.equal(pm.classifyReadAccess('/etc/../proc/self/environ', '/tmp'), 'deny');
    assert.equal(pm.classifyReadAccess('/usr/../etc/shadow', '/tmp'), 'deny');
  });
});
