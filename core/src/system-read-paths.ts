// Which files under system folders may be read, shared by the permission layer and the shell checks.

/**
 * System directories whose files may be READ outside the workspace (asking first in the prompting modes, like any
 * out-of-workspace read): configuration and installed software such as /etc/resolv.conf or /usr/include. Every read
 * under a {@link SYSTEM_DIRECTORIES} entry used to be refused in every mode, while `cat` of the same file ran.
 * /proc, /sys and /dev (process environments and memory, devices), /boot and mounted volumes stay refused, and so do
 * the files matched by {@link SECRET_SYSTEM_READ_PATTERNS}.
 */
export const READABLE_SYSTEM_DIRECTORIES = ['/etc', '/usr', '/opt', '/var', '/lib', '/lib64', '/bin', '/sbin'];

/** System files that hold secrets and stay unreadable (matched against the resolved, case-folded path). */
export const SECRET_SYSTEM_READ_PATTERNS: readonly RegExp[] = [
  /^\/etc\/(?:g?shadow|master\.passwd|security\/opasswd)-?$/,
  /^\/etc\/sudoers(?:\.d)?(?:\/|$)/,
  /^\/etc\/ssh\/ssh_host_[^/]*_key$/,
  /^\/etc\/(?:ssl|pki)\/private(?:\/|$)/,
  /^\/etc\/pki\/[^/]+\/private(?:\/|$)/,
  /\.keytab$/,
  /^\/etc\/networkmanager\/system-connections(?:\/|$)/,
  /^\/etc\/wpa_supplicant(?:\/|\.conf|$)/,
  /^\/etc\/(?:kubernetes|rancher)(?:\/|$)/,
  /^\/var\/(?:run\/)?secrets(?:\/|$)/,
  /^\/var\/lib\/(?:sss|krb5kdc|samba\/private)(?:\/|$)/,
];
