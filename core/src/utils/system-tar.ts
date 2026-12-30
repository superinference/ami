/**
 * The `tar` that unpacks what AMI downloads. On Windows that is the one the system ships: a GNU tar
 * from Git, found first on PATH, reads `C:\\…` as a remote host and fails.
 */
export function systemTar(platform: NodeJS.Platform = process.platform, env: NodeJS.ProcessEnv = process.env): string {
  return platform === 'win32' ? `${env.SystemRoot || env.SYSTEMROOT || 'C:\\Windows'}\\System32\\tar.exe` : 'tar';
}
