import { findOnPath } from './which';

/**
 * The external programs AMI points the agent at for media it cannot open itself: ffmpeg pulls frames out
 * of a video, ImageMagick converts and transforms images. Found by a PATH lookup that runs nothing
 * (PATHEXT on Windows), with the command a person would run to install each on this OS.
 */
export const MEDIA_TOOL_IDS = ['ffmpeg', 'imagemagick'] as const;
export type MediaToolId = typeof MEDIA_TOOL_IDS[number];

export interface MediaTool {
  id: MediaToolId;
  label: string;
  /** The binary found, or null. */
  path: string | null;
  /** The command to call it by on this OS. */
  command: string;
  /** How to install it on this OS. */
  install: string;
}

/** The binary names each tool goes by on a platform, best first. Windows' convert.exe is a disk tool, not ImageMagick. */
export function mediaToolCommands(id: MediaToolId, platform: NodeJS.Platform = process.platform): string[] {
  if (id === 'ffmpeg') return ['ffmpeg'];
  return platform === 'win32' ? ['magick'] : ['magick', 'convert'];
}

/** The install command for a tool on a platform. */
export function mediaToolInstallHint(id: MediaToolId, platform: NodeJS.Platform = process.platform): string {
  const pkg = id === 'ffmpeg' ? { brew: 'ffmpeg', winget: 'Gyan.FFmpeg', apt: 'ffmpeg', dnf: 'ffmpeg-free', pacman: 'ffmpeg' }
    : { brew: 'imagemagick', winget: 'ImageMagick.ImageMagick', apt: 'imagemagick', dnf: 'ImageMagick', pacman: 'imagemagick' };
  switch (platform) {
    case 'darwin': return `brew install ${pkg.brew}`;
    case 'win32': return `winget install ${pkg.winget}`;
    default: return `apt install ${pkg.apt} (Debian/Ubuntu), dnf install ${pkg.dnf} (Fedora), pacman -S ${pkg.pacman} (Arch)`;
  }
}

/** One media tool as found on this machine. */
export function findMediaTool(id: MediaToolId, env: NodeJS.ProcessEnv = process.env, platform: NodeJS.Platform = process.platform): MediaTool {
  const commands = mediaToolCommands(id, platform);
  for (const command of commands) {
    const found = findOnPath(command, env);
    if (found) return { id, label: id === 'ffmpeg' ? 'ffmpeg' : 'ImageMagick', path: found, command, install: mediaToolInstallHint(id, platform) };
  }
  return { id, label: id === 'ffmpeg' ? 'ffmpeg' : 'ImageMagick', path: null, command: commands[0]!, install: mediaToolInstallHint(id, platform) };
}

/** Quote a path for the shell the agent's bash tool runs on this platform. */
export function quoteForShell(value: string, platform: NodeJS.Platform = process.platform): string {
  return platform === 'win32' ? `"${value.replace(/"/g, '""')}"` : `'${value.replace(/'/g, `'\\''`)}'`;
}
