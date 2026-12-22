import * as fs from 'fs';
import * as path from 'path';
import { projectStateDir } from '../reference-journal';

/**
 * Maximum number of pre-edit snapshots kept per file. Older `.bak` snapshots
 * beyond this are pruned so a long editing session cannot grow the history dir
 * without bound. Parity: the reference's pre-edit file-history recovery buffer.
 */
export const FILE_HISTORY_MAX_SNAPSHOTS = 20;

/**
 * Write a pre-edit snapshot of a file's original content to
 * `projects/<cwd-slug>/file-history/<name>.<timestamp>.bak` in AMI's config folder (never inside the project, where a
 * snapshot of renamed code would show up in searches and in git status) BEFORE a destructive write,
 * so a bad edit can be recovered/undone. Best-effort: any failure (permissions,
 * missing dir) is swallowed — the snapshot is a safety net and must never fail
 * the edit itself.
 *
 * This is the single canonical implementation shared by every mutating file tool
 * (`file_edit`, `notebook_edit`) — do not re-implement per tool.
 */
export async function trackFileHistory(
  filePath: string,
  originalContent: string,
  cwd: string,
): Promise<void> {
  try {
    const historyDir = projectStateDir(cwd, 'file-history');
    await fs.promises.mkdir(historyDir, { recursive: true });

    const timestamp = Date.now();
    const safeName = path.basename(filePath).replace(/[^a-zA-Z0-9.-]/g, '_');
    const historyFile = path.join(historyDir, `${safeName}.${timestamp}.bak`);

    await fs.promises.writeFile(historyFile, originalContent, 'utf-8');

    const prefix = safeName + '.';
    const entries = await fs.promises.readdir(historyDir);
    const matches = entries.filter(e => e.startsWith(prefix) && e.endsWith('.bak')).sort();
    if (matches.length > FILE_HISTORY_MAX_SNAPSHOTS) {
      for (const old of matches.slice(0, matches.length - FILE_HISTORY_MAX_SNAPSHOTS)) {
        await fs.promises.unlink(path.join(historyDir, old)).catch(() => {});
      }
    }
  } catch { /* non-critical, don't fail the edit */ }
}
