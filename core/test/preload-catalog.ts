import { mkdtempSync, rmSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import { installBakedCatalogForCoreTests } from './helpers/install-baked-catalog';

// Tests, and the code under test, write settings and sessions under the home
// directory. Give every test process an empty one so a run never changes the
// developer's own. Docker keeps its real configuration.
process.env.DOCKER_CONFIG ??= join(homedir(), '.docker');
const home = mkdtempSync(join(tmpdir(), 'ami-core-home-'));
process.env.HOME = home;
// Windows finds the home directory through USERPROFILE.
if (process.platform === 'win32') process.env.USERPROFILE = home;
process.on('exit', () => {
  try { rmSync(home, { recursive: true, force: true }); } catch { /* left for the OS to clear */ }
});

installBakedCatalogForCoreTests();
