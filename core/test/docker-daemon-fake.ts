/** Stand in for the Docker daemon the bash tool asks before running in a container. */
import { mock } from 'node:test';
import { shellHooks } from '../src/utils/shell';

type Done = (err: Error | null, stdout?: string, stderr?: string) => void;

/** Answer the probe at once: available, or failing with `err`. Returns the spy. */
export function fakeDockerDaemon(err: Error | null = null) {
  return mock.method(shellHooks, 'execFile', ((_file: string, _args: string[], _opts: unknown, done: Done) => {
    done(err, '29.9.3', '');
  }) as unknown as typeof shellHooks.execFile);
}
