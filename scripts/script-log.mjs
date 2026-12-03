import { open, mkdtemp } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

export async function logged(name, work) {
  const directory = await mkdtemp(join(tmpdir(), name + '-'));
  const path = join(directory, 'run.log');
  const log = await open(path, 'wx', 0o600);
  const record = async (message) => {
    const line = new Date().toISOString() + ' ' + message + '\n';
    await log.write(line);
    process.stderr.write(line);
  };
  process.stderr.write('Log: ' + path + '\n');
  try {
    await record('Started ' + name);
    await work(record);
    await record('Completed ' + name);
  } catch (error) {
    await record('Failed: ' + (error instanceof Error ? error.message : String(error)));
    process.exitCode = 1;
  } finally {
    await log.close();
    process.stderr.write('Log: ' + path + '\n');
  }
}
