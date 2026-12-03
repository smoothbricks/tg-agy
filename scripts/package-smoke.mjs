#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { mkdtemp, mkdir, readFile, rm, writeFile } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

import { logged } from './script-log.mjs';

await logged('tg-agy-package', async (record) => {
const root = fileURLToPath(new URL('../', import.meta.url));
const artifacts = join(root, 'artifacts');
await mkdir(artifacts, { recursive: true });
await record('Packing the built distribution');
const packed = JSON.parse(execFileSync('npm', ['pack', '--json', '--ignore-scripts', '--pack-destination', artifacts], {
  cwd: root, encoding: 'utf8', stdio: ['ignore', 'pipe', 'pipe'], timeout: 60000,
}));
if (packed.length !== 1) throw new Error('Expected one package archive');
const item = packed[0];
const required = ['package.json', 'LICENSE', 'dist/cli.js', 'dist/index.js', 'dist/generated/schema.js',
  'plugin/plugin.json', 'plugin/hooks.json', 'plugin/scripts/hook.mjs',
  'plugin/skills/tg-reports/SKILL.md', 'schemas/extension-protocol.json'];
const entries = new Set(item.files.map((entry) => entry.path));
for (const path of required) if (!entries.has(path)) throw new Error('Missing published file: ' + path);
for (const path of entries) {
  if (!/^(?:dist\/|plugin\/|schemas\/|docs\/|package\.json$|README\.md$|LICENSE$)/.test(path))
    throw new Error('Unexpected published file: ' + path);
}
const archive = resolve(artifacts, item.filename);
if (dirname(archive) !== artifacts) throw new Error('Unsafe package archive name');
const target = await mkdtemp(join(tmpdir(), 'tg-agy-package-'));
try {
  await record('Installing the archive in an isolated prefix');
  execFileSync('npm', ['install', '--prefix', target, '--ignore-scripts', '--no-audit', '--no-fund', archive], {
    cwd: target, stdio: 'pipe', timeout: 120000,
  });
  const cli = join(target, 'node_modules/@smoothbricks/tg-agy/dist/cli.js');
  const help = execFileSync(process.execPath, [cli, '--help'], {
    cwd: target, encoding: 'utf8', env: { ...process.env, PATH: dirname(process.execPath) },
    stdio: ['ignore', 'pipe', 'pipe'], timeout: 15000,
  });
  if (!help.includes('tg-agy run --connect') || !help.includes('tg-agy install'))
    throw new Error('The installed archive did not expose the command guide');
  const sha256 = createHash('sha256').update(await readFile(archive)).digest('hex');
  await writeFile(join(artifacts, 'SHA256SUMS'), sha256 + '  ' + item.filename + '\n');
  await writeFile(join(artifacts, 'package-proof.json'), JSON.stringify({
    name: item.name, version: item.version, archive: item.filename, sha256,
    source: execFileSync('git', ['rev-parse', 'HEAD'], { cwd: root, encoding: 'utf8' }).trim(),
    node: process.version, installedCommand: 'dist/cli.js --help',
    isolatedNodeOnlyPath: true, files: [...entries].sort(),
  }, null, 2) + '\n');
  process.stdout.write('Verified standalone archive ' + item.filename + ' (' + sha256 + ')\n');
} finally {
  await rm(target, { recursive: true, force: true });
}
});
