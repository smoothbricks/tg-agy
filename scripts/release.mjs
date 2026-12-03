#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import { createHash } from 'node:crypto';
import { readFile, writeFile } from 'node:fs/promises';
import { basename, join } from 'node:path';
import { fileURLToPath } from 'node:url';
import { logged } from './script-log.mjs';

await logged('tg-agy-release', async (record) => {
  const root = fileURLToPath(new URL('../', import.meta.url));
  const manifest = JSON.parse(await readFile(join(root, 'package.json'), 'utf8'));
  const tag = 'v' + manifest.version;
  if (process.env.GITHUB_REF !== 'refs/tags/' + tag)
    throw new Error('The release tag must match the package version');
  const head = execFileSync('git', ['rev-parse', 'HEAD'], { cwd: root, encoding: 'utf8' }).trim();
  execFileSync('git', ['merge-base', '--is-ancestor', head, 'origin/main'], { cwd: root });
  const folder = join(root, 'artifacts');
  const proof = JSON.parse(await readFile(join(folder, 'package-proof.json'), 'utf8'));
  if (proof.name !== manifest.name || proof.version !== manifest.version || proof.source !== head)
    throw new Error('The package proof does not match this source commit');
  if (typeof proof.archive !== 'string' || basename(proof.archive) !== proof.archive || !proof.archive.endsWith('.tgz'))
    throw new Error('The archive filename is invalid');
  const archive = join(folder, proof.archive);
  const sha = createHash('sha256').update(await readFile(archive)).digest('hex');
  const checksum = await readFile(join(folder, 'SHA256SUMS'), 'utf8');
  if (sha !== proof.sha256 || checksum !== sha + '  ' + proof.archive + '\n')
    throw new Error('The release checksum does not match the verified archive');
  const notes = join(folder, 'release-notes.md');
  await writeFile(notes, [
    'Standalone Antigravity ACP adapter for tg-cli.', '',
    'Download the archive and SHA256SUMS, verify the checksum, then install:', '',
    '```sh', 'npm install --global ./' + proof.archive,
    'tg-agy doctor', 'tg-agy install',
    'tg-agy run --connect --cwd /absolute/path/to/project', '```', '',
    'Requires Node 22+, official authenticated Agy, and tg-cli with tg-extension/v1 and presence support.',
    'Cowshed and the codebase monorepo are not required.', '',
    'The hosted checks cover Linux/macOS and the packaged Node command. They do not claim a live authenticated model or Telegram smoke.',
    'See the README for consent, native question receipts, and compatibility limits.', '',
  ].join('\n'));
  await record('Publishing verified ' + tag + ' from ' + head);
  const args = ['release', 'create', tag, archive, join(folder, 'SHA256SUMS'),
    join(folder, 'package-proof.json'), '--verify-tag', '--title', tag, '--notes-file', notes];
  if (manifest.version.includes('-')) args.push('--prerelease');
  execFileSync('gh', args, { cwd: root, stdio: 'inherit', timeout: 120000 });
});
