#!/usr/bin/env node

const fs = require('node:fs');
const path = require('node:path');
const { spawnSync } = require('node:child_process');

const root = path.resolve(__dirname, '..');
const dist = path.join(root, 'dist');
const manifest = require(path.join(root, 'package.json'));
const version = manifest.version;
const registry = 'https://registry.npmjs.org/';
const platforms = [
  'win32-x64-msvc',
  'linux-x64-gnu',
  'linux-arm64-gnu',
];
const dryRun = process.argv.includes('--dry-run');
const help = process.argv.includes('--help') || process.argv.includes('-h');

function usage() {
  console.log('Build all release tarballs, then run:');
  console.log('  npm run publish:release -- --dry-run');
  console.log('  npm run publish:release');
}

function runNpm(args, captureOutput = false) {
  const result = spawnSync(process.platform === 'win32' ? 'npm.cmd' : 'npm', args, {
    cwd: root,
    encoding: 'utf8',
    shell: process.platform === 'win32',
    stdio: captureOutput ? 'pipe' : 'inherit',
  });
  if (result.error) throw result.error;
  return result;
}

function published(name) {
  const result = runNpm(['view', `${name}@${version}`, 'version', '--json', '--registry', registry], true);
  if (result.status === 0) return true;

  const output = `${result.stdout || ''}\n${result.stderr || ''}`;
  if (/E404|404 Not Found|No match found for version/i.test(output)) return false;
  throw new Error(`Could not check registry status for ${name}@${version}:\n${output}`);
}

if (help) {
  usage();
  process.exit(0);
}

const expectedCargoName = `synclite_node_${version.replace(/\./g, '_')}`;
for (const scriptName of ['build', 'build:linux:x64', 'build:linux:arm64']) {
  if (!manifest.scripts?.[scriptName]?.includes(`--cargo-name ${expectedCargoName}`)) {
    throw new Error(`package.json script "${scriptName}" must use --cargo-name ${expectedCargoName}`);
  }
}

const packages = [
  ...platforms.map(platform => ({
    name: `@synclite/native-${platform}`,
    tarball: path.join(dist, `synclite-native-${platform}-${version}.tgz`),
  })),
  {
    name: manifest.name,
    tarball: path.join(dist, `${manifest.name}-${version}.tgz`),
  },
];

const missing = packages.filter(({ tarball }) => !fs.existsSync(tarball));
if (missing.length > 0) {
  throw new Error(`Missing release tarballs:\n${missing.map(({ tarball }) => `  ${path.relative(root, tarball)}`).join('\n')}\nRun npm run pack:offline:all after building all native targets.`);
}

for (const item of packages) {
  const stat = fs.statSync(item.tarball);
  if (!stat.isFile() || stat.size === 0) {
    throw new Error(`Release tarball is empty or not a file: ${path.relative(root, item.tarball)}`);
  }
}

console.log(`Preflighting ${packages.length} npm packages for version ${version}...`);
for (const { tarball } of packages) {
  const result = runNpm(['publish', tarball, '--access', 'public', '--dry-run', '--registry', registry]);
  if (result.status !== 0) process.exit(result.status || 1);
}

if (dryRun) {
  console.log('Dry run complete; nothing was published.');
  process.exit(0);
}

for (const { name, tarball } of packages) {
  if (published(name)) {
    console.log(`Already published: ${name}@${version}`);
    continue;
  }
  console.log(`Publishing ${name}@${version}...`);
  const result = runNpm(['publish', tarball, '--access', 'public', '--registry', registry]);
  if (result.status !== 0) process.exit(result.status || 1);
}

console.log(`Release ${version} is complete. Native packages were published before the main package.`);
