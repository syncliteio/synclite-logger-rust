const fs = require('node:fs');
const path = require('node:path');

const version = process.argv[2];
if (!/^\d+\.\d+\.\d+$/.test(version || '')) {
  console.error('Usage: node scripts/sync-release-version.js <major.minor.patch>');
  process.exit(1);
}

const packagePath = path.join(__dirname, '..', 'package.json');
const packageJson = JSON.parse(fs.readFileSync(packagePath, 'utf8'));
packageJson.version = version;
const cargoName = `synclite_node_${version.replace(/\./g, '_')}`;

for (const [name, command] of Object.entries(packageJson.scripts || {})) {
  if (name.startsWith('build') && command.includes('--cargo-name')) {
    packageJson.scripts[name] = command.replace(/--cargo-name\s+\S+/, `--cargo-name ${cargoName}`);
  }
}

fs.writeFileSync(packagePath, `${JSON.stringify(packageJson, null, 2)}\n`);

const cargoPath = path.join(__dirname, '..', '..', 'crates', 'logger', 'bindings-node', 'Cargo.toml');
const cargoToml = fs.readFileSync(cargoPath, 'utf8');
const libNamePattern = /(^\[lib\][\s\S]*?^name\s*=\s*)"[^"]+"/m;
if (!libNamePattern.test(cargoToml)) {
  throw new Error(`Could not update the N-API crate name in ${cargoPath}`);
}
const updatedCargoToml = cargoToml.replace(libNamePattern, `$1"${cargoName}"`);
fs.writeFileSync(cargoPath, updatedCargoToml);
