# SyncLite Node.js N-API Package Distribution

This document describes the dual-mode npm packaging system for SyncLite Node.js N-API bindings.

Applications consume `synclite` from npm, which declares matching native
packages as optional dependencies. Publish all platform packages and the main
package from the same release. Use the guarded `npm run publish:release`
command below; it checks all expected tarballs and publishes the main package
last.
The [sample guide](../../synclite-code-samples/nodejs/README.md) also retains
bundled-release testing. Android applications consume the Maven Central AAR
`io.synclite:synclite-android:1.2.0`, not an Android Node addon.

## Architecture Overview

The packaging follows the standard **npm optional-dependencies pattern** used by projects like `sqlite3`, `canvas`, and other native modules:

```
Main Package (synclite@1.2.0)
│
├─ Includes: synclite.js, synclite.d.ts, index.js, index.d.ts, README.md
├─ Optional Dependencies:
│  ├─ @synclite/native-win32-x64-msvc@<version>
│  ├─ @synclite/native-linux-x64-gnu@<version>
│  ├─ @synclite/native-linux-arm64-gnu@<version>
│  └─ ... (10 platforms total)
│
└─ Loading Strategy (index.js):
   1. Try local .node file (synclite.js loads index.js → resolves platform-specific addon)
   2. Fall back to optional dependency package @synclite/native-{platform}
   3. Bundled binaries load without rebuild on target platform
```

Platform-specific packages are **scoped** (`@synclite/*`) and only contain:
- A single `.node` file for their platform
- `index.js` (the N-API binding interface)
- Matching DuckDB runtime (`duckdb.dll` on Windows, `libduckdb.so` on Linux)
- Minimal metadata

## Maintainer Packing & Publishing

### 1. Build binaries for all platforms (or your subset)

```bash
cd synclite-logger-rust/nodejs

# Build for current platform
npm run build

# Or build cross-platform (requires Zig/cross-compile toolchain)
npm run build:linux:x64
npm run build:linux:arm64
# ... repeat for each target platform
```

This creates `.node` files like:
- `index.win32-x64-msvc.node`
- `index.linux-x64-gnu.node`
- `index.linux-arm64-gnu.node`

### 2. Pack into distribution tarballs

Linux packages must be packed on Linux or WSL with `patchelf` available. The
packer bundles the matching DuckDB shared library and sets `$ORIGIN` runpaths
on the staged addon and library. Missing libraries or mismatched architectures
fail packaging rather than producing an incomplete tarball. Pass the same
`CARGO_TARGET_DIR` used for each build to its packaging command.

**Single-platform pack:**
```bash
npm run pack:offline -- win32-x64-msvc
# Creates: dist/synclite-native-win32-x64-msvc-<version>.tgz
```

**All supported platforms + main package (Linux, with all build outputs in one Cargo target tree):**
```bash
npm run pack:offline:all
# Creates:
#   dist/synclite-<version>.tgz                    (main)
#   dist/synclite-native-win32-x64-msvc-<version>.tgz
#   dist/synclite-native-linux-x64-gnu-<version>.tgz
#   dist/synclite-native-linux-arm64-gnu-<version>.tgz
```

### 3. Publish to npm

Build every platform artifact first, then run the release preflight and publish:

```bash
npm run publish:release -- --dry-run
npm run publish:release
```

The command verifies all native and main tarballs and their package metadata,
uses `npm publish --dry-run` for each, skips versions already published, and
publishes native packages before the main package. This ordering ensures the
main package's optional dependencies can resolve as soon as it is published.
Tarball names are `synclite-native-<platform>-<version>.tgz`; their package
names are `@synclite/native-<platform>`.

## Installation & Usage

### Standard npm install (recommended for end users)

```bash
npm install synclite@1.2.0
```

**What happens:**
1. npm installs `synclite@1.2.0` (main package)
2. npm checks `optionalDependencies` against the current platform
3. If a match exists, npm automatically installs `@synclite/native-{your-platform}@<version>`
4. At runtime, `index.js` tries to load the local platform-specific `.node` file first
5. Falls back to loading the optional dependency package if no local file found

**Result:** A single command, automatic platform detection, no rebuild, no user configuration.

```javascript
const synclite = require('synclite');
```

### Manual cross-platform distribution

For environments where optional dependencies don't work (e.g., monorepos, custom CI):

The main tarball contains the JavaScript loader and type declarations. Native
addons are separate tarballs and must be installed alongside it when using an
internal artifact store. Keep the main and native package versions aligned.

## File Structure

### Main package (`synclite-<version>.tgz`)
```
synclite-1.2.0/
├── package.json                    (lists optionalDependencies)
├── synclite.js                     (ergonomic API wrapper)
├── synclite.d.ts                   (TypeScript definitions)
├── index.js                        (NAPI generated, multi-platform loader)
├── index.d.ts                      (Low-level NAPI types)
└── README.md
```

### Platform-specific package (`synclite-native-win32-x64-msvc-<version>.tgz`)
```
synclite-native-win32-x64-msvc-<version>/
├── package.json                    (@synclite/native-win32-x64-msvc)
├── index.js                        (Same loader as main package)
├── index.d.ts
├── index.win32-x64-msvc.node       (Single platform)
├── duckdb.dll                      (Windows dependency)
├── README.md
└── scripts/
    └── ensure-dlls.js
```

## How Loading Works (index.js)

The `index.js` file is auto-generated by `@napi-rs/cli` and includes platform-aware fallback logic:

```javascript
// Simplified pseudocode
const { platform, arch } = process;

let nativeBinding = null;

// 1. Try local .node file first
const localPath = join(__dirname, `index.${platform}-${arch}-${abi}.node`);
if (existsSync(localPath)) {
  nativeBinding = require(localPath);
}

// 2. Fall back to optional dependency package
if (!nativeBinding) {
  nativeBinding = require(`@synclite/native-${platform}-${arch}-${abi}`);
}

// Export the resolved binding
module.exports = nativeBinding;
```

**Result:** Seamless cross-platform support without user intervention.

## Supported Platforms

The `pack-offline.js` script supports:

| Platform Tag | Platform | Architecture | ABI |
|---|---|---|---|
| `win32-x64-msvc` | Windows | x64 | MSVC |
| `linux-x64-gnu` | Linux | x64 | glibc |
| `linux-arm64-gnu` | Linux | ARM64 | glibc |

Add or remove platforms by editing the `PLATFORM_PACKAGES` array in `pack-offline.js`.

## Customization

### Building only specific platforms

Edit `package.json` scripts or run custom builds:

```bash
# Current platform
npm run build

# Linux x64 (requires cross-compile environment)
npm run build:linux:x64

# Linux ARM64
npm run build:linux:arm64
```

### Changing the package scope

Edit `pack-offline.js`:

```javascript
const PLATFORM_PACKAGE_SCOPE = '@synclite';
const PLATFORM_PACKAGE_NAME = 'native';
```

Then republish under the new scope:
```bash
npm publish --access=public  # For public scopes
```

### Adding platform-specific metadata

Platform packages inherit from `getPlatformPackageJson()` in `pack-offline.js`. Add any npm fields there:

```javascript
function getPlatformPackageJson(platformTag) {
  return {
    name: `${PLATFORM_PACKAGE_SCOPE}/${PLATFORM_PACKAGE_NAME}-${platformTag}`,
    // ... add os, cpu fields if needed:
    os: [platformTag.split('-')[0]],
    cpu: [platformTag.split('-')[1]],
  };
}
```

## Troubleshooting

### "Module not found" or "The specified module could not be found"

1. Check if the `.node` file exists:
   ```bash
   ls node_modules/synclite/*.node
   ls node_modules/@synclite/native-{platform}/*.node
   ```

2. On Windows, verify `duckdb.dll` is present:
   ```bash
  ls node_modules/@synclite/native-win32-x64-msvc/duckdb.dll
   ```

3. Check `npm list` for optional dependencies:
   ```bash
   npm list @synclite/native-${platform}
   ```

### Optional dependency not installed

npm skips optional dependencies if they:
- Don't match your platform (expected behavior)
- Fail to install (check npm logs)

Manually install a specific platform package:
```bash
npm install @synclite/native-linux-x64-gnu@<version>
```

### Cross-platform tarball usage

If using the main tarball with all binaries included, ensure your extraction preserves file permissions (especially on Linux/macOS):

```bash
tar -xzf synclite-1.2.0.tgz --preserve
```

## Development & Testing

### Local testing

Build and pack for current platform:
```bash
npm run build
npm run pack:offline
npm install file:../dist/synclite-1.2.0.tgz
```

Test in a separate sample directory using the release installer or npm.
For registry testing after publishing to a staging registry:
```bash
cd /tmp/test-synclite
npm install /path/to/synclite-1.2.0.tgz
node -e "const {initialize} = require('synclite'); console.log('✓ Loaded successfully');"
```

### CI/CD Integration

No npm publishing workflow is configured in this repository. A release must
build and collect all platform artifacts, then run `npm run publish:release`
from this directory. The script preflights the complete set and publishes the
main package only after the native packages are available.

## References

- [npm Optional Dependencies](https://docs.npmjs.com/cli/v8/configuring-npm/package-json#optionaldependencies)
- [@napi-rs/cli Documentation](https://napi.rs/)
- [Node.js N-API Documentation](https://nodejs.org/api/n_api.html)
- Example projects: `sqlite3`, `canvas`, `better-sqlite3`
