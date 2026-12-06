# SyncLite for Node.js

**Make a local SQLite or DuckDB database sync changes to another database in the background, from your Node.js app.** SyncLite captures committed writes, ships them asynchronously, and applies them to PostgreSQL, SQLite, or DuckDB. The runtime is embedded in the npm package; there is no JVM, sidecar, or separate SyncLite service to deploy.

Install the JavaScript package and let npm choose the matching native runtime:

- `@synclite/native-win32-x64-msvc`
- `@synclite/native-linux-x64-gnu`
- `@synclite/native-linux-arm64-gnu`

## Install

Install from npm:

```text
npm install synclite
```

No Rust toolchain or native rebuild is required on a supported platform.

## Quick Start

This example syncs a local SQLite device to PostgreSQL. Create the `syncdb` database and `syncschema` schema first; replace the sample connection string with your PostgreSQL credentials:

```js
const synclite = require('synclite');

synclite.initialize({
	device_type: 'SQLITE',
	device_name: 'ordersdevice',
	db_path: 'orders.db',
	destination: {
		dst_type: 'POSTGRES',
		dst_connection_string: 'postgresql://postgres:postgres@localhost:5432/syncdb',
		dst_database: 'syncdb',
		dst_schema: 'syncschema',
		dst_sync_mode: 'CONSOLIDATION',
	},
});

const db = synclite.SqliteConnection.open('orders.db');
db.execute('CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, item TEXT)');
db.execute('INSERT INTO orders(id, item) VALUES(?, ?)', [1, 'notebook']);
db.commit();
db.flush();
synclite.awaitSync('orders.db', 30);
db.close();
```

Use an ordered `destinations` array to fan out to
multiple targets; the two forms are mutually exclusive.

The local database remains your application's read/write path. SyncLite
captures committed changes and applies them asynchronously, preserving the
application's ability to keep working while a destination is temporarily
unavailable.

## Platform Package

The main npm package is a JavaScript loader. npm resolves the matching native
optional dependency for supported platforms:

- `@synclite/native-win32-x64-msvc`
- `@synclite/native-linux-x64-gnu`
- `@synclite/native-linux-arm64-gnu`

For an extracted SyncLite platform/runtime release, run the platform-detecting
installer from `sample-apps/nodejs/` instead:

```text
node install-synclite.js
```

It installs `lib/nodejs/synclite-<version>.tgz` and the matching
`lib/nodejs/synclite-native-<platform>-<version>.tgz` without accessing an npm
registry.

## Maintainers

Build the current host's native addon from this directory:

```text
npm install
npm run build
```

This creates an `index.<platform>.node` file, such as
`index.win32-x64-msvc.node`. Package the main loader and the current host's
native artifact with:

```text
npm run pack:offline -- --host
```

Build and package both Linux architectures on Linux or through WSL on Windows:

```text
python scripts/build_linux_packages_launcher.py
```

The Linux build requires native Node.js, npm, Cargo, rustc, Zig, and `patchelf`.
Linux native packages bundle the matching `libduckdb.so` with `$ORIGIN` lookup;
consumers do not need a separate DuckDB installation. When packing an existing
Linux addon manually, run the packer on Linux with the same `CARGO_TARGET_DIR`
used for its build.

From this directory, publish all matching native packages and then the main
package with the guarded release command. It verifies all four tarballs and
the Cargo library name, runs npm's publish dry-run for each tarball, skips
versions already on the registry, and publishes the main package last:

```text
npm run publish:release -- --dry-run
npm run publish:release
```

The main package must be published as well as the three `@synclite/native-*`
packages; consumers install `synclite` and npm resolves the matching native
optional dependency.
