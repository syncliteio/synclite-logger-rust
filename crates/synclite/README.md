# SyncLite for Rust

**Add background data synchronization to a Rust application without adding a separate service.** SyncLite gives your app a local SQLite or DuckDB database, captures committed changes, and applies them to a destination such as PostgreSQL, SQLite, or DuckDB.

The `synclite-rs` crate includes the logger, durable change capture, background shipper, and embedded consolidator. Your application keeps working against its local database while synchronization runs in the background. No JVM or sidecar process is required.

## Install

```toml
[dependencies]
synclite = { package = "synclite-rs", version = "1" }
```

The crate is imported as `synclite` in Rust code.

## Quick Start

This example syncs a local SQLite device to PostgreSQL. Create the `syncdb` database and `syncschema` schema first; replace the sample connection string with your PostgreSQL credentials:

```rust
use synclite::rusqlite::Connection;
use synclite::{
    DestinationOptions, DeviceType, DstSyncMode, DstType, Result, SyncLiteOptions, Value,
};

fn main() -> Result<()> {
    let db_path = "orders.db";

    synclite::initialize(
        DeviceType::SQLITE,
        "ordersdevice",
        db_path,
        Some(DestinationOptions {
            dst_type: DstType::Postgres,
            dst_connection_string:
                "postgresql://postgres:postgres@localhost:5432/syncdb".into(),
            dst_database: Some("syncdb".into()),
            dst_schema: Some("syncschema".into()),
            dst_sync_mode: DstSyncMode::Consolidation,
        }),
        SyncLiteOptions::default(),
    )?;

    let mut conn = Connection::open(db_path)?;
    conn.execute(
        "CREATE TABLE IF NOT EXISTS orders(id INTEGER PRIMARY KEY, item TEXT)",
        &[],
    )?;
    conn.execute(
        "INSERT INTO orders(id, item) VALUES(?, ?)",
        &[Value::Int(1), Value::Text("notebook".into())],
    )?;
    conn.commit()?;
    conn.flush()?;
    synclite::await_sync(db_path, std::time::Duration::from_secs(30))?;
    conn.close()?;
    Ok(())
}
```

SyncLite also supports SQLite and DuckDB destinations, fan-out to multiple destinations, and configurable sync modes.

## Learn More

- [Rust SDK guide, capabilities, and configuration](https://github.com/syncliteio/synclite-logger-rust#readme)
- [Runnable Rust examples](https://github.com/syncliteio/synclite-logger-rust/tree/main/crates/synclite/examples)
- [SyncLite platform documentation](https://github.com/syncliteio/SyncLite)
