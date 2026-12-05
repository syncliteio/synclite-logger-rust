//! Java-style commit-boundary segment auto-switch for the SQLite device.
//!
//! Verifies the (previously dead) `log-segment-switch-log-count-threshold`
//! and `log-segment-switch-duration-threshold-ms` options now drive
//! automatic segment rotation, and that rotation only ever happens on a
//! commit boundary (a transaction is never split across two segments).

use std::path::Path;

use logger_core::record::ArgValue;
use logger_db_sqlite::{SqliteDevice, SqliteDeviceConfig};
use logger_db_traits::DbDevice;
use rusqlite::Connection;
use tempfile::tempdir;

/// Every finalized log segment must end on a commit boundary: the record
/// with the largest `change_number` in a non-empty segment is a COMMIT.
fn assert_commit_boundaries(segment_dir: &Path) -> usize {
    let mut checked = 0;
    for entry in std::fs::read_dir(segment_dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().and_then(|e| e.to_str()) != Some("sqllog") {
            continue;
        }
        let seg = Connection::open(&path).unwrap();
        let count: i64 = seg
            .query_row("SELECT count(*) FROM commandlog", [], |r| r.get(0))
            .unwrap();
        if count == 0 {
            continue;
        }
        let last_sql: String = seg
            .query_row(
                "SELECT sql FROM commandlog ORDER BY change_number DESC LIMIT 1",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(
            last_sql, "COMMIT",
            "segment {:?} does not end on a commit boundary",
            path
        );
        checked += 1;
    }
    checked
}

fn segment_count(segment_dir: &Path) -> usize {
    std::fs::read_dir(segment_dir)
        .unwrap()
        .filter_map(|e| e.ok())
        .filter(|e| e.path().extension().and_then(|x| x.to_str()) == Some("sqllog"))
        .count()
}

#[test]
fn default_log_flush_batch_size_matches_java() {
    let dir = tempdir().unwrap();
    let cfg = SqliteDeviceConfig::new(dir.path().join("user.db"), dir.path().join("stage"));

    assert_eq!(cfg.log_segment_flush_batch_size, 1_000_000);
}

#[test]
fn count_threshold_rotates_on_commit_boundary() {
    let dir = tempdir().unwrap();
    let mut cfg = SqliteDeviceConfig::new(dir.path().join("user.db"), dir.path().join("stage"));
    // Rotate aggressively on record count; disable time-based switching so
    // the test is deterministic.
    cfg.log_segment_switch_log_count_threshold = Some(4);
    cfg.log_segment_switch_duration_threshold_ms = None;

    let mut device: Box<dyn DbDevice> = Box::new(SqliteDevice::open(cfg.clone()).unwrap());

    device
        .execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    device.commit().unwrap();

    for i in 0..20 {
        device
            .execute(
                "INSERT INTO t(k, v) VALUES (?, ?)",
                &[ArgValue::Int(i), ArgValue::Text(format!("v{i}"))],
            )
            .unwrap();
        device.commit().unwrap();
    }
    device.close().unwrap();

    // Multiple segments must have been produced by count-based rotation.
    assert!(
        segment_count(&cfg.segment_dir) > 1,
        "expected count-based rotation to produce multiple segments"
    );
    // And every one of them ends on a commit boundary.
    let checked = assert_commit_boundaries(&cfg.segment_dir);
    assert!(checked > 1, "expected several non-empty segments");

    // All 21 rows are present in the user DB.
    let user = Connection::open(&cfg.db_path).unwrap();
    let n: i64 = user
        .query_row("SELECT count(*) FROM t", [], |r| r.get(0))
        .unwrap();
    assert_eq!(n, 20);
}

#[test]
fn duration_threshold_rotates_on_commit_boundary() {
    let dir = tempdir().unwrap();
    let mut cfg = SqliteDeviceConfig::new(dir.path().join("user.db"), dir.path().join("stage"));
    // Rotate on age; disable count-based switching.
    cfg.log_segment_switch_log_count_threshold = None;
    cfg.log_segment_switch_duration_threshold_ms = Some(1);

    let mut device: Box<dyn DbDevice> = Box::new(SqliteDevice::open(cfg.clone()).unwrap());

    device
        .execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    device.commit().unwrap();

    for i in 0..5 {
        // Ensure the active segment ages past the 1ms threshold.
        std::thread::sleep(std::time::Duration::from_millis(5));
        device
            .execute(
                "INSERT INTO t(k, v) VALUES (?, ?)",
                &[ArgValue::Int(i), ArgValue::Text(format!("v{i}"))],
            )
            .unwrap();
        device.commit().unwrap();
    }
    device.close().unwrap();

    assert!(
        segment_count(&cfg.segment_dir) > 1,
        "expected time-based rotation to produce multiple segments"
    );
    assert_commit_boundaries(&cfg.segment_dir);
}

#[test]
fn idle_rolls_committed_segment_but_never_open_transaction() {
    let dir = tempdir().unwrap();
    let mut cfg = SqliteDeviceConfig::new(dir.path().join("user.db"), dir.path().join("stage"));
    cfg.log_segment_switch_log_count_threshold = None;
    cfg.log_segment_switch_duration_threshold_ms = Some(1);

    let mut device = SqliteDevice::open(cfg.clone()).unwrap();
    device
        .execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    device.commit().unwrap();

    // The age threshold passes with no subsequent writer activity. This is
    // the path used by the managed connection's periodic idle ticker.
    std::thread::sleep(std::time::Duration::from_millis(5));
    device.roll_idle_segment_if_needed().unwrap();
    let rolled_sequence = device.current_segment_sequence();
    assert!(rolled_sequence.0 > 0, "committed idle segment must roll");

    // A new transaction may age past the threshold too, but the idle check
    // must leave it in its current segment until its COMMIT/ROLLBACK fate is
    // known.
    device
        .execute(
            "INSERT INTO t(k, v) VALUES (?, ?)",
            &[ArgValue::Int(1), ArgValue::Text("pending".into())],
        )
        .unwrap();
    std::thread::sleep(std::time::Duration::from_millis(5));
    device.roll_idle_segment_if_needed().unwrap();
    assert_eq!(
        device.current_segment_sequence(),
        rolled_sequence,
        "idle ticker must not split an open transaction"
    );

    device.commit().unwrap();
    Box::new(device).close().unwrap();
    assert_commit_boundaries(&cfg.segment_dir);
}

#[test]
fn disabled_thresholds_keep_single_segment() {
    let dir = tempdir().unwrap();
    let mut cfg = SqliteDeviceConfig::new(dir.path().join("user.db"), dir.path().join("stage"));
    // Both switches off: no auto-rotation regardless of workload.
    cfg.log_segment_switch_log_count_threshold = None;
    cfg.log_segment_switch_duration_threshold_ms = None;

    let mut device: Box<dyn DbDevice> = Box::new(SqliteDevice::open(cfg.clone()).unwrap());

    device
        .execute("CREATE TABLE t(k INTEGER PRIMARY KEY, v TEXT)", &[])
        .unwrap();
    device.commit().unwrap();
    for i in 0..50 {
        device
            .execute(
                "INSERT INTO t(k, v) VALUES (?, ?)",
                &[ArgValue::Int(i), ArgValue::Text(format!("v{i}"))],
            )
            .unwrap();
        device.commit().unwrap();
    }
    device.close().unwrap();

    assert_eq!(
        segment_count(&cfg.segment_dir),
        1,
        "no rotation expected when both thresholds are disabled"
    );
}

#[test]
fn metadata_active_sequence_wins_over_stale_stage_segments() {
    let dir = tempdir().unwrap();
    let db_path = dir.path().join("user.db");
    let segment_dir = dir.path().join("device-home");
    let stage_dir = dir.path().join("stage");
    let mut cfg = SqliteDeviceConfig::new(&db_path, &segment_dir);
    cfg.resume_dir = Some(stage_dir.clone());
    cfg.log_segment_flush_batch_size = 1;

    let active_path = {
        let mut device = SqliteDevice::open(cfg.clone()).unwrap();
        device
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, value TEXT)", &[])
            .unwrap();
        device.commit().unwrap();
        let path = device.current_segment_path().to_path_buf();
        drop(device);
        let renamed = segment_dir.join("7.sqllog");
        std::fs::rename(path, &renamed).unwrap();
        renamed
    };

    std::fs::create_dir_all(&stage_dir).unwrap();
    std::fs::copy(&active_path, stage_dir.join("1.sqllog")).unwrap();
    cfg.resume_segment_sequence = Some(7);

    let mut reopened = SqliteDevice::open(cfg).unwrap();
    assert_eq!(reopened.current_segment_path(), active_path.as_path());
    reopened
        .execute(
            "INSERT INTO t(id, value) VALUES (?, ?)",
            &[ArgValue::Int(1), ArgValue::Text("after-restart".into())],
        )
        .unwrap();
    reopened.commit().unwrap();
    assert_eq!(reopened.current_segment_sequence().0, 7);
}
