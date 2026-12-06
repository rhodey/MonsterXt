use rusqlite::{
    Connection, MAIN_DB, Result,
    backup::{Backup, StepResult},
    ffi,
};
use std::time::{Duration, Instant};

const APPEND: &str = "INSERT INTO log VALUES (10, 'CMD', x'0a')";
const APPLY: &str = "UPDATE state SET applied = 10";
const PRUNE: &str = "DELETE FROM log WHERE seq <= 9";

fn seed_checkpoint(db: &Connection) -> Result<()> {
    db.execute_batch(
        "PRAGMA page_size = 4096;
         BEGIN;
         CREATE TABLE log(seq INTEGER PRIMARY KEY, kind TEXT NOT NULL, payload BLOB NOT NULL);
         CREATE TABLE state(run TEXT NOT NULL, applied INTEGER NOT NULL);
         INSERT INTO log VALUES (7, 'CMD', x'07'), (8, 'SYNC', x'08');
         INSERT INTO log VALUES (9, 'repair_begin', x'');
         INSERT INTO state VALUES ('run-A', 9);
         COMMIT;",
    )
}

fn assert_checkpoint(db: &Connection) -> Result<()> {
    let state: (String, i64) = db.query_row("SELECT run, applied FROM state", [], |r| {
        Ok((r.get(0)?, r.get(1)?))
    })?;
    assert_eq!(state, ("run-A".to_owned(), 9));
    let log = db
        .prepare("SELECT seq, kind, hex(payload) FROM log ORDER BY seq")?
        .query_map([], |r| {
            Ok((r.get(0)?, r.get::<_, String>(1)?, r.get::<_, String>(2)?))
        })?
        .collect::<Result<Vec<(i64, String, String)>>>()?;
    assert_eq!(
        log,
        [
            (7, "CMD".into(), "07".into()),
            (8, "SYNC".into(), "08".into()),
            (9, "repair_begin".into(), "".into()),
        ]
    );
    Ok(())
}

fn capture(source: &Connection) -> Result<Connection> {
    let mut snapshot = Connection::open_in_memory()?;
    let status = Backup::new(source, &mut snapshot)?.step(-1)?;
    assert!(
        matches!(status, StepResult::Done),
        "backup returned {status:?}"
    );
    snapshot.pragma_update(None, "query_only", true)?;
    Ok(snapshot)
}

#[test]
fn private_backup_transfers_the_marker_after_live_append_and_prune() -> Result<()> {
    let mut live = Connection::open_in_memory()?;
    seed_checkpoint(&live)?;
    let mut snapshot = capture(&live)?;

    let tx = live.transaction()?;
    tx.execute(APPEND, [])?;
    tx.execute(APPLY, [])?;
    tx.execute(PRUNE, [])?;
    tx.commit()?;
    let retained: i64 = live.query_row("SELECT min(seq) FROM log", [], |r| r.get(0))?;
    assert_eq!(retained, 10);
    assert_checkpoint(&snapshot)?;

    // The transfer reads the snapshot only after the live DB has discarded the marker.
    let image = snapshot.serialize(MAIN_DB)?;
    let mut target = Connection::open_in_memory()?;
    target.deserialize_read_exact(MAIN_DB, &image[..], image.len(), false)?;
    assert_checkpoint(&target)?;
    let integrity: String = target.query_row("PRAGMA integrity_check", [], |r| r.get(0))?;
    assert_eq!(integrity, "ok");
    let next: (i64, String, Vec<u8>) = live.query_row(
        "SELECT seq, kind, payload FROM log WHERE seq = 10",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    target.execute("INSERT INTO log VALUES (?1, ?2, ?3)", next)?;
    target.execute(APPLY, [])?;
    let applied: i64 = target.query_row("SELECT applied FROM state", [], |r| r.get(0))?;
    assert_eq!(applied, 10);
    assert_checkpoint(&snapshot)?;
    Ok(())
}

#[test]
fn shared_cache_reader_blocks_live_writes_until_released() -> Result<()> {
    let uri = "file:monsterxt-checkpoint-test?mode=memory&cache=shared";
    let live = Connection::open(uri)?;
    seed_checkpoint(&live)?;
    let mut reader = Connection::open(uri)?;
    reader.pragma_update(None, "query_only", true)?;
    let tx = reader.transaction()?;
    assert_checkpoint(&tx)?; // Acquire read locks on both tables.

    for write in [APPEND, APPLY, PRUNE] {
        let err = live.execute(write, []).unwrap_err();
        assert_eq!(
            err.sqlite_error().unwrap().extended_code,
            ffi::SQLITE_LOCKED_SHAREDCACHE
        );
    }
    tx.commit()?;
    for write in [APPEND, APPLY, PRUNE] {
        live.execute(write, [])?;
    }
    Ok(())
}

#[test]
#[ignore = "local measurement; run in release mode with --ignored --nocapture"]
fn measure_private_db1_capture() -> Result<()> {
    println!(
        "SQLite {}. Median of 9 captures after one warm-up per size.",
        rusqlite::version()
    );
    for rows in [1_024, 16_384, 65_536] {
        let db = Connection::open_in_memory()?;
        seed_checkpoint(&db)?;
        db.execute("UPDATE log SET seq = seq + ?1", [rows])?;
        db.execute("UPDATE state SET applied = applied + ?1", [rows])?;
        db.execute(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x < ?1)
             INSERT INTO log SELECT x, 'CMD', zeroblob(1000) FROM n",
            [rows],
        )?;
        let pages: i64 = db.pragma_query_value(None, "page_count", |r| r.get(0))?;
        let page_size: i64 = db.pragma_query_value(None, "page_size", |r| r.get(0))?;
        drop(capture(&db)?);
        let mut samples = [Duration::ZERO; 9];
        for sample in &mut samples {
            let start = Instant::now();
            let snapshot = capture(&db)?;
            *sample = start.elapsed();
            drop(snapshot);
        }
        samples.sort();
        println!(
            "{:.2} MiB ({pages} pages), {:.3} ms",
            (pages * page_size) as f64 / 1048576.0,
            samples[4].as_secs_f64() * 1000.0
        );
    }
    Ok(())
}
