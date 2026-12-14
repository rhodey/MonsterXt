use crate::{autopilot::command_crc32, protocol::SimToFt};
use monsterft::{
    Value,
    error::{Code, Error, Result},
    rusqlite::{Connection, params},
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};

pub fn data_dir_lock_path(data_dir: &Path) -> PathBuf {
    let mut os = data_dir.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum DbResult {
    Maneuver {
        mission_seq: u64,
        mode: u32,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
        crc32: u32,
    },
    Stats {
        missions: i64,
        black_box_rows: i64,
        faults: i64,
    },
}

pub fn apply_sql(db: &Connection, command: Option<&[u8]>) -> Result<Value> {
    if command.is_none() {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS mission_state (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 mission_seq INTEGER NOT NULL,
                 mode INTEGER NOT NULL,
                 target_alt_ft REAL NOT NULL,
                 target_ias_kt REAL NOT NULL,
                 param_deg REAL NOT NULL
             );
             INSERT OR IGNORE INTO mission_state VALUES (1, 0, 0, 9000.0, 350.0, 15.0);
             CREATE TABLE IF NOT EXISTS black_box_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 xt_run TEXT NOT NULL,
                 xt_seq INTEGER NOT NULL,
                 mode TEXT NOT NULL,
                 alt_ft REAL NOT NULL,
                 ias_kt REAL NOT NULL,
                 roll_deg REAL NOT NULL,
                 pitch_deg REAL NOT NULL,
                 imu_count INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS fault_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 cluster TEXT NOT NULL,
                 node TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 detail TEXT NOT NULL
             );",
        )?;
        return Ok(Value::Nil);
    }

    let raw = command.unwrap();
    let msg: SimToFt = serde_json::from_slice(raw)
        .map_err(|e| Error::new(Code::ApplyError, format!("bad ft command JSON: {e}")))?;

    let reply = match msg {
        SimToFt::IssueManeuver {
            mode,
            target_alt_ft,
            target_ias_kt,
            param_deg,
            min_mission_seq,
        } => {
            let min_seq = min_mission_seq.min(i64::MAX as u64) as i64;
            db.execute(
                "UPDATE mission_state
                 SET mission_seq = MAX(mission_seq + 1, ?5),
                     mode = ?1,
                     target_alt_ft = ?2,
                     target_ias_kt = ?3,
                     param_deg = ?4
                 WHERE id = 1",
                params![
                    mode as i64,
                    target_alt_ft as f64,
                    target_ias_kt as f64,
                    param_deg as f64,
                    min_seq
                ],
            )?;
            let mission_seq: i64 = db.query_row(
                "SELECT mission_seq FROM mission_state WHERE id = 1",
                [],
                |row| row.get(0),
            )?;
            let crc32 = command_crc32(
                mode,
                mission_seq as u64,
                target_alt_ft,
                target_ias_kt,
                param_deg,
            );
            DbResult::Maneuver {
                mission_seq: mission_seq as u64,
                mode,
                target_alt_ft,
                target_ias_kt,
                param_deg,
                crc32,
            }
        }
        SimToFt::RecordBlackBox {
            xt_run,
            xt_seq,
            mode,
            alt_ft,
            ias_kt,
            roll_deg,
            pitch_deg,
            imu_count,
        } => {
            db.execute(
                "INSERT INTO black_box_log (xt_run, xt_seq, mode, alt_ft, ias_kt, roll_deg, pitch_deg, imu_count)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    xt_run,
                    xt_seq,
                    mode,
                    alt_ft as f64,
                    ias_kt as f64,
                    roll_deg as f64,
                    pitch_deg as f64,
                    imu_count as i64
                ],
            )?;
            let row_id = db.last_insert_rowid();
            if row_id > 2_000 {
                db.execute(
                    "DELETE FROM black_box_log WHERE id <= ?1",
                    params![row_id - 2_000],
                )?;
            }
            query_stats(db)?
        }
        SimToFt::RecordFault {
            cluster,
            node,
            kind,
            detail,
        } => {
            db.execute(
                "INSERT INTO fault_log (cluster, node, kind, detail) VALUES (?1, ?2, ?3, ?4)",
                params![cluster, node, kind, detail],
            )?;
            let row_id = db.last_insert_rowid();
            if row_id > 2_000 {
                db.execute(
                    "DELETE FROM fault_log WHERE id <= ?1",
                    params![row_id - 2_000],
                )?;
            }
            query_stats(db)?
        }
    };

    let json =
        serde_json::to_string(&reply).map_err(|e| Error::new(Code::ApplyError, e.to_string()))?;
    Ok(Value::from(json))
}

pub fn query_stats(db: &Connection) -> Result<DbResult> {
    let missions: i64 = db.query_row(
        "SELECT mission_seq FROM mission_state WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    let black_box_rows: i64 =
        db.query_row("SELECT COUNT(*) FROM black_box_log", [], |r| r.get(0))?;
    let faults: i64 = db.query_row("SELECT COUNT(*) FROM fault_log", [], |r| r.get(0))?;
    Ok(DbResult::Stats {
        missions,
        black_box_rows,
        faults,
    })
}
