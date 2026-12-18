//! Private DB1 protocol state and verified checkpoint replacement.
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    log::{SqliteLog, row_error},
    protocol::{Entry, digest_entry},
    repair::types::{InstallResult, is_run},
    wire,
};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ProcRole {
    A,
    B,
}
impl ProcRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::A => "procA",
            Self::B => "procB",
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub seq: i64,
    pub entry_hash: Digest,
    pub local_digest: Digest,
}
impl Receipt {
    pub fn validate(&self) -> Result<()> {
        if self.seq < 0 {
            Err(Error::new(
                Code::MonsterCorrupt,
                "apply receipt sequence is corrupt",
            ))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Meta {
    pub run: Option<String>,
    pub applied_seq: i64,
    pub applied_entry_hash: Option<Digest>,
    pub applied_local_digest: Option<Digest>,
    pub pending_cmd_seq: Option<i64>,
    pub repair_state: i64,
}
pub struct ProtocolStore {
    pub log: SqliteLog,
    iter_step: usize,
}
impl ProtocolStore {
    pub fn new(iter_step: usize) -> Result<Self> {
        Ok(Self {
            log: SqliteLog::new(iter_step)?,
            iter_step,
        })
    }
    pub fn open(&mut self) -> Result<()> {
        self.log.open(create_meta)
    }
    pub fn close(&mut self) -> Result<()> {
        self.log.close()
    }
    pub fn db(&self) -> Result<&Connection> {
        self.log.db()
    }
    pub fn db_mut(&mut self) -> Result<&mut Connection> {
        self.log.db_mut()
    }
    pub fn load(&self) -> Result<Meta> {
        read_meta(self.db()?)
    }
    pub fn save_run(&self, run: &str) -> Result<()> {
        if !is_run(run) {
            return Err(Error::new(Code::MonsterIllegal, "run is illegal"));
        }
        self.db()?
            .prepare_cached("UPDATE monsterft_meta SET run=? WHERE id=1")?
            .execute([run])?;
        Ok(())
    }
    pub fn reset_run(&mut self, run: &str) -> Result<()> {
        if !is_run(run) {
            return Err(Error::new(Code::MonsterIllegal, "run is illegal"));
        }
        self.log.trim(-1)?;
        self.log.append(
            &crate::log::LogEntry {
                term: 0,
                entry: vec![],
            },
            None,
        )?;
        self.db()?.prepare_cached("UPDATE monsterft_meta SET run=?,applied_seq=0,applied_entry_hash=?,applied_local_digest=?,pending_cmd_seq=NULL,repair_state=0 WHERE id=1")?.execute(params![run,digest_entry(run,0,&[])?,Digest::from([0;16])])?;
        Ok(())
    }
    pub fn install(
        &mut self,
        bytes: &[u8],
        run: &str,
        seq: i64,
        expected_hash: &Digest,
    ) -> Result<InstallResult> {
        let mut next = SqliteLog::new(self.iter_step)?;
        let election = self.log.election.clone();
        next.open_image(bytes)?;
        if Digest::from(wire::hash(&next.image()?)) != *expected_hash {
            return Err(Error::new(Code::RepairFailed, "installed DB1 hash differs"));
        }
        let meta = read_meta(next.db()?)?;
        let marker = next.range(seq, seq, 1)?.into_iter().next();
        if meta.run.as_deref() != Some(run)
            || meta.applied_seq != seq
            || next.seq != seq
            || meta.pending_cmd_seq.is_some()
            || meta.repair_state != 0
            || !marker.as_ref().is_some_and(|row| {
                matches!(Entry::decode(&row.entry), Ok(Entry::RepairBegin { .. }))
            })
        {
            return Err(Error::new(Code::RepairFailed, "DB1 checkpoint differs"));
        }
        verify_entry(
            next.db()?,
            run,
            seq,
            &meta.applied_entry_hash.expect("validated applied metadata"),
            "applied",
        )?;
        if election.term >= next.election.term {
            next.election(election.term, election.voted_for)?
        }
        self.log.close()?;
        self.log = next;
        Ok(InstallResult {
            run: run.to_owned(),
            seq,
            digest: *expected_hash,
        })
    }
}
pub fn schema(db: &Connection) -> Result<Vec<(String, String)>> {
    Ok(db
        .prepare("SELECT name,type FROM sqlite_schema")?
        .query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<_>>()?)
}
pub fn create_meta(db: &Connection) -> Result<()> {
    wire::validate_widths()?;
    db.execute_batch(&format!("CREATE TABLE monsterft_meta (
 id INTEGER PRIMARY KEY CHECK(id=1),run TEXT,applied_seq INTEGER NOT NULL,applied_entry_hash BLOB,applied_local_digest BLOB,pending_cmd_seq INTEGER,repair_state INTEGER NOT NULL,
 CHECK ((applied_seq=-1 AND applied_entry_hash IS NULL AND applied_local_digest IS NULL) OR (applied_seq>=0 AND length(applied_entry_hash)={0} AND length(applied_local_digest)={0})),
 CHECK (pending_cmd_seq IS NULL OR (pending_cmd_seq>=0 AND pending_cmd_seq<=applied_seq))) STRICT;
 INSERT INTO monsterft_meta VALUES(1,NULL,-1,NULL,NULL,NULL,0);",wire::cmd_bytes()))?;
    Ok(())
}
pub fn read_meta(db: &Connection) -> Result<Meta> {
    let table: Option<String> = db
        .prepare_cached("SELECT type FROM sqlite_schema WHERE name='monsterft_meta'")?
        .query_row([], |r| r.get(0))
        .optional()?;
    if table.as_deref() != Some("table") {
        return Err(Error::new(Code::MonsterCorrupt, "meta table is missing"));
    }
    let mut stmt=db.prepare_cached("SELECT id,run,applied_seq,applied_entry_hash,applied_local_digest,pending_cmd_seq,repair_state FROM monsterft_meta")?;
    let mut rows = stmt.query([])?;
    let row = rows
        .next()?
        .ok_or_else(|| Error::new(Code::MonsterCorrupt, "meta row is missing or not singleton"))?;
    let parsed = (|| -> rusqlite::Result<_> {
        Ok((
            row.get::<_, i64>(0)?,
            Meta {
                run: row.get(1)?,
                applied_seq: row.get(2)?,
                applied_entry_hash: row.get(3)?,
                applied_local_digest: row.get(4)?,
                pending_cmd_seq: row.get(5)?,
                repair_state: row.get(6)?,
            },
        ))
    })();
    let (id, meta) = parsed.map_err(|e| row_error(e, Code::MonsterCorrupt, "DB1 metadata"))?;
    if id != 1 || rows.next()?.is_some() {
        return Err(Error::new(
            Code::MonsterCorrupt,
            "meta row is missing or not singleton",
        ));
    }
    let initial = meta.applied_seq == -1
        && meta.applied_entry_hash.is_none()
        && meta.applied_local_digest.is_none();
    let applied = meta.applied_seq >= 0
        && meta.run.as_ref().is_some_and(|r| is_run(r))
        && meta.applied_entry_hash.is_some()
        && meta.applied_local_digest.is_some();
    if (!initial && !applied)
        || meta.run.as_ref().is_some_and(|r| !is_run(r))
        || meta
            .pending_cmd_seq
            .is_some_and(|s| s < 0 || s > meta.applied_seq)
        || ![
            0,
            Code::RepairNoQuorum.number(),
            Code::RepairOutside.number(),
            Code::RepairNoRepl.number(),
        ]
        .contains(&meta.repair_state)
    {
        return Err(Error::new(Code::MonsterCorrupt, "DB1 meta is corrupt"));
    }
    Ok(meta)
}
pub fn verify_entry(db: &Connection, run: &str, seq: i64, hash: &Digest, name: &str) -> Result<()> {
    let (term, entry): (i64, Vec<u8>) = db
        .prepare_cached("SELECT term,entry FROM raft_log WHERE seq=?")?
        .query_row([seq], |r| Ok((r.get(0)?, r.get(1)?)))
        .optional()
        .map_err(|e| row_error(e, Code::LogCorrupt, "stored log"))?
        .ok_or_else(|| Error::new(Code::MonsterCorrupt, format!("{name} log entry not found")))?;
    if term < 0 {
        return Err(Error::new(Code::LogCorrupt, "stored log term must be >= 0"));
    }
    if digest_entry(run, seq, &entry)? != *hash {
        return Err(Error::new(
            Code::MonsterCorrupt,
            format!("{name} entry hash does not match"),
        ));
    }
    Ok(())
}
pub fn copy_apply_into(db: &Connection, receipt: &Receipt) -> Result<()> {
    receipt.validate()?;
    let count=db.prepare_cached("UPDATE monsterft_meta SET applied_seq=?,applied_entry_hash=?,pending_cmd_seq=?,applied_local_digest=? WHERE id=1 AND applied_seq=? AND pending_cmd_seq IS NULL")?.execute(params![receipt.seq,receipt.entry_hash,if receipt.seq==0{None}else{Some(receipt.seq)},receipt.local_digest,receipt.seq-1])?;
    if count != 1 {
        return Err(Error::new(
            Code::SqliteError,
            "DB1 copy apply update count not one",
        ));
    }
    Ok(())
}
impl rusqlite::ToSql for Digest {
    fn to_sql(&self) -> rusqlite::Result<rusqlite::types::ToSqlOutput<'_>> {
        Ok(self.as_slice().into())
    }
}
impl rusqlite::types::FromSql for Digest {
    fn column_result(value: rusqlite::types::ValueRef<'_>) -> rusqlite::types::FromSqlResult<Self> {
        let bytes = value.as_blob()?;
        Self::from_slice(bytes).ok_or(rusqlite::types::FromSqlError::InvalidBlobSize {
            expected_size: wire::cmd_bytes(),
            blob_size: bytes.len(),
        })
    }
}
