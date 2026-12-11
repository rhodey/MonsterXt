use monsterxt::{
    Code, Result,
    protocol::{Entry, digest_entry},
    storage::{ProtocolStore, Receipt, copy_apply_into, read_meta},
    wire,
};
use rusqlite::params;
fn run() -> String {
    "a".repeat(16)
}
fn checkpoint() -> Result<ProtocolStore> {
    let mut store = ProtocolStore::new(32)?;
    store.open()?;
    store.reset_run(&run())?;
    let entry = Entry::RepairBegin {
        target: "C".into(),
        repair_nonce: "c".repeat(16),
    }
    .encode()?;
    store.log.append(
        &monsterxt::log::LogEntry {
            term: 1,
            entry: entry.clone(),
        },
        None,
    )?;
    store.db()?.execute(
        "UPDATE monsterft_meta SET applied_seq=1,applied_entry_hash=?",
        [digest_entry(&run(), 1, &entry)?],
    )?;
    Ok(store)
}
#[test]
fn new_run_and_receipt_progress_preserve_election_state() -> Result<()> {
    let mut store = ProtocolStore::new(4)?;
    store.open()?;
    assert_eq!(store.load()?.applied_seq, -1);
    store.log.election(7, Some("A".into()))?;
    store.reset_run(&run())?;
    let meta = store.load()?;
    assert_eq!(meta.applied_seq, 0);
    assert_eq!(meta.run.as_deref(), Some(run().as_str()));
    assert_eq!(store.log.election.term, 7);
    let receipt = Receipt {
        seq: 1,
        entry_hash: [1; 16].into(),
        local_digest: [2; 16].into(),
    };
    copy_apply_into(store.db()?, &receipt)?;
    assert_eq!(store.load()?.pending_cmd_seq, Some(1));
    assert_eq!(
        copy_apply_into(store.db()?, &receipt).unwrap_err().code,
        Some(Code::SqliteError)
    );
    store.reset_run(&"b".repeat(16))?;
    assert_eq!(store.load()?.pending_cmd_seq, None);
    assert_eq!(store.log.seq, 0);
    Ok(())
}
#[test]
fn install_keeps_newer_or_equal_local_election_vote() -> Result<()> {
    let mut donor = checkpoint()?;
    donor.log.election(3, Some("A".into()))?;
    let image = donor.log.image()?;
    let digest = wire::Digest::from(wire::hash(&image));
    for (term, vote, expected_term, expected_vote) in
        [(2, "C", 3, "A"), (3, "B", 3, "B"), (9, "C", 9, "C")]
    {
        let mut target = ProtocolStore::new(8)?;
        target.open()?;
        target.log.election(term, Some(vote.into()))?;
        let result = target.install(&image, &run(), 1, &digest)?;
        assert_eq!(result.digest, digest);
        assert_eq!(target.log.election.term, expected_term);
        assert_eq!(
            target.log.election.voted_for.as_deref(),
            Some(expected_vote)
        );
        assert_eq!(target.load()?.applied_seq, 1);
        let mode: String = target
            .db()?
            .pragma_query_value(None, "locking_mode", |r| r.get(0))?;
        assert_eq!(mode, "exclusive");
    }
    Ok(())
}
#[test]
fn invalid_images_never_replace_the_live_connection() -> Result<()> {
    let mut donor = checkpoint()?;
    let image = donor.log.image()?;
    let digest = wire::Digest::from(wire::hash(&image));
    let mut target = ProtocolStore::new(8)?;
    target.open()?;
    target.reset_run(&"b".repeat(16))?;
    let before = target.load()?;
    assert_eq!(
        target
            .install(&image, &run(), 1, &[0; 16].into())
            .unwrap_err()
            .code,
        Some(Code::RepairFailed)
    );
    assert_eq!(target.load()?, before);
    assert_eq!(
        target
            .install(&image, &"b".repeat(16), 1, &digest)
            .unwrap_err()
            .code,
        Some(Code::RepairFailed)
    );
    assert_eq!(target.load()?, before);
    donor.db()?.execute(
        "UPDATE monsterft_meta SET applied_entry_hash=?",
        [wire::Digest::from([9; 16])],
    )?;
    let image = donor.log.image()?;
    let digest = wire::Digest::from(wire::hash(&image));
    assert_eq!(
        target.install(&image, &run(), 1, &digest).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    assert_eq!(target.load()?, before);
    Ok(())
}
#[test]
fn install_rejects_nonmarker_or_pending_command_or_wrong_head() -> Result<()> {
    for scenario in 0..4 {
        let mut donor = checkpoint()?;
        match scenario {
            0 => {
                let entry = Entry::Cmd {
                    items: vec![vec![1].into()],
                    match_index: vec![0, 0, 0],
                }
                .encode()?;
                donor
                    .db()?
                    .execute("UPDATE raft_log SET entry=? WHERE seq=1", [entry])?;
            }
            1 => {
                donor
                    .db()?
                    .execute("UPDATE monsterft_meta SET pending_cmd_seq=1", [])?;
            }
            2 => {
                donor.db()?.execute(
                    "UPDATE monsterft_meta SET repair_state=?",
                    [Code::RepairOutside.number()],
                )?;
            }
            _ => {
                donor.log.append(
                    &monsterxt::log::LogEntry {
                        term: 1,
                        entry: vec![],
                    },
                    None,
                )?;
            }
        }
        let image = donor.log.image()?;
        let mut target = ProtocolStore::new(8)?;
        target.open()?;
        assert_eq!(
            target
                .install(&image, &run(), 1, &wire::Digest::from(wire::hash(&image)))
                .unwrap_err()
                .code,
            Some(Code::RepairFailed)
        );
        assert_eq!(target.log.seq, -1);
    }
    Ok(())
}
#[test]
fn metadata_classifies_corruption_instead_of_runtime_failure() -> Result<()> {
    let store = checkpoint()?;
    store
        .db()?
        .execute("UPDATE monsterft_meta SET run='short'", [])?;
    assert_eq!(
        read_meta(store.db()?).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    store.db()?.execute(
        "UPDATE monsterft_meta SET run=?,repair_state=?",
        params![run(), 11_000],
    )?;
    assert_eq!(
        read_meta(store.db()?).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    let empty = rusqlite::Connection::open_in_memory()?;
    assert_eq!(
        read_meta(&empty).unwrap_err().code,
        Some(Code::MonsterCorrupt)
    );
    Ok(())
}
