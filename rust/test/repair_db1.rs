use monsterxt::{
    Code, Result,
    protocol::{Entry, digest_entry},
    repair::db1::RepairDb1,
    storage::ProtocolStore,
    wire,
};
fn run() -> String {
    "a".repeat(16)
}
fn donor() -> Result<ProtocolStore> {
    let mut store = ProtocolStore::new(8)?;
    store.open()?;
    store.reset_run(&run())?;
    for _ in 0..12 {
        store.log.append(
            &monsterxt::log::LogEntry {
                term: 1,
                entry: vec![5; 5000],
            },
            None,
        )?;
    }
    let entry = Entry::RepairBegin {
        target: "C".into(),
        repair_nonce: "c".repeat(16),
    }
    .encode()?;
    let seq = store.log.append(
        &monsterxt::log::LogEntry {
            term: 1,
            entry: entry.clone(),
        },
        None,
    )?;
    store.db()?.execute(
        "UPDATE monsterft_meta SET applied_seq=?,applied_entry_hash=?",
        rusqlite::params![seq, digest_entry(&run(), seq, &entry)?],
    )?;
    Ok(store)
}
#[test]
fn private_snapshot_survives_live_append_pruning_and_closure() -> Result<()> {
    let mut store = donor()?;
    let seq = store.log.seq;
    let mut reader = RepairDb1::new();
    let info = reader.pin(&store, &run(), seq)?;
    assert_eq!(info.page_size, 4096);
    assert!(info.page_count > 3);
    assert_eq!(reader.pin(&store, &run(), seq)?, info);
    store.log.append(
        &monsterxt::log::LogEntry {
            term: 1,
            entry: vec![9; 100],
        },
        None,
    )?;
    store
        .db()?
        .execute("DELETE FROM raft_log WHERE seq<=?", [seq])?;
    store.log.read_head()?;
    store.close()?;
    let mut image = vec![];
    let mut page = 1;
    while page <= info.page_count {
        let count = 2.min(info.page_count - page + 1);
        let group = reader.read(page, count)?;
        assert_eq!(reader.read(page, count)?, group);
        for bytes in group.pages {
            image.extend(bytes);
        }
        page += count;
        if page > info.page_count {
            assert_eq!(group.digest, Some(info.digest));
        } else {
            assert!(group.digest.is_none());
        }
    }
    assert_eq!(wire::Digest::from(wire::hash(&image)), info.digest);
    assert_eq!(image.len(), info.byte_length);
    let mut target = ProtocolStore::new(8)?;
    target.open()?;
    target.install(&image, &run(), seq, &info.digest)?;
    assert_eq!(target.log.seq, seq);
    reader.release(&"b".repeat(16), seq);
    assert!(reader.info().is_ok());
    reader.release(&run(), seq);
    assert_eq!(reader.info().unwrap_err().code, Some(Code::RepairFailed));
    Ok(())
}
#[test]
fn stream_allows_only_next_group_or_exact_last_retry() -> Result<()> {
    let store = donor()?;
    let mut reader = RepairDb1::new();
    let info = reader.pin(&store, &run(), store.log.seq)?;
    assert_eq!(reader.read(2, 1).unwrap_err().code, Some(Code::RpcIllegal));
    reader.read(1, 2)?;
    assert_eq!(reader.read(1, 1).unwrap_err().code, Some(Code::RpcIllegal));
    assert!(reader.read(1, 2).is_ok());
    for (start, count) in [(0, 1), (1, 0), (info.page_count, 2), (u32::MAX, u32::MAX)] {
        assert_eq!(
            reader.read(start, count).unwrap_err().code,
            Some(Code::RpcIllegal)
        );
    }
    Ok(())
}
