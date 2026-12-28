use monsterft::{Value, rusqlite::Connection};
use monsterxt_demo_cluster::{
    ft_sql::{DbResult, apply_sql, data_dir_lock_path},
    node_runtime,
};

#[test]
fn data_dir_flock_rejects_concurrent_owner_and_releases_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let data_prefix = dir.path().join("1");
    let lock_path = data_dir_lock_path(&data_prefix);
    let guard =
        node_runtime::acquire_exclusive_lock(&lock_path).expect("first lock should succeed");
    assert!(node_runtime::acquire_exclusive_lock(&lock_path).is_err());
    drop(guard);
    let guard2 =
        node_runtime::acquire_exclusive_lock(&lock_path).expect("lock should succeed after drop");
    drop(guard2);
}

#[test]
fn issue_maneuver_respects_min_mission_seq_floor_after_wipe() {
    let db = Connection::open_in_memory().expect("in-memory sqlite");
    apply_sql(&db, None).expect("init schema");

    // Normal maneuver with default min_mission_seq=0 increments 0 -> 1.
    let cmd1 = br#"{"type":"issue_maneuver","mode":1,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":1.0}"#;
    let out1 = apply_sql(&db, Some(cmd1)).expect("apply cmd1");
    let Value::String(s1) = out1 else {
        panic!("expected json string");
    };
    let DbResult::Maneuver {
        mission_seq: seq1, ..
    } = serde_json::from_str(s1.as_str().unwrap()).unwrap()
    else {
        panic!("expected Maneuver");
    };
    assert_eq!(seq1, 1);

    // Simulated recovery after 3-node SQLite wipe: min_mission_seq jumps directly to 43.
    let cmd2 = br#"{"type":"issue_maneuver","mode":2,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":-1.0,"min_mission_seq":43}"#;
    let out2 = apply_sql(&db, Some(cmd2)).expect("apply cmd2");
    let Value::String(s2) = out2 else {
        panic!("expected json string");
    };
    let DbResult::Maneuver {
        mission_seq: seq2, ..
    } = serde_json::from_str(s2.as_str().unwrap()).unwrap()
    else {
        panic!("expected Maneuver");
    };
    assert_eq!(seq2, 43);

    // Subsequent maneuver with a lower floor still increments strictly monotonically (43 -> 44).
    let cmd3 = br#"{"type":"issue_maneuver","mode":3,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":1.0,"min_mission_seq":10}"#;
    let out3 = apply_sql(&db, Some(cmd3)).expect("apply cmd3");
    let Value::String(s3) = out3 else {
        panic!("expected json string");
    };
    let DbResult::Maneuver {
        mission_seq: seq3, ..
    } = serde_json::from_str(s3.as_str().unwrap()).unwrap()
    else {
        panic!("expected Maneuver");
    };
    assert_eq!(seq3, 44);
}
