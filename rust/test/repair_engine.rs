#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Code, Value,
    engine::Options,
    local::Input,
    repair::types::{RepairInput, RepairOptions},
    rpc::{Rpc, field},
};

fn donor(ids: &[&str]) -> Protocol {
    let mut p = Protocol::new(
        ids,
        Options {
            repair: RepairOptions {
                pages: 1,
                timeout: std::time::Duration::from_millis(60),
            },
            ..Default::default()
        },
    );
    p.leader();
    p.agreement();
    p
}
fn marker(p: &mut Protocol, target: &str) -> Outputs {
    p.send(
        target,
        Rpc::RepairRequest {
            cid: 100 + p.tick as u64,
            repair_nonce: run_id(target),
        },
    )
}
fn capture(p: &mut Protocol, proposal: &Outputs) -> Outputs {
    let commit = p.commit(proposal);
    let pin = named(&commit, "repair_ram_pin").unwrap();
    let mut ack = vec![
        ("type".into(), "ack".into()),
        ("moduleHash".into(), Value::Binary(MODULE.to_vec())),
        ("ramHash".into(), Value::Binary(RAM.to_vec())),
        ("size".into(), 4096.into()),
    ];
    for name in ["cid", "run", "seq"] {
        ack.push((name.into(), field(&pin, name).unwrap().clone()));
    }
    p.input(Input::Repair(RepairInput::RepairRamPinResult {
        frame: monsterxt::wire::encode_frame(&Value::Map(ack)).unwrap(),
    }))
}
fn report(p: &mut Protocol, from: &str, ram: [u8; 16]) -> Outputs {
    let run = p.status.as_ref().unwrap().run.clone().unwrap();
    p.send(
        from,
        Rpc::RepairReport {
            cid: 200 + p.tick as u64,
            seq: 3,
            checkpoint_digest: monsterxt::protocol::digest_checkpoint(&run, 3, &MODULE, &ram)
                .unwrap(),
        },
    )
}
fn ready(p: &mut Protocol, target: &str) -> bool {
    let out = p.send(
        target,
        Rpc::RepairStatus {
            cid: 300 + p.tick as u64,
            seq: Some(3),
            repair_nonce: run_id(target),
        },
    );
    let Rpc::Ack { fields, .. } = rpc(&out, target, "ack") else {
        panic!("status rejected")
    };
    fields.ready == Some(true)
}
#[test]
fn target_is_excluded_and_a_repeated_dissent_cannot_replace_the_first_vote() {
    let mut p = donor(&["a", "b", "c", "d", "e"]);
    let plan = marker(&mut p, "e");
    capture(&mut p, &plan);
    let wrong = report(&mut p, "e", RAM);
    assert!(
        matches!(rpc(&wrong,"e","err"),Rpc::Err{error,..} if error.code==Some(Code::RepairFailed))
    );
    report(&mut p, "b", [88; 16]);
    report(&mut p, "b", RAM);
    assert!(!ready(&mut p, "e"));
    report(&mut p, "c", RAM);
    assert!(!ready(&mut p, "e"));
    report(&mut p, "d", RAM);
    assert!(ready(&mut p, "e"));
    let out = p.append("during-copy");
    assert!(named(&out, "append").is_some());
}
#[test]
fn leader_must_win_the_vote_and_never_relays_a_followers_ram() {
    let mut p = donor(&["a", "b", "c", "d", "e"]);
    let plan = marker(&mut p, "e");
    capture(&mut p, &plan);
    report(&mut p, "b", [99; 16]);
    let impossible = report(&mut p, "c", [99; 16]);
    assert!(matching(&impossible, Code::RepairNoQuorum));
}
#[test]
fn busy_then_retired_startup_and_duplicate_installed_are_distinct() {
    let mut p = donor(&["a", "b", "c"]);
    let plan = marker(&mut p, "c");
    capture(&mut p, &plan);
    let clash = marker(&mut p, "b");
    assert!(
        matches!(rpc(&clash,"b","err"),Rpc::Err{error,..} if error.code==Some(Code::RepairBusy))
    );
    report(&mut p, "b", RAM);
    assert!(ready(&mut p, "c"));
    let confirm = Rpc::RepairInstalled {
        cid: 400,
        seq: 3,
        repair_nonce: run_id("c"),
    };
    let first = p.send("c", confirm.clone());
    assert!(named(&first, "repair_ram_release").is_some());
    let second = p.send("c", confirm);
    assert!(named(&second, "repair_ram_release").is_none());
    assert!(matches!(rpc(&second, "c", "ack"), Rpc::Ack { .. }));
    let retired = marker(&mut p, "c");
    assert!(
        matches!(rpc(&retired,"c","err"),Rpc::Err{error,..} if error.code==Some(Code::RepairFailed))
    );
}
#[test]
fn marker_timeout_or_cancellation_before_vote_is_fatal_and_duplicates_do_not_extend_it() {
    for cancel in [true, false] {
        let mut p = donor(&["a", "b", "c"]);
        let plan = marker(&mut p, "c");
        capture(&mut p, &plan);
        p.at(432);
        marker(&mut p, "c");
        let out = if cancel {
            p.send(
                "c",
                Rpc::RepairCancel {
                    seq: Some(3),
                    repair_nonce: run_id("c"),
                },
            )
        } else {
            p.at(460)
        };
        assert!(matching(&out, Code::RepairTimeout));
        assert!(named(&out, "repair_ram_release").is_some());
    }
}
#[test]
fn copy_timeout_releases_snapshot_and_preserves_live_leader() {
    let mut p = donor(&["a", "b", "c"]);
    let plan = marker(&mut p, "c");
    capture(&mut p, &plan);
    report(&mut p, "b", RAM);
    let expire = p.at(460);
    assert!(named(&expire, "fence").is_none());
    assert!(named(&expire, "repair_ram_release").is_some());
    assert!(named(&p.append("next"), "append").is_some());
}
#[test]
fn local_append_failure_during_repair_request_or_report_is_terminal() {
    for during_report in [true, false] {
        let mut p = donor(&["a", "b", "c"]);
        if during_report {
            let out = marker(&mut p, "c");
            capture(&mut p, &out);
            p.append("queued");
        }
        for owner in &p.procs {
            owner.store.db().unwrap().execute_batch("CREATE TEMP TRIGGER no_append BEFORE INSERT ON raft_log BEGIN SELECT RAISE(ABORT,'local SQLite failure'); END").unwrap();
        }
        if during_report {
            report(&mut p, "b", RAM);
        } else {
            marker(&mut p, "c");
        }
        assert!(
            p.procs
                .iter()
                .all(|o| o.is_stopped() && o.fatal_error().is_some())
        );
    }
}

#[test]
fn queued_expiry_leaves_the_command_and_leader_running() {
    let mut p = donor(&["a", "b", "c"]);
    let pending = p.append("unfinished");
    assert!(named(&pending, "append").is_some());
    let waiting = marker(&mut p, "c");
    let Rpc::Ack { fields, .. } = rpc(&waiting, "c", "ack") else {
        panic!()
    };
    assert!(fields.seq.is_none());
    let expired = p.at(460);
    assert!(named(&expired, "fence").is_none());
    assert!(named(&expired, "repair_ram_release").is_none());
    let committed = p.commit(&pending);
    p.execute(&committed);
    let digest = p.procs[0]
        .store
        .load()
        .unwrap()
        .applied_local_digest
        .unwrap();
    let ack = p.send("b", Rpc::MonsterOutcome { cmd_seq: 3, digest });
    assert!(
        ack.iter()
            .any(|o| o.to == "gate" && kind(&o.message) == "ack")
    );
}

fn reporting_follower() -> (Protocol, Rpc) {
    use monsterxt::{log::LogEntry, protocol::Entry};
    let mut p = Protocol::new(&["c", "a", "b"], Options::default());
    let run = run_id("a");
    p.peer(
        "a",
        Some(run.clone()),
        Rpc::Append {
            cid: 1,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: false,
            run_active: false,
            repl_cancelled: Some(false),
            data: None,
        },
    );
    let append = Rpc::Append {
        cid: 2,
        term: 1,
        seq_p: 0,
        term_p: 0,
        commit_seq: 1,
        repair_required: false,
        run_active: true,
        repl_cancelled: None,
        data: Some(vec![LogEntry {
            term: 1,
            entry: Entry::RepairBegin {
                target: "b".into(),
                repair_nonce: run_id("b"),
            }
            .encode()
            .unwrap(),
        }]),
    };
    let o = p.peer("a", Some(run), append);
    assert!(named(&o, "repair_ram_pin").is_none());
    let report = rpc(&o, "a", "repair_report");
    (p, report)
}
#[test]
fn missing_report_ack_retries_first_hash_until_definitive_rejection() {
    let (mut p, original) = reporting_follower();
    assert!(matches!(
        original,
        Rpc::RepairReport {
            seq: 1,
            checkpoint_digest,
            ..
        } if checkpoint_digest == monsterxt::protocol::digest_checkpoint(&run_id("a"), 1, &MODULE, &RAM).unwrap()
    ));
    assert!(named(&p.at(90), "repair_report").is_none());
    let retry = p.at(120);
    let resent = rpc(&retry, "a", "repair_report");
    assert_ne!(original.cid(), resent.cid());
    p.send(
        "a",
        Rpc::Err {
            cid: resent.cid().unwrap(),
            term: 1,
            error: monsterxt::Error::new(Code::RepairFailed, "inactive repair"),
            log_seq: None,
        },
    );
    assert!(named(&p.at(240), "repair_report").is_none());
}
#[test]
fn next_applied_command_invalidates_pending_report_retry() {
    use monsterxt::{Bytes, log::LogEntry, protocol::Entry};
    let (mut p, _) = reporting_follower();
    p.at(90);
    let data = LogEntry {
        term: 1,
        entry: Entry::Cmd {
            items: vec![Bytes::new()],
            match_index: vec![1, 1, 1],
        }
        .encode()
        .unwrap(),
    };
    let cmd = p.send(
        "a",
        Rpc::Append {
            cid: 3,
            term: 1,
            seq_p: 1,
            term_p: 1,
            commit_seq: 2,
            repair_required: false,
            run_active: true,
            data: Some(vec![data]),
            repl_cancelled: None,
        },
    );
    assert!(named(&cmd, "execute").is_some());
    assert!(named(&p.at(120), "repair_report").is_none());
}
#[test]
fn repair_input_validate_rejects_malformed_reply_shape() {
    let bad = RepairInput::RepairRamPinResult {
        frame: monsterxt::wire::encode_frame(&Value::Map(vec![
            ("cid".into(), 1u64.into()),
            ("type".into(), "bogus".into()),
        ]))
        .unwrap(),
    };
    assert_eq!(bad.validate().unwrap_err().code, Some(Code::RpcIllegal));
}
#[test]
fn repair_begin_while_cmd_is_pending_is_corrupt() {
    use monsterxt::{Bytes, log::LogEntry, protocol::Entry};
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    let run = run_id("b");
    p.peer(
        "b",
        Some(run.clone()),
        Rpc::Append {
            cid: 1,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: false,
            run_active: false,
            repl_cancelled: Some(false),
            data: None,
        },
    );
    let cmd_out = p.send(
        "b",
        Rpc::Append {
            cid: 2,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 1,
            repair_required: false,
            run_active: true,
            repl_cancelled: None,
            data: Some(vec![LogEntry {
                term: 1,
                entry: Entry::Cmd {
                    items: vec![Bytes::from_static(b"x")],
                    match_index: vec![0, 0, 0],
                }
                .encode()
                .unwrap(),
            }]),
        },
    );
    p.execute(&cmd_out);
    // Now pending_command is set (seq 1). Appending RepairBegin at seq 2 before SYNC must fail with MonsterCorrupt.
    p.send(
        "b",
        Rpc::Append {
            cid: 3,
            term: 1,
            seq_p: 1,
            term_p: 1,
            commit_seq: 2,
            repair_required: false,
            run_active: true,
            repl_cancelled: None,
            data: Some(vec![LogEntry {
                term: 1,
                entry: Entry::RepairBegin {
                    target: "c".into(),
                    repair_nonce: run_id("c"),
                }
                .encode()
                .unwrap(),
            }]),
        },
    );
    assert_eq!(
        p.procs[0].fatal_error().and_then(|e| e.code),
        Some(Code::MonsterCorrupt)
    );
}
#[test]
fn target_warns_and_retries_on_negative_and_mismatched_repair_seq() {
    use monsterxt::rpc::ReplyFields;
    use std::{cell::RefCell, rc::Rc};

    // Negative seq on repair_request ACK warns with RpcIllegal and retries without crashing Proc.
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    let warnings = Rc::new(RefCell::new(Vec::new()));
    let w = warnings.clone();
    p.procs[0]
        .diagnostics
        .on_warn(move |err| w.borrow_mut().push(err.code));
    let run = run_id("b");
    let out = p.peer(
        "b",
        Some(run.clone()),
        Rpc::Append {
            cid: 1,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: true,
            run_active: true,
            repl_cancelled: Some(false),
            data: None,
        },
    );
    let req_cid = rpc(&out, "b", "repair_request").cid().unwrap();
    p.peer(
        "b",
        Some(run.clone()),
        Rpc::Ack {
            cid: req_cid,
            term: 1,
            fields: ReplyFields {
                seq: Some(-1),
                ready: Some(false),
                ..Default::default()
            },
        },
    );
    assert!(
        p.procs
            .iter()
            .all(|proc| proc.is_open() && proc.fatal_error().is_none())
    );
    assert_eq!(
        warnings.borrow().last().copied(),
        Some(Some(Code::RpcIllegal))
    );
    let retry_out = p.at(p.now + 200);
    assert!(
        rpc(&retry_out, "b", "repair_request").cid().is_some(),
        "negative seq schedules bounded retry"
    );

    // Mismatched seq between repair_request ACK and repair_status ACK warns and retries cleanly.
    let mut p2 = Protocol::new(&["a", "b", "c"], Options::default());
    let warnings2 = Rc::new(RefCell::new(Vec::new()));
    let w2 = warnings2.clone();
    p2.procs[0]
        .diagnostics
        .on_warn(move |err| w2.borrow_mut().push(err.code));
    let out2 = p2.peer(
        "b",
        Some(run.clone()),
        Rpc::Append {
            cid: 1,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: true,
            run_active: true,
            repl_cancelled: Some(false),
            data: None,
        },
    );
    let req_cid2 = rpc(&out2, "b", "repair_request").cid().unwrap();
    let status_out = p2.peer(
        "b",
        Some(run.clone()),
        Rpc::Ack {
            cid: req_cid2,
            term: 1,
            fields: ReplyFields {
                seq: Some(5),
                ready: Some(false),
                ..Default::default()
            },
        },
    );
    let status_cid = rpc(&status_out, "b", "repair_status").cid().unwrap();
    p2.peer(
        "b",
        Some(run),
        Rpc::Ack {
            cid: status_cid,
            term: 1,
            fields: ReplyFields {
                seq: Some(6),
                ready: Some(true),
                checkpoint_digest: Some([1; 16].into()),
                db1_hash: Some([2; 16].into()),
                db1_pages: Some(1),
                ram_size: Some(0),
                repair_pages: Some(1),
                ..Default::default()
            },
        },
    );
    assert!(
        p2.procs
            .iter()
            .all(|proc| proc.is_open() && proc.fatal_error().is_none())
    );
    assert_eq!(
        warnings2.borrow().last().copied(),
        Some(Some(Code::RpcIllegal))
    );
    let retry_status = p2.at(p2.now + 200);
    assert!(
        rpc(&retry_status, "b", "repair_status").cid().is_some(),
        "mismatched seq schedules bounded status retry"
    );
}

#[test]
fn repair_retired_caps_at_128_fifo_and_ram_reads_cap_at_4() {
    let mut p = donor(&["a", "b", "c"]);
    // Keep one uncommitted command in flight so each RepairRequest stays in PHASE_QUEUED (seq=None).
    p.append("hold");
    let mut nonces = Vec::new();
    for i in 1u64..=129 {
        let nonce = format!("{i:016x}");
        let req = p.send(
            "c",
            Rpc::RepairRequest {
                cid: 1_000 + i,
                repair_nonce: nonce.clone(),
            },
        );
        assert!(
            rpc(&req, "c", "ack").cid().is_some(),
            "request {i} admitted"
        );
        p.send(
            "c",
            Rpc::RepairCancel {
                seq: None,
                repair_nonce: nonce.clone(),
            },
        );
        nonces.push(nonce);
    }
    let oldest = p.send(
        "c",
        Rpc::RepairRequest {
            cid: 2_000,
            repair_nonce: nonces[0].clone(),
        },
    );
    assert!(
        rpc(&oldest, "c", "ack").cid().is_some(),
        "oldest nonce evicted after 128 newer retirements"
    );
    p.send(
        "c",
        Rpc::RepairCancel {
            seq: None,
            repair_nonce: nonces[0].clone(),
        },
    );
    // Retiring nonces[0] again evicts nonces[1]; nonces[2] and nonces[128] remain retired.
    let still_retired = p.send(
        "c",
        Rpc::RepairRequest {
            cid: 2_001,
            repair_nonce: nonces[128].clone(),
        },
    );
    assert!(
        matches!(rpc(&still_retired, "c", "err"), Rpc::Err { error, .. } if error.code == Some(Code::RepairFailed)),
        "recent nonce stays retired"
    );
    let evicted_second = p.send(
        "c",
        Rpc::RepairRequest {
            cid: 2_002,
            repair_nonce: nonces[1].clone(),
        },
    );
    assert!(
        rpc(&evicted_second, "c", "ack").cid().is_some(),
        "second oldest nonce evicted on 129th active retirement"
    );
    p.send(
        "c",
        Rpc::RepairCancel {
            seq: None,
            repair_nonce: nonces[1].clone(),
        },
    );

    // Concurrent RAM read cap of 4 during PHASE_COPY.
    let mut p = donor(&["a", "b", "c"]);
    let plan = marker(&mut p, "c");
    capture(&mut p, &plan);
    report(&mut p, "b", RAM);
    assert!(ready(&mut p, "c"));

    let mut read_cids = Vec::new();
    for i in 1u64..=4 {
        let out = p.send(
            "c",
            Rpc::RepairRead {
                cid: 3_000 + i,
                seq: 3,
                source: monsterxt::rpc::RepairSource::Ram,
                start: 0,
                count: 4,
                repair_nonce: run_id("c"),
            },
        );
        let req = named(&out, "repair_ram_read").expect("ram read forwarded to apply");
        read_cids.push(field(&req, "cid").unwrap().clone());
    }
    let fifth = p.send(
        "c",
        Rpc::RepairRead {
            cid: 3_005,
            seq: 3,
            source: monsterxt::rpc::RepairSource::Ram,
            start: 0,
            count: 4,
            repair_nonce: run_id("c"),
        },
    );
    assert!(
        matches!(rpc(&fifth, "c", "err"), Rpc::Err { error, .. } if error.code == Some(Code::RepairBusy)),
        "5th concurrent RAM read rejected with REPAIR_BUSY"
    );
    assert!(p.procs.iter().all(|proc| proc.fatal_error().is_none()));

    let run = p.status.as_ref().unwrap().run.clone().unwrap();
    let reply = Value::Map(vec![
        ("type".into(), "ack".into()),
        ("cid".into(), read_cids.pop().unwrap()),
        ("run".into(), run.into()),
        ("seq".into(), 3.into()),
        ("offset".into(), 0.into()),
        ("data".into(), Value::Binary(vec![0; 4])),
    ]);
    p.input(Input::Repair(RepairInput::RepairRamReadResult {
        frame: monsterxt::wire::encode_frame(&reply).unwrap(),
    }));
    let sixth = p.send(
        "c",
        Rpc::RepairRead {
            cid: 3_006,
            seq: 3,
            source: monsterxt::rpc::RepairSource::Ram,
            start: 0,
            count: 4,
            repair_nonce: run_id("c"),
        },
    );
    assert!(
        named(&sixth, "repair_ram_read").is_some(),
        "RAM read accepted again after one completes"
    );
}
