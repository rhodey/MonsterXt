#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Code,
    engine::{Options, Retention},
    local::{Input, LocalReply},
    protocol::{ApplyCompletion, Outcome},
    rpc::Rpc,
    storage::Receipt,
    wire,
};

#[test]
fn successful_caller_result_precedes_sync_commit_and_batching_preserves_order() {
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    p.leader();
    let proposal = p.append("one");
    let commit = p.commit(&proposal);
    p.append("two");
    let (e, done) = p.execute(&commit);
    assert!(named(&done, "ack").is_none());
    let hash = p.procs[0]
        .store
        .load()
        .unwrap()
        .applied_local_digest
        .unwrap();
    let decision = p.send(
        "b",
        Rpc::MonsterOutcome {
            cmd_seq: e.seq,
            digest: hash,
        },
    );
    assert!(
        decision
            .iter()
            .any(|o| o.to == "gate" && kind(&o.message) == "ack")
    );
    assert_eq!(p.procs[0].store.load().unwrap().applied_seq, 1);
    let rows = p.procs[0].store.log.range(2, 3, 2).unwrap();
    assert!(matches!(
        monsterxt::protocol::Entry::decode(&rows[0].entry).unwrap(),
        monsterxt::protocol::Entry::Sync { cmd_seq: 1, .. }
    ));
    assert!(matches!(
        monsterxt::protocol::Entry::decode(&rows[1].entry).unwrap(),
        monsterxt::protocol::Entry::Cmd { .. }
    ));
}
#[test]
fn first_report_counts_once_missing_outcome_has_separate_fatal_timeout() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            append_timeout: std::time::Duration::from_millis(55),
            ..Default::default()
        },
    );
    p.leader();
    let proposal = p.append("one");
    let commit = p.commit(&proposal);
    let (e, _) = p.execute(&commit);
    let h = p.procs[0]
        .store
        .load()
        .unwrap()
        .applied_local_digest
        .unwrap();
    p.send(
        "b",
        Rpc::MonsterOutcome {
            cmd_seq: e.seq,
            digest: [99; 16].into(),
        },
    );
    p.send(
        "b",
        Rpc::MonsterOutcome {
            cmd_seq: e.seq,
            digest: h,
        },
    );
    assert_eq!(p.procs[0].store.log.seq, 1);
    assert!(matching(&p.at(455), Code::RepairOutcomeTimeout));
}
#[test]
fn dissenting_majority_or_trap_makes_leader_quorum_impossible() {
    for trap in [true, false] {
        let mut p = Protocol::new(&["a", "b", "c"], Options::default());
        p.leader();
        let proposal = p.append("one");
        let commit = p.commit(&proposal);
        let (e, _) = p.execute(&commit);
        let mut last = vec![];
        for id in ["b", "c"] {
            let msg = if trap {
                Rpc::MonsterTrap { cmd_seq: e.seq }
            } else {
                Rpc::MonsterOutcome {
                    cmd_seq: e.seq,
                    digest: [77; 16].into(),
                }
            };
            last = p.send(id, msg);
        }
        assert!(matching(&last, Code::RepairNoQuorum));
        assert_eq!(p.procs[0].store.log.seq, 1);
    }
}
#[test]
fn guest_trap_fences_the_leader() {
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    p.leader();
    let proposal = p.append("one");
    let commit = p.commit(&proposal);
    let v = named(&commit, "execute").unwrap();
    let e: monsterxt::protocol::Execute = rmpv::ext::from_value(v).unwrap();
    let out = p.input(Input::ApplyResult {
        frame: wire::encode_frame(&LocalReply::Err {
            cid: e.cid,
            tick_count: Some(e.tick_count),
            error: monsterxt::Error::new(Code::ApplyError, "guest trapped"),
        })
        .unwrap(),
    });
    assert!(matching(&out, Code::ApplyError));
}

#[test]
fn corrupted_apply_result_frame_and_mismatched_digest_fail_both_procs() {
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    p.leader();
    let proposal = p.append("one");
    let commit = p.commit(&proposal);
    let v = named(&commit, "execute").unwrap();
    let e: monsterxt::protocol::Execute = rmpv::ext::from_value(v).unwrap();
    let outcomes = vec![Outcome::Fulfilled(bytes::Bytes::from_static(b"ok"))];
    let local_digest =
        monsterxt::protocol::digest_cmd(&e.run, e.seq, &MODULE, &RAM, &outcomes).unwrap();
    let mut bad_frame = wire::encode_frame(&LocalReply::completion(ApplyCompletion {
        cid: e.cid,
        tick_count: e.tick_count,
        receipt: Receipt {
            seq: e.seq,
            entry_hash: e.entry_hash,
            local_digest,
        },
        outcomes: outcomes.clone(),
        ram_hash: RAM,
    }))
    .unwrap()
    .to_vec();
    let last = bad_frame.len() - 1;
    bad_frame[last] ^= 0xff;
    let out = p.input(Input::ApplyResult {
        frame: bad_frame.into(),
    });
    assert!(out.is_empty());
    for proc in &p.procs {
        assert!(proc.is_stopped());
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::FrameCorrupt));
    }

    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    p.leader();
    let proposal = p.append("one");
    let commit = p.commit(&proposal);
    let v = named(&commit, "execute").unwrap();
    let e: monsterxt::protocol::Execute = rmpv::ext::from_value(v).unwrap();
    let mut tampered = [0u8; 16];
    let raw = monsterxt::protocol::digest_cmd(&e.run, e.seq, &MODULE, &RAM, &outcomes).unwrap();
    tampered[..raw.as_slice().len()].copy_from_slice(raw.as_slice());
    tampered[0] ^= 1;
    let out = p.input(Input::ApplyResult {
        frame: wire::encode_frame(&LocalReply::completion(ApplyCompletion {
            cid: e.cid,
            tick_count: e.tick_count,
            receipt: Receipt {
                seq: e.seq,
                entry_hash: e.entry_hash,
                local_digest: tampered.into(),
            },
            outcomes,
            ram_hash: RAM,
        }))
        .unwrap(),
    });
    assert!(out.is_empty());
    for proc in &p.procs {
        assert!(proc.is_stopped());
        assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
    }
}
#[test]
fn pruning_happens_after_sync_and_preserves_two_applied_entries() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            keep: Some(Retention {
                target: 2,
                trigger: 3,
            }),
            ..Default::default()
        },
    );
    p.leader();
    p.agreement();
    for owner in &p.procs {
        assert_eq!(owner.store.log.begin, 1);
    }
}

#[test]
fn attached_follower_campaigns_on_same_run_after_election_timeout_and_forward_wait_is_soft() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            append_timeout: std::time::Duration::from_millis(52),
            ..Default::default()
        },
    );
    let leader = run_id("b");
    let hb = Rpc::Append {
        cid: 1,
        term: 5,
        seq_p: 0,
        term_p: 0,
        commit_seq: 0,
        repair_required: false,
        run_active: false,
        data: None,
        repl_cancelled: Some(false),
    };
    p.peer("b", Some(leader.clone()), hb);
    let forwarded = p.append("forward");
    assert!(named(&forwarded, "fwd_cmd").is_some());
    let timeout = p.at(52);
    let err = named(&timeout, "err").unwrap();
    assert_eq!(
        monsterxt::rpc::field(&err, "code").and_then(monsterxt::Value::as_i64),
        Some(Code::AppendTimeout.number())
    );
    assert!(!matching(&timeout, Code::NotLeader));
    let lost = p.at(400);
    assert!(!matching(&lost, Code::NotLeader));
    assert!(matches!(
        rpc(&lost, "b", "vote_request"),
        Rpc::VoteRequest {
            term: 6,
            term_p: 0,
            seq_p: 0,
            ..
        }
    ));
    assert_eq!(
        p.status.as_ref().unwrap().run.as_deref(),
        Some(leader.as_str())
    );
}

#[test]
fn apply_sync_rejects_agree_or_disagree_contradicting_local_digest() {
    for (name, agree, disagree, flip_digest, message) in [
        (
            "agree contradicts local digest",
            vec!["a".into(), "b".into()],
            vec![],
            true,
            "SYNC agree contradicts local digest",
        ),
        (
            "disagree contradicts local digest",
            vec!["b".into(), "c".into()],
            vec!["a".into()],
            false,
            "SYNC disagree contradicts local digest",
        ),
    ] {
        let mut p = Protocol::new(&["a", "b", "c"], Options::default());
        p.leader();
        let proposal = p.append("one");
        let commit = p.commit(&proposal);
        let (e, _) = p.execute(&commit);
        let local_digest = p.procs[0]
            .store
            .load()
            .unwrap()
            .applied_local_digest
            .unwrap();
        let sync_digest = if flip_digest {
            [99; 16].into()
        } else {
            local_digest
        };
        let sync = monsterxt::protocol::Entry::Sync {
            cmd_seq: e.seq,
            quorum: true,
            digest: sync_digest,
            agree,
            disagree,
        };
        let term = p.status.as_ref().unwrap().term;
        let run = p.status.as_ref().unwrap().run.clone();
        let out = p.peer(
            "b",
            run,
            Rpc::Append {
                cid: 99,
                term: term + 1,
                seq_p: e.seq,
                term_p: term,
                commit_seq: e.seq + 1,
                repair_required: false,
                run_active: true,
                data: Some(vec![monsterxt::log::LogEntry {
                    term: term + 1,
                    entry: wire::encode_payload(&sync).unwrap(),
                }]),
                repl_cancelled: None,
            },
        );
        assert!(out.is_empty(), "{name}");
        for proc in &p.procs {
            assert!(proc.is_stopped(), "{name}");
            let error = proc.fatal_error().expect("contradictory SYNC must fail");
            assert_eq!(error.code, Some(Code::MonsterCorrupt), "{name}");
            assert_eq!(error.message, message, "{name}");
        }
    }
}
