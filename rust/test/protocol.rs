#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Code,
    engine::{Options, Retention},
    local::Input,
    protocol::{ApplyFailure, ApplyReply},
    rpc::Rpc,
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
            cid: nonce("ok"),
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
            append_timeout: 55,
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
            cid: nonce("b1"),
            cmd_seq: e.seq,
            digest: [99; 16].into(),
        },
    );
    p.send(
        "b",
        Rpc::MonsterOutcome {
            cid: nonce("b2"),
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
                Rpc::MonsterTrap {
                    cid: nonce(id),
                    cmd_seq: e.seq,
                }
            } else {
                Rpc::MonsterOutcome {
                    cid: nonce(id),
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
        reply: ApplyReply::Failure(ApplyFailure {
            cid: e.cid,
            tick_count: e.tick_count,
            error: monsterxt::Error::new(Code::ApplyError, "guest trapped"),
        }),
    });
    assert!(matching(&out, Code::ApplyError));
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
fn attached_follower_times_out_without_campaigning_again_and_forward_wait_is_soft() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            append_timeout: 52,
            ..Default::default()
        },
    );
    let leader = nonce("b");
    let hb = Rpc::Append {
        cid: nonce("join"),
        term: 5,
        seq_p: 0,
        commit_seq: 0,
        repair_required: false,
        established: false,
        data: None,
        repl_cancelled: Some(false),
    };
    let out = p.peer("b", &leader, Some(leader.clone()), hb);
    let ask = rpc(&out, "b", "nonce_request");
    p.peer(
        "b",
        &leader,
        Some(leader.clone()),
        Rpc::Nonce {
            cid: ask.cid().unwrap().into(),
            requested_nonce: Some(leader.clone()),
        },
    );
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
    assert!(matching(&lost, Code::NotLeader));
    assert!(named(&lost, "vote_request").is_none());
}
