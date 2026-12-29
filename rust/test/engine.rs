#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Code,
    engine::Options,
    rpc::{ReplyFields, Rpc},
};

#[test]
fn leader_waits_for_initial_ram_quorum_and_ignores_stale_vote_cids() {
    let mut p = Protocol::new(&["a", "b", "c", "d", "e"], Options::default());
    let out = p.at(400);
    let ask = rpc(&out, "b", "vote_request");
    let vote = ask.cid().unwrap();
    let term = ask.term().unwrap();
    p.peer(
        "b",
        None,
        Rpc::Vote {
            cid: vote.wrapping_add(1),
            term,
            vote_granted: true,
        },
    );
    assert_eq!(
        p.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Candidate
    );
    p.peer(
        "b",
        None,
        Rpc::Vote {
            cid: vote,
            term,
            vote_granted: true,
        },
    );
    assert_eq!(
        p.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Candidate
    );
    let beats = p.peer(
        "c",
        None,
        Rpc::Vote {
            cid: vote,
            term,
            vote_granted: true,
        },
    );
    assert_eq!(p.procs[0].store.log.seq, 0);
    p.append("queued");
    let b = rpc(&beats, "b", "append");
    let c = rpc(&beats, "c", "append");
    let ok = ReplyFields {
        seq: Some(0),
        ready: Some(true),
        ..Default::default()
    };
    p.ack("b", &b, ok.clone());
    assert_eq!(p.procs[0].store.log.seq, 0);
    p.ack("c", &c, ok);
    assert_eq!(p.procs[0].store.log.seq, 1);
}
#[test]
fn data_resends_keep_cid_and_original_commit_deadline_with_fractional_timing() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            election_timeout: std::time::Duration::from_millis(300),
            append_timeout: std::time::Duration::from_millis(53),
            ..Default::default()
        },
    );
    p.leader();
    let initial = p.append("lost");
    let request = rpc(&initial, "b", "append");
    assert!(named(&p.at(415), "append").is_none());
    for at in [416, 432, 448] {
        let retry = p.at(at);
        let same = rpc(&retry, "b", "append");
        assert_eq!(same.cid(), request.cid());
    }
    let end = p.at(453);
    assert!(
        !matching(&end, Code::NotLeader),
        "leader should step down without fencing on append timeout: {end:?}"
    );
    assert_eq!(
        p.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Follower
    );
    let failure = named(&end, "err").unwrap();
    assert_eq!(
        monsterxt::rpc::field(&failure, "code").unwrap().as_i64(),
        Some(Code::AppendTimeout.number())
    );
}
#[test]
fn input_ack_wins_at_deadline_and_execution_waits_for_replication() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            append_timeout: std::time::Duration::from_millis(53),
            ..Default::default()
        },
    );
    p.leader();
    let proposed = p.append("ack");
    assert!(named(&proposed, "execute").is_none());
    let req = rpc(&proposed, "b", "append");
    p.at(416);
    p.now = 453;
    let committed = p.ack(
        "b",
        &req,
        ReplyFields {
            seq: Some(1),
            ..Default::default()
        },
    );
    assert!(named(&committed, "execute").is_some());
    assert!(!matching(&committed, Code::NotLeader));
}
#[test]
fn new_leader_announcement_fences_an_attached_run_without_ack() {
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    p.leader();
    let rpc = Rpc::Append {
        cid: 99,
        term: 3,
        seq_p: 0,
        term_p: 0,
        commit_seq: 0,
        data: None,
        repl_cancelled: Some(false),
        repair_required: false,
        run_active: false,
    };
    let out = p.peer("b", Some(run_id("b")), rpc);
    assert!(matching(&out, Code::NotLeader));
    assert!(out.iter().all(|o| o.to != "b"));
}
#[test]
fn restarted_follower_enters_repair_on_run_active_append_even_when_repair_required_is_false() {
    let mut p = Protocol::new(&["b", "a", "c"], Options::default());
    let run = run_id("a");
    let out = p.peer(
        "a",
        Some(run.clone()),
        Rpc::Append {
            cid: 10,
            term: 2,
            seq_p: 5,
            term_p: 2,
            commit_seq: 5,
            repair_required: false,
            run_active: true,
            data: None,
            repl_cancelled: Some(true),
        },
    );
    assert_eq!(
        p.status.as_ref().unwrap().run.as_deref(),
        Some(run.as_str())
    );
    assert!(matches!(
        rpc(&out, "a", "repair_request"),
        Rpc::RepairRequest { .. }
    ));
    assert!(named(&out, "fence").is_none());
}

#[test]
fn retired_startup_cannot_commit_using_a_delayed_data_ack() {
    let mut p = Protocol::new(&["a", "b", "c", "d", "e"], Options::default());
    p.leader();
    p.agreement();
    let proposed = p.append("next");
    let old = rpc(&proposed, "b", "append");
    let other = rpc(&proposed, "c", "append");
    let run = p.status.as_ref().unwrap().run.clone();
    p.peer(
        "b",
        run,
        Rpc::RepairRequest {
            cid: 77,
            repair_nonce: run_id("new-b"),
        },
    );
    p.ack(
        "b",
        &old,
        ReplyFields {
            seq: Some(3),
            ..Default::default()
        },
    );
    let only_one = p.ack(
        "c",
        &other,
        ReplyFields {
            seq: Some(3),
            ..Default::default()
        },
    );
    assert!(named(&only_one, "execute").is_none());
    assert_eq!(p.status.as_ref().unwrap().commit_seq, 2);
}

#[test]
fn next_cmd_carries_sync_commit_and_other_peers_get_a_one_way_announcement() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            election_timeout: std::time::Duration::from_millis(300),
            append_timeout: std::time::Duration::from_millis(100),
            ..Default::default()
        },
    );
    p.leader();
    let cmd = p.append("first");
    let committed = p.commit(&cmd);
    let (executed, _) = p.execute(&committed);
    let digest = p.procs[0]
        .store
        .load()
        .unwrap()
        .applied_local_digest
        .unwrap();
    let sync = p.send(
        "b",
        Rpc::MonsterOutcome {
            cmd_seq: executed.seq,
            digest,
        },
    );
    p.append("next");
    let sync_req = rpc(&sync, "b", "append");
    let out = p.ack(
        "b",
        &sync_req,
        ReplyFields {
            seq: Some(2),
            ..Default::default()
        },
    );
    let data = rpc(&out, "b", "append");
    assert!(matches!(
        &data,
        Rpc::Append {
            seq_p: 2,
            commit_seq: 2,
            data: Some(_),
            ..
        }
    ));
    assert_eq!(out.iter().filter(|o| o.to == "b").count(), 1);
    assert!(matches!(
        rpc(&out, "c", "commit"),
        Rpc::Commit { seq: 2, .. }
    ));
    assert!(rpc(&out, "c", "commit").cid().is_none());
    // Drop the combined frame. The data retry carries the same commit and CID.
    let retried = p.at(p.now + 30);
    let retry = rpc(&retried, "b", "append");
    assert_eq!(retry.cid(), data.cid());
    assert!(matches!(
        retry,
        Rpc::Append {
            seq_p: 2,
            commit_seq: 2,
            data: Some(_),
            ..
        }
    ));
}

#[test]
fn one_way_commit_waits_for_local_data_and_a_periodic_heartbeat_recovers_its_loss() {
    let mut a = Protocol::new(&["a", "b", "c"], Options::default());
    let mut b = Protocol::new(&["b", "a", "c"], Options::default());
    let beats = a.leader();
    let run = a.status.as_ref().unwrap().run.clone().unwrap();
    let deliver = |b: &mut Protocol, message| b.peer("a", Some(run.clone()), message);
    let joined = deliver(&mut b, rpc(&beats, "b", "append"));
    assert!(named(&joined, "ack").is_some());
    let cmd = a.append("first");
    let committed = a.commit(&cmd);
    let hint = rpc(&committed, "b", "commit");
    assert!(hint.cid().is_none());
    // The commit message overtook the data. It cannot acknowledge or execute a missing entry.
    let early = deliver(&mut b, hint.clone());
    assert!(
        early
            .iter()
            .all(|o| o.to != "a" && kind(&o.message) != "execute")
    );
    let stored = deliver(&mut b, rpc(&cmd, "b", "append"));
    assert!(named(&stored, "ack").is_some());
    assert!(named(&stored, "execute").is_none());
    let wrong_term = deliver(&mut b, Rpc::Commit { seq: 1, term: 0 });
    assert!(named(&wrong_term, "execute").is_none());
    let heartbeat = rpc(&a.at(490), "b", "append");
    assert!(matches!(
        heartbeat,
        Rpc::Append {
            commit_seq: 1,
            data: None,
            ..
        }
    ));
    let recovered = deliver(&mut b, heartbeat);
    assert!(named(&recovered, "execute").is_some());
    assert!(named(&recovered, "ack").is_some());
    let duplicate = deliver(&mut b, hint);
    assert!(
        duplicate
            .iter()
            .all(|o| o.to != "a" && kind(&o.message) != "execute")
    );
}

#[test]
fn leader_accepts_higher_term_err_from_peer_with_null_run() {
    let mut a = Protocol::new(&["a", "b", "c"], Options::default());
    a.leader();
    let beats = a.at(a.now + 60);
    let beat = rpc(&beats, "b", "append");
    let cid = beat.cid().unwrap();
    let old_term = a.status.as_ref().unwrap().term;
    let out = a.peer(
        "b",
        None,
        Rpc::Err {
            cid,
            term: old_term + 1,
            error: monsterxt::Error::new(Code::TermDiff, "term is lesser"),
            log_seq: None,
        },
    );
    assert_eq!(a.status.as_ref().unwrap().term, old_term + 1);
    assert_eq!(
        a.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Follower
    );
    assert!(named(&out, "fence").is_none());
}

#[test]
fn vote_request_enforces_same_run_log_freshness_and_repair_needed_null_run() {
    use monsterxt::{log::LogEntry, protocol::Entry};
    let mut b = Protocol::new(&["b", "a", "c"], Options::default());
    let run = run_id("a");
    b.peer(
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
            data: None,
            repl_cancelled: Some(false),
        },
    );
    let cmd = Entry::Cmd {
        items: vec![monsterxt::Bytes::from_static(b"x")],
        match_index: vec![0, 0, 0],
    }
    .encode()
    .unwrap();
    b.peer(
        "a",
        Some(run.clone()),
        Rpc::Append {
            cid: 2,
            term: 2,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: false,
            run_active: true,
            data: Some(vec![LogEntry {
                term: 2,
                entry: cmd,
            }]),
            repl_cancelled: None,
        },
    );
    // Stale log (seq_p=0 < 1) on same run must be rejected.
    let stale = b.peer(
        "c",
        Some(run.clone()),
        Rpc::VoteRequest {
            cid: 10,
            term: 3,
            term_p: 0,
            seq_p: 0,
        },
    );
    assert!(matches!(
        rpc(&stale, "c", "vote"),
        Rpc::Vote {
            vote_granted: false,
            ..
        }
    ));
    // Mismatched run (None) on an attached node must be rejected even with high log.
    let wrong_run = b.peer(
        "c",
        None,
        Rpc::VoteRequest {
            cid: 11,
            term: 4,
            term_p: 4,
            seq_p: 10,
        },
    );
    assert!(matches!(
        rpc(&wrong_run, "c", "vote"),
        Rpc::Vote {
            vote_granted: false,
            ..
        }
    ));
    // Up-to-date candidate on the same run wins the vote.
    let ok = b.peer(
        "c",
        Some(run),
        Rpc::VoteRequest {
            cid: 12,
            term: 5,
            term_p: 2,
            seq_p: 1,
        },
    );
    assert!(matches!(
        rpc(&ok, "c", "vote"),
        Rpc::Vote {
            vote_granted: true,
            ..
        }
    ));

    // A node with repair_needed=true rejects votes from an active run and grants to run=None.
    let mut r = Protocol::new(&["c", "a", "b"], Options::default());
    let run_a = run_id("a");
    r.peer(
        "a",
        Some(run_a.clone()),
        Rpc::Append {
            cid: 1,
            term: 2,
            seq_p: 3,
            term_p: 2,
            commit_seq: 3,
            repair_required: true,
            run_active: true,
            data: None,
            repl_cancelled: Some(false),
        },
    );
    let deny_active = r.peer(
        "a",
        Some(run_a),
        Rpc::VoteRequest {
            cid: 20,
            term: 3,
            term_p: 2,
            seq_p: 3,
        },
    );
    assert!(matches!(
        rpc(&deny_active, "a", "vote"),
        Rpc::Vote {
            vote_granted: false,
            ..
        }
    ));
    // While donor `a` is live, unattached `b` cannot disrupt repair; once donor goes silent,
    // `r` can vote with `b` to form a fresh run.
    r.now += 100;
    let allow_fresh = r.peer(
        "b",
        None,
        Rpc::VoteRequest {
            cid: 21,
            term: 4,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert!(matches!(
        rpc(&allow_fresh, "b", "vote"),
        Rpc::Vote {
            vote_granted: true,
            ..
        }
    ));
}

#[test]
fn orphaned_repair_begin_from_dead_leader_is_a_noop_for_new_leader() {
    use monsterxt::{log::LogEntry, protocol::Entry};
    let mut b = Protocol::new(&["b", "a", "c"], Options::default());
    let run = run_id("a");
    b.peer(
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
            data: None,
            repl_cancelled: Some(false),
        },
    );
    // Old leader appended an uncommitted RepairBegin at seq=1, then died before committing it.
    let marker = Entry::RepairBegin {
        target: "c".into(),
        repair_nonce: run_id("c"),
    }
    .encode()
    .unwrap();
    b.peer(
        "a",
        Some(run.clone()),
        Rpc::Append {
            cid: 2,
            term: 1,
            seq_p: 0,
            term_p: 0,
            commit_seq: 0,
            repair_required: false,
            run_active: true,
            data: Some(vec![LogEntry {
                term: 1,
                entry: marker,
            }]),
            repl_cancelled: None,
        },
    );
    // b times out, campaigns on the same run, wins term 2, appends no-op at seq=2.
    let election = b.at(400);
    let ask = rpc(&election, "c", "vote_request");
    let vote_cid = ask.cid().unwrap();
    let term = ask.term().unwrap();
    let elected = b.peer(
        "c",
        Some(run.clone()),
        Rpc::Vote {
            cid: vote_cid,
            term,
            vote_granted: true,
        },
    );
    assert_eq!(
        b.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Leader
    );
    assert_eq!(b.procs[0].store.log.seq, 2);
    // Follower c acknowledges replication of seq=2 (the no-op), committing seq=1 (orphaned RepairBegin) and seq=2.
    let noop_req = rpc(&elected, "c", "append");
    let done = b.ack(
        "c",
        &noop_req,
        ReplyFields {
            seq: Some(2),
            ..Default::default()
        },
    );
    assert!(named(&done, "fence").is_none());
    assert!(named(&done, "repair_ram_pin").is_none());
    assert_eq!(b.procs[0].store.load().unwrap().applied_seq, 2);
}

#[test]
fn rpc_validates_vote_sentinels_and_future_append_entry_terms() {
    use monsterxt::log::LogEntry;
    for (term_p, seq_p) in [(-1, 0), (0, -1)] {
        let err = Rpc::VoteRequest {
            cid: 1,
            term: 1,
            term_p,
            seq_p,
        }
        .validate()
        .unwrap_err();
        assert_eq!(err.code, Some(Code::RpcIllegal));
    }
    let err = Rpc::Append {
        cid: 2,
        term: 1,
        seq_p: 0,
        term_p: 0,
        commit_seq: 0,
        repair_required: false,
        run_active: true,
        data: Some(vec![LogEntry {
            term: 2,
            entry: vec![],
        }]),
        repl_cancelled: None,
    }
    .validate()
    .unwrap_err();
    assert_eq!(err.code, Some(Code::RpcIllegal));
}

#[test]
fn non_leader_higher_term_vote_preserves_election_deadline() {
    let mut b = Protocol::new(
        &["b", "a", "c"],
        Options {
            election_timeout: std::time::Duration::from_millis(300),
            ..Options::default()
        },
    );
    // Advance clock partway through the election timeout and receive a higher-term vote.
    b.now = 200;
    b.peer(
        "a",
        None,
        Rpc::Vote {
            cid: 1,
            term: 2,
            vote_granted: false,
        },
    );
    assert_eq!(b.status.as_ref().unwrap().term, 2);
    // Original election deadline is in [300, 360); if reset at t=200 it would be >= 500.
    let election = b.at(370);
    assert_eq!(
        b.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Candidate,
        "election still fires on original deadline without being pushed back"
    );
    assert!(matches!(
        rpc(&election, "a", "vote_request"),
        Rpc::VoteRequest { term: 3, .. }
    ));
}

#[test]
fn cross_run_vote_request_does_not_bump_active_leader_term() {
    let mut a = Protocol::new(&["a", "b", "c"], Options::default());
    let votes = a.at(300);
    let vote = rpc(&votes, "b", "vote_request");
    a.peer(
        "b",
        None,
        Rpc::Vote {
            cid: vote.cid().unwrap(),
            term: 1,
            vote_granted: true,
        },
    );
    assert_eq!(
        a.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Leader
    );
    assert_eq!(a.status.as_ref().unwrap().term, 1);
    assert!(a.status.as_ref().unwrap().run.is_some());

    // Partitioned unattached node (run = None) with a runaway term must not step down active leader.
    let reply = a.peer(
        "c",
        None,
        Rpc::VoteRequest {
            cid: 99,
            term: 50,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(
        a.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Leader
    );
    assert_eq!(a.status.as_ref().unwrap().term, 1);
    assert!(matches!(
        rpc(&reply, "c", "vote"),
        Rpc::Vote {
            term: 1,
            vote_granted: false,
            ..
        }
    ));
}

#[test]
fn repairing_target_ignores_unattached_votes_while_donor_is_live() {
    let mut c = Protocol::new(&["c", "a", "b", "d", "e"], Options::default());
    let active_run = "0123456789abcdef".to_string();
    c.now = 10;
    let out = c.peer(
        "a",
        Some(active_run.clone()),
        Rpc::Append {
            cid: 1,
            term: 3,
            seq_p: 1,
            term_p: 3,
            commit_seq: 1,
            repair_required: true,
            run_active: true,
            data: None,
            repl_cancelled: Some(false),
        },
    );
    assert!(matches!(
        rpc(&out, "a", "repair_request"),
        Rpc::RepairRequest { .. }
    ));
    assert_eq!(c.status.as_ref().unwrap().term, 3);

    // While donor `a` is live (< election_timeout = 100 ms), unattached `d` (run = None)
    // must NOT bump `c`'s term or trigger TermDiff against `a`.
    c.now = 50;
    let reply = c.peer(
        "d",
        None,
        Rpc::VoteRequest {
            cid: 2,
            term: 4,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(c.status.as_ref().unwrap().term, 3);
    assert!(matches!(
        rpc(&reply, "d", "vote"),
        Rpc::Vote {
            term: 3,
            vote_granted: false,
            ..
        }
    ));

    // Donor heartbeat at term 3 still refreshes contact without TermDiff.
    c.now = 90;
    let hb = c.peer(
        "a",
        Some(active_run),
        Rpc::Append {
            cid: 3,
            term: 3,
            seq_p: 1,
            term_p: 3,
            commit_seq: 1,
            repair_required: true,
            run_active: true,
            data: None,
            repl_cancelled: Some(false),
        },
    );
    assert!(
        named(&hb, "err").is_none(),
        "live donor heartbeat must not receive TermDiff"
    );

    // Once donor contact goes silent for >= election_timeout, `c` can vote to form a fresh run.
    c.now = 200;
    let reply = c.peer(
        "d",
        None,
        Rpc::VoteRequest {
            cid: 4,
            term: 4,
            term_p: -1,
            seq_p: -1,
        },
    );
    assert_eq!(c.status.as_ref().unwrap().term, 4);
    assert!(matches!(
        rpc(&reply, "d", "vote"),
        Rpc::Vote {
            term: 4,
            vote_granted: true,
            ..
        }
    ));
}
