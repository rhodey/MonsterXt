#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Code,
    engine::Options,
    local::Input,
    rpc::{ReplyFields, Rpc},
};

#[test]
fn leader_waits_for_initial_ram_quorum_and_ignores_retired_votes() {
    let mut p = Protocol::new(&["a", "b", "c", "d", "e"], Options::default());
    let out = p.at(400);
    let ask = rpc(&out, "b", "vote_request");
    let vote = ask.cid().unwrap();
    let term = ask.term().unwrap();
    for id in ["b", "c"] {
        p.peer(
            id,
            &nonce(id),
            None,
            Rpc::Nonce {
                cid: vote.into(),
                requested_nonce: None,
            },
        );
    }
    p.peer(
        "b",
        &nonce("b"),
        None,
        Rpc::Vote {
            cid: vote.into(),
            term,
            vote_granted: true,
        },
    );
    // A replacement proves it now owns b's address while this campaign is live.
    let new = nonce("new-b");
    let challenge = p.peer(
        "b",
        &new,
        None,
        Rpc::VoteRequest {
            cid: nonce("campaign"),
            term: 0,
        },
    );
    let cid = rpc(&challenge, "b", "nonce_request")
        .cid()
        .unwrap()
        .to_owned();
    p.peer(
        "b",
        &new,
        None,
        Rpc::Nonce {
            cid,
            requested_nonce: Some(new.clone()),
        },
    );
    p.peer(
        "c",
        &nonce("c"),
        None,
        Rpc::Vote {
            cid: vote.into(),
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
        &nonce("b"),
        None,
        Rpc::Vote {
            cid: vote.into(),
            term,
            vote_granted: true,
        },
    );
    assert_eq!(
        p.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Candidate
    );
    let beats = p.peer(
        "b",
        &new,
        None,
        Rpc::Vote {
            cid: vote.into(),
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
    p.peer(
        "b",
        &new,
        Some(p.nonce.clone()),
        Rpc::Ack {
            cid: b.cid().unwrap().into(),
            term,
            fields: ok.clone(),
        },
    );
    assert_eq!(p.procs[0].store.log.seq, 0);
    p.ack("c", &c, ok);
    assert_eq!(p.procs[0].store.log.seq, 1);
}
#[test]
fn data_resends_keep_cid_and_original_commit_deadline_with_fractional_timing() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            election_timeout: 300,
            append_timeout: 53,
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
        matching(&end, Code::NotLeader),
        "missing leadership loss fence: {end:?}"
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
            append_timeout: 53,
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
        cid: nonce("replace"),
        term: 3,
        seq_p: 0,
        commit_seq: 0,
        data: None,
        repl_cancelled: Some(false),
        repair_required: false,
        established: false,
    };
    let out = p.peer("b", &nonce("b"), Some(nonce("b")), rpc);
    assert!(matching(&out, Code::NotLeader));
    assert!(out.iter().all(|o| o.to != "b"));
}
#[test]
fn delayed_nonce_reply_cannot_discover_an_unrelated_startup() {
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    let out = p.at(400);
    let ask = rpc(&out, "b", "vote_request");
    let cid = ask.cid().unwrap().to_owned();
    assert!(
        p.peer(
            "b",
            &nonce("stale"),
            None,
            Rpc::Nonce {
                cid: nonce("other"),
                requested_nonce: None
            }
        )
        .is_empty()
    );
    p.peer(
        "b",
        &nonce("stale"),
        None,
        Rpc::Vote {
            cid: cid.clone(),
            term: 1,
            vote_granted: true,
        },
    );
    assert_eq!(
        p.status.as_ref().unwrap().state,
        monsterxt::protocol::State::Candidate
    );
    let resent = p.peer(
        "b",
        &nonce("b"),
        None,
        Rpc::Nonce {
            cid: cid.clone(),
            requested_nonce: None,
        },
    );
    assert_eq!(
        rpc_to(&resent, "b", "vote_request").to_nonce,
        Some(nonce("b"))
    );
    let _ = p.input(Input::Tick);
}

#[test]
fn retired_startup_cannot_commit_using_a_delayed_data_ack() {
    let mut p = Protocol::new(&["a", "b", "c", "d", "e"], Options::default());
    p.leader();
    p.agreement();
    let proposed = p.append("next");
    let old = rpc(&proposed, "b", "append");
    let other = rpc(&proposed, "c", "append");
    let replace = nonce("new-b");
    let challenge = p.peer(
        "b",
        &replace,
        Some(p.nonce.clone()),
        Rpc::RepairRequest {
            cid: nonce("restarted"),
        },
    );
    let proof = rpc(&challenge, "b", "nonce_request");
    p.peer(
        "b",
        &replace,
        Some(p.nonce.clone()),
        Rpc::Nonce {
            cid: proof.cid().unwrap().into(),
            requested_nonce: Some(replace.clone()),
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
fn malformed_data_addressed_to_a_previous_startup_gets_discovery_only() {
    use monsterxt::{Bytes, peer::proto, wire};
    use prost::Message;
    let mut p = Protocol::new(&["a", "b", "c"], Options::default());
    let cid = nonce("bad-body");
    let id = |s: &str| Bytes::copy_from_slice(&wire::hash(s.as_bytes()));
    let payload = proto::Peer {
        to: "a".into(),
        from: "b".into(),
        cid: id("bad-body"),
        member_nonce: id("b"),
        to_nonce: Some(id("old-a")),
        run: Some(id("b")),
        body: Some(proto::peer::Body::Append(proto::Append::default())),
    }
    .encode_to_vec();
    let frame = wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap();
    let response = p.input(Input::ClusterMessage { frame });
    assert!(
        matches!(rpc(&response,"b","nonce"),Rpc::Nonce{cid:id,requested_nonce:Some(n)} if id==cid&&n==nonce("old-a"))
    );
    assert!(named(&response, "err").is_none());
    assert!(p.status.as_ref().unwrap().run.is_none());
}

#[test]
fn next_cmd_carries_sync_commit_and_other_peers_get_a_one_way_announcement() {
    let mut p = Protocol::new(
        &["a", "b", "c"],
        Options {
            election_timeout: 300,
            append_timeout: 100,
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
            cid: nonce("outcome"),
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
    let run = a.nonce.clone();
    let deliver = |b: &mut Protocol, message| b.peer("a", &run, Some(run.clone()), message);
    let challenge = deliver(&mut b, rpc(&beats, "b", "append"));
    let joined = deliver(
        &mut b,
        Rpc::Nonce {
            cid: rpc(&challenge, "a", "nonce_request").cid().unwrap().into(),
            requested_nonce: Some(run.clone()),
        },
    );
    assert!(named(&joined, "ack").is_some());
    let cmd = a.append("first");
    let committed = a.commit(&cmd);
    let hint = rpc(&committed, "b", "commit");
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
    let wrong_term = deliver(
        &mut b,
        Rpc::Commit {
            cid: nonce("old"),
            seq: 1,
            term: 0,
        },
    );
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
