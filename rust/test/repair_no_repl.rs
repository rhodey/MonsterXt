#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{Code, engine::Options, rpc::Rpc};
#[test]
fn current_run_cancelled_heartbeat_fences_both_procs_until_fresh_start() {
    let mut p = Protocol::new(&["b", "a", "c"], Options::default());
    let run = nonce("a");
    let heartbeat = |cancelled| Rpc::Append {
        cid: nonce("hb"),
        term: 2,
        seq_p: 0,
        commit_seq: 0,
        repair_required: false,
        established: false,
        data: None,
        repl_cancelled: Some(cancelled),
    };
    let out = p.peer("a", &run, Some(run.clone()), heartbeat(false));
    let challenge = rpc(&out, "a", "nonce_request");
    let ack = p.peer(
        "a",
        &run,
        Some(run.clone()),
        Rpc::Nonce {
            cid: challenge.cid().unwrap().into(),
            requested_nonce: Some(run.clone()),
        },
    );
    assert!(named(&ack, "ack").is_some());
    let fenced = p.send("a", heartbeat(true));
    assert!(matching(&fenced, Code::RepairNoRepl));
    for owner in &p.procs {
        assert_eq!(
            owner.store.load().unwrap().repair_state,
            Code::RepairNoRepl.number()
        );
    }
    assert!(p.at(400).is_empty());
}

#[test]
fn donor_keeps_normal_retention_during_copy_and_cancels_an_expired_suffix() {
    use monsterxt::{
        Value, engine::Retention, local::Input, repair::types::RepairInput, rpc::field,
    };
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
    let out = p.send(
        "c",
        Rpc::RepairRequest {
            cid: nonce("begin"),
        },
    );
    let commit = p.commit(&out);
    let pin = named(&commit, "repair_ram_pin").unwrap();
    let ack = Value::Map(vec![
        ("type".into(), "ack".into()),
        ("cid".into(), field(&pin, "cid").unwrap().clone()),
        ("run".into(), p.nonce.clone().into()),
        ("seq".into(), 3.into()),
        ("size".into(), 16.into()),
        ("ramHash".into(), Value::Binary(RAM.to_vec())),
        ("moduleHash".into(), Value::Binary(MODULE.to_vec())),
    ]);
    p.input(Input::Repair(RepairInput::RepairRamPinResult {
        reply: ack,
    }));
    p.send(
        "b",
        Rpc::RepairReport {
            cid: nonce("report"),
            seq: 3,
            checkpoint_digest: monsterxt::protocol::digest_checkpoint(&p.nonce, 3, &MODULE, &RAM)
                .unwrap(),
        },
    );
    p.agreement();
    p.agreement();
    for owner in &p.procs {
        assert!(owner.store.log.begin > 3);
    }
    let confirm = p.send(
        "c",
        Rpc::RepairInstalled {
            cid: nonce("installed"),
            seq: 3,
        },
    );
    assert!(named(&confirm, "repair_ram_release").is_some());
    let heartbeat = rpc(&p.at(490), "c", "append");
    assert!(matches!(
        heartbeat,
        Rpc::Append {
            repl_cancelled: Some(true),
            repair_required: false,
            ..
        }
    ));
}
