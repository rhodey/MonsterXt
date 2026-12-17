#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{Code, engine::Options, rpc::Rpc};
#[test]
fn current_run_cancelled_heartbeat_fences_both_procs_until_fresh_start() {
    let mut p = Protocol::new(&["b", "a", "c"], Options::default());
    let run = run_id("a");
    let heartbeat = |cid, cancelled| Rpc::Append {
        cid,
        term: 2,
        seq_p: 0,
        term_p: 0,
        commit_seq: 0,
        repair_required: false,
        run_active: false,
        data: None,
        repl_cancelled: Some(cancelled),
    };
    let ack = p.peer("a", Some(run), heartbeat(1, false));
    assert!(named(&ack, "ack").is_some());
    let fenced = p.send("a", heartbeat(2, true));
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
    let run = p.status.as_ref().unwrap().run.clone().unwrap();
    let repair_nonce = run_id("c");
    let out = p.send(
        "c",
        Rpc::RepairRequest {
            cid: 10,
            repair_nonce: repair_nonce.clone(),
        },
    );
    let commit = p.commit(&out);
    let pin = named(&commit, "repair_ram_pin").unwrap();
    let ack = Value::Map(vec![
        ("type".into(), "ack".into()),
        ("cid".into(), field(&pin, "cid").unwrap().clone()),
        ("run".into(), run.clone().into()),
        ("seq".into(), 3.into()),
        ("size".into(), 16.into()),
        ("ramHash".into(), Value::Binary(RAM.to_vec())),
        ("moduleHash".into(), Value::Binary(MODULE.to_vec())),
    ]);
    p.input(Input::Repair(RepairInput::RepairRamPinResult {
        frame: monsterxt::wire::encode_frame(&ack).unwrap(),
    }));
    p.send(
        "b",
        Rpc::RepairReport {
            cid: 11,
            seq: 3,
            checkpoint_digest: monsterxt::protocol::digest_checkpoint(&run, 3, &MODULE, &RAM)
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
            cid: 12,
            seq: 3,
            repair_nonce,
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
