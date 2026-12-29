#[path = "support/protocol.rs"]
mod harness;
use harness::*;
use monsterxt::{
    Bytes, Code, Value,
    engine::Options,
    local::Input,
    repair::types::{RepairInput, RepairOptions},
    rpc::{RepairSource, ReplyFields, Rpc, field},
};

fn target() -> (Protocol, Outputs) {
    let mut p = Protocol::new(
        &["c", "a", "b"],
        Options {
            append_timeout: std::time::Duration::from_millis(90),
            repair: RepairOptions {
                pages: 1,
                timeout: std::time::Duration::from_millis(250),
            },
            ..Default::default()
        },
    );
    let run = run_id("a");
    let begins = p.peer(
        "a",
        Some(run),
        Rpc::Append {
            cid: 1,
            seq_p: 3,
            term_p: 2,
            term: 2,
            commit_seq: 3,
            repair_required: true,
            run_active: true,
            data: None,
            repl_cancelled: Some(false),
        },
    );
    (p, begins)
}
fn inventory(p: &mut Protocol, reqs: &Outputs, ram_size: usize) -> Outputs {
    let first = rpc(reqs, "a", "repair_request");
    let out = p.ack(
        "a",
        &first,
        ReplyFields {
            seq: None,
            ready: Some(false),
            ..Default::default()
        },
    );
    let poll = rpc(&out, "a", "repair_status");
    p.ack(
        "a",
        &poll,
        ReplyFields {
            seq: Some(3),
            ready: Some(true),
            db1_pages: Some(1),
            db1_hash: Some([8; 16].into()),
            checkpoint_digest: Some(
                monsterxt::protocol::digest_checkpoint(&run_id("a"), 3, &MODULE, &RAM).unwrap(),
            ),
            repair_pages: Some(8),
            ram_size: Some(ram_size),
            ..Default::default()
        },
    )
}
fn pages(p: &mut Protocol, out: &Outputs) -> Outputs {
    let req = rpc(out, "a", "repair_read");
    assert!(matches!(
        req,
        Rpc::RepairRead {
            source: RepairSource::Db1,
            start: 1,
            count: 1,
            ..
        }
    ));
    p.ack(
        "a",
        &req,
        ReplyFields {
            seq: Some(3),
            start: Some(1),
            pages: Some(vec![Bytes::from_static(b"page")]),
            page_count: Some(1),
            ..Default::default()
        },
    )
}
fn staged(p: &mut Protocol, out: &Outputs) -> Outputs {
    let msg = named(out, "repair_ram_stage").unwrap();
    let mut fields = vec![("type".into(), "ack".into())];
    for key in ["run", "seq", "cid", "offset"] {
        fields.push((key.into(), field(&msg, key).unwrap().clone()));
    }
    p.input(Input::Repair(RepairInput::RepairRamStageResult {
        frame: monsterxt::wire::encode_frame(&Value::Map(fields)).unwrap(),
    }))
}
#[test]
fn target_negotiates_chunks_locally_and_waits_for_each_stage() {
    let (mut p, req) = target();
    let first = inventory(&mut p, &req, 4097);
    let mut current = pages(&mut p, &first);
    for (start, count) in [(0, 4096), (4096, 1)] {
        let req = rpc(&current, "a", "repair_read");
        assert!(
            matches!(req,Rpc::RepairRead{source:RepairSource::Ram,start:s,count:c,..} if s==start && c==count)
        );
        let stage = p.ack(
            "a",
            &req,
            ReplyFields {
                seq: Some(3),
                start: Some(start),
                data: Some(vec![4; count].into()),
                ..Default::default()
            },
        );
        assert!(named(&stage, "repair_read").is_none());
        current = staged(&mut p, &stage);
    }
    assert!(named(&current, "repair_install").is_some());
}
#[test]
fn empty_ram_is_staged_once_and_confirmation_retries_until_total_deadline() {
    let (mut p, req) = target();
    let first = inventory(&mut p, &req, 0);
    let stage = pages(&mut p, &first);
    let install = staged(&mut p, &stage);
    let msg = named(&install, "repair_install").unwrap();
    let install_frame = |cid: u64| {
        monsterxt::wire::encode_frame(&Value::Map(vec![
            ("type".into(), "ack".into()),
            ("cid".into(), cid.into()),
            ("run".into(), run_id("a").into()),
            ("seq".into(), 3.into()),
            ("moduleHash".into(), Value::Binary(MODULE.to_vec())),
            ("ramHash".into(), Value::Binary(RAM.to_vec())),
        ]))
        .unwrap()
    };
    let confirm = p.input(Input::Repair(RepairInput::RepairInstallResult {
        frame: install_frame(field(&msg, "cid").unwrap().as_u64().unwrap()),
    }));
    assert!(named(&confirm, "repair_installed").is_some());
    p.at(90);
    let retry = p.at(120);
    assert!(named(&retry, "repair_installed").is_some());
    let expiry = p.at(250);
    assert!(matching(&expiry, Code::RepairTimeout));
    assert!(named(&expiry, "repair_cancel").is_some());
}
#[test]
fn duplicate_repair_instruction_after_confirmation_only_repeats_confirmation() {
    let (mut p, req) = target();
    let first = inventory(&mut p, &req, 0);
    let stage = pages(&mut p, &first);
    let install = staged(&mut p, &stage);
    let msg = named(&install, "repair_install").unwrap();
    let out = p.input(Input::Repair(RepairInput::RepairInstallResult {
        frame: monsterxt::wire::encode_frame(&Value::Map(vec![
            ("type".into(), "ack".into()),
            (
                "cid".into(),
                field(&msg, "cid").unwrap().as_u64().unwrap().into(),
            ),
            ("run".into(), run_id("a").into()),
            ("seq".into(), 3.into()),
            ("moduleHash".into(), Value::Binary(MODULE.to_vec())),
            ("ramHash".into(), Value::Binary(RAM.to_vec())),
        ]))
        .unwrap(),
    }));
    let confirm = rpc(&out, "a", "repair_installed");
    p.ack(
        "a",
        &confirm,
        ReplyFields {
            seq: Some(3),
            ..Default::default()
        },
    );
    let repeated = p.send(
        "a",
        Rpc::Append {
            cid: 2,
            seq_p: 3,
            term_p: 2,
            term: 2,
            commit_seq: 3,
            repair_required: true,
            run_active: true,
            data: None,
            repl_cancelled: Some(false),
        },
    );
    assert!(matches!(
        rpc(&repeated, "a", "repair_installed"),
        Rpc::RepairInstalled { seq: 3, .. }
    ));
    assert!(named(&repeated, "repair_request").is_none());
}

#[test]
fn on_installed_rejects_mismatched_module_or_checkpoint_digest() {
    for (bad_module, bad_ram) in [([99u8; 16], RAM), (MODULE, [99u8; 16])] {
        let (mut p, req) = target();
        let first = inventory(&mut p, &req, 0);
        let stage = pages(&mut p, &first);
        let install = staged(&mut p, &stage);
        let msg = named(&install, "repair_install").unwrap();
        let frame = monsterxt::wire::encode_frame(&Value::Map(vec![
            ("type".into(), "ack".into()),
            (
                "cid".into(),
                field(&msg, "cid").unwrap().as_u64().unwrap().into(),
            ),
            ("run".into(), run_id("a").into()),
            ("seq".into(), 3.into()),
            ("moduleHash".into(), Value::Binary(bad_module.to_vec())),
            ("ramHash".into(), Value::Binary(bad_ram.to_vec())),
        ]))
        .unwrap();
        let out = p.input(Input::Repair(RepairInput::RepairInstallResult { frame }));
        assert!(out.is_empty());
        assert!(p.procs.iter().all(|proc| {
            proc.is_stopped()
                && proc.fatal_error().and_then(|e| e.code) == Some(Code::MonsterIllegal)
        }));
    }
}
