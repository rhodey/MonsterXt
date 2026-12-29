use monsterxt::{
    Bytes, Code, Result, Value,
    local::{Input, LocalReply, OrderedInput},
    protocol::{self, ApplyCompletion, Entry, Execute, Outcome},
    repair::types::{RepairApplyRequest, RepairInput},
    rpc::{ReplyFields, Rpc, RpcEnvelope},
    storage::Receipt,
    wire,
};
fn cid() -> u64 {
    1
}
fn run() -> String {
    "a".repeat(16)
}
#[test]
fn fulfilled_outcomes_encode_binary_and_reject_error_or_scalar_results() -> Result<()> {
    let outcomes = vec![
        Outcome::Fulfilled(Bytes::from_static(b"abc")),
        Outcome::Fulfilled(Bytes::new()),
    ];
    let encoded = wire::encode_payload(&outcomes)?;
    assert_eq!(
        encoded,
        [0x92, 0x92, 0, 0xc4, 3, 97, 98, 99, 0x92, 0, 0xc4, 0]
    );
    assert_eq!(wire::decode_payload::<Vec<Outcome>>(&encoded)?, outcomes);
    for v in [
        Value::Array(vec![1.into(), "error".into()]),
        Value::Array(vec![0.into(), 3.into()]),
        Value::Array(vec![0.into(), Value::Array(vec![])]),
    ] {
        assert!(rmpv::ext::from_value::<Outcome>(v).is_err())
    }
    Ok(())
}
#[test]
fn digests_bind_run_sequence_ram_and_ordered_outcomes() -> Result<()> {
    let run = run();
    let other = "b".repeat(16);
    let bytes = b"command";
    let h = protocol::digest_entry(&run, 7, bytes)?;
    assert_ne!(h, protocol::digest_entry(&other, 7, bytes)?);
    assert_ne!(h, protocol::digest_entry(&run, 8, bytes)?);
    assert_ne!(h, protocol::digest_entry(&run, 7, b"different")?);
    let outcomes = vec![
        Outcome::Fulfilled(Bytes::from_static(b"a")),
        Outcome::Fulfilled(Bytes::from_static(b"b")),
    ];
    let digest = protocol::digest_cmd(&run, 7, &[5; 16], &[1; 16], &outcomes)?;
    // Shared vectors with test/hash.js.
    let command = 0x65018a0b07f17fd1d07d981c22bee9ff_u128.to_be_bytes();
    let checkpoint = 0x31978d3009828f98ff1022f742018410_u128.to_be_bytes();
    assert_eq!(digest.as_slice(), &command[..wire::cmd_bytes()]);
    assert_eq!(
        protocol::digest_checkpoint(&run, 7, &[5; 16], &[1; 16])?.as_slice(),
        &checkpoint[..wire::cmd_bytes()]
    );
    assert_ne!(
        digest,
        protocol::digest_cmd(&run, 7, &[6; 16], &[1; 16], &outcomes)?
    );
    assert_ne!(
        digest,
        protocol::digest_cmd(&other, 7, &[5; 16], &[1; 16], &outcomes)?
    );
    assert_ne!(
        digest,
        protocol::digest_cmd(&run, 8, &[5; 16], &[1; 16], &outcomes)?
    );
    assert_ne!(
        digest,
        protocol::digest_cmd(&run, 7, &[5; 16], &[2; 16], &outcomes)?
    );
    assert_ne!(
        digest,
        protocol::digest_cmd(
            &run,
            7,
            &[5; 16],
            &[1; 16],
            &outcomes.iter().cloned().rev().collect::<Vec<_>>()
        )?
    );
    Ok(())
}
#[test]
fn strict_binary_fields_work_for_wire_and_owned_values() -> Result<()> {
    let execute = Execute {
        cid: cid(),
        tick_count: 4,
        run: run(),
        seq: 2,
        entry_hash: [7; 16].into(),
        items: vec![Bytes::new()],
    };
    let payload = wire::encode_payload(&execute)?;
    assert_eq!(wire::decode_payload::<Execute>(&payload)?, execute);
    let value: Value = wire::decode_payload(&payload)?;
    assert_eq!(
        rmpv::ext::from_value::<Execute>(value.clone()).unwrap(),
        execute
    );
    for field in ["entryHash", "items"] {
        let mut value = value.clone();
        let Value::Map(fields) = &mut value else {
            panic!("encoded struct is map")
        };
        for (k, v) in fields {
            if k.as_str() == Some(field) {
                *v = Value::Array(vec![0.into(); 16]);
            }
        }
        assert!(rmpv::ext::from_value::<Execute>(value).is_err());
    }
    Ok(())
}
#[test]
fn local_apply_and_repair_completions_roundtrip() -> Result<()> {
    let completion = ApplyCompletion {
        cid: cid(),
        tick_count: 1,
        receipt: Receipt {
            seq: 1,
            entry_hash: [1; 16].into(),
            local_digest: [2; 16].into(),
        },
        outcomes: vec![Outcome::Fulfilled(Bytes::new())],
        ram_hash: [3; 16],
    };
    let local = LocalReply::completion(completion);
    let input = OrderedInput {
        cid: cid(),
        tick_count: 2,
        timems: 9,
        mono_ns: 9_000_000,
        input: Input::ApplyResult {
            frame: wire::encode_frame(&local)?,
        },
    };
    let parsed: OrderedInput = wire::decode_frame(&wire::encode_frame(&input)?)?;
    parsed.validate()?;
    let pin_frame = wire::encode_frame(&local)?;
    let input = OrderedInput {
        cid: cid(),
        tick_count: 2,
        timems: 10,
        mono_ns: 10_000_000,
        input: Input::Repair(RepairInput::RepairRamPinResult {
            frame: pin_frame.clone(),
        }),
    };
    let parsed: OrderedInput = wire::decode_frame(&wire::encode_frame(&input)?)?;
    parsed.validate()?;
    let mut bad_pin = pin_frame.to_vec();
    *bad_pin.last_mut().unwrap() ^= 0xff;
    assert_eq!(
        RepairInput::RepairRamPinResult {
            frame: bad_pin.into(),
        }
        .validate()
        .unwrap_err()
        .code,
        Some(monsterxt::Code::FrameCorrupt)
    );
    let req = RepairApplyRequest::RepairRamStage {
        cid: cid(),
        run: run(),
        seq: 2,
        checkpoint_digest: [1; 16].into(),
        size: 0,
        offset: 0,
        data: Bytes::new(),
    };
    let parsed: RepairApplyRequest = wire::decode_payload(&wire::encode_payload(&req)?)?;
    parsed.validate()?;
    assert!(
        RepairApplyRequest::RepairRamRead {
            cid: cid(),
            run: "a".repeat(32),
            seq: 2,
            offset: 0,
            length: 0
        }
        .validate()
        .is_err()
    );
    let mut open = LocalReply::ack(cid());
    if let LocalReply::Ack {
        module_hash,
        ram_hash,
        ..
    } = &mut open
    {
        *module_hash = Some([1; 16]);
        *ram_hash = Some([2; 16]);
    }
    let open_frame = wire::encode_frame(&open)?;
    let start = OrderedInput {
        cid: cid(),
        tick_count: 0,
        timems: 0,
        mono_ns: 0,
        input: Input::Start {
            frame: open_frame.clone(),
        },
    };
    wire::decode_payload::<OrderedInput>(&wire::encode_payload(&start)?)?.validate()?;
    let mut bad_open = open_frame.to_vec();
    *bad_open.last_mut().unwrap() ^= 0xff;
    assert_eq!(
        OrderedInput {
            cid: cid(),
            tick_count: 0,
            timems: 0,
            mono_ns: 0,
            input: Input::Start {
                frame: bad_open.into(),
            },
        }
        .validate()
        .unwrap_err()
        .code,
        Some(monsterxt::Code::FrameCorrupt)
    );
    Ok(())
}
#[test]
fn peer_envelope_has_one_run_field_and_validates_nonce_and_append_shape() -> Result<()> {
    let rpc = Rpc::Ack {
        cid: 1,
        term: 2,
        fields: ReplyFields {
            seq: Some(3),
            ready: Some(true),
            ..Default::default()
        },
    };
    let envelope = RpcEnvelope {
        from: "A".into(),
        run: Some(run()),
        rpc,
    };
    let value: Value = wire::decode_payload(&wire::encode_payload(&envelope)?)?;
    assert_eq!(
        value
            .as_map()
            .unwrap()
            .iter()
            .filter(|(k, _)| k.as_str() == Some("run"))
            .count(),
        1
    );
    let parsed: RpcEnvelope = rmpv::ext::from_value(value).unwrap();
    parsed.validate()?;
    let malformed = Rpc::Append {
        cid: 1,
        term: 0,
        seq_p: 0,
        term_p: 0,
        commit_seq: 0,
        repair_required: false,
        run_active: false,
        data: None,
        repl_cancelled: None,
    };
    assert_eq!(
        malformed.validate().unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    let max_seq_p = Rpc::Append {
        cid: 1,
        term: 0,
        seq_p: i64::MAX,
        term_p: 0,
        commit_seq: 0,
        repair_required: false,
        run_active: false,
        data: None,
        repl_cancelled: Some(false),
    };
    assert_eq!(
        max_seq_p.validate().unwrap_err().code,
        Some(Code::RpcIllegal)
    );
    Ok(())
}
#[test]
fn committed_entries_reject_invalid_matching_and_sync_membership() -> Result<()> {
    let nodes = vec!["A".into(), "B".into(), "C".into()];
    Entry::Cmd {
        items: vec![Bytes::new()],
        match_index: vec![0, 0, 0],
    }
    .validate(&nodes, 2, 1)?;
    assert!(
        Entry::Cmd {
            items: vec![],
            match_index: vec![0, 0, 0]
        }
        .validate(&nodes, 2, 1)
        .is_err()
    );
    let sync = Entry::Sync {
        cmd_seq: 1,
        quorum: true,
        digest: [1; 16].into(),
        agree: vec!["A".into(), "B".into()],
        disagree: vec!["C".into()],
    };
    sync.validate(&nodes, 2, 2)?;
    assert_eq!(Entry::decode(&sync.encode()?)?, sync);
    assert!(
        Entry::Sync {
            cmd_seq: 1,
            quorum: true,
            digest: [1; 16].into(),
            agree: vec!["A".into(), "B".into()],
            disagree: vec!["B".into()]
        }
        .validate(&nodes, 2, 2)
        .is_err()
    );
    Ok(())
}
