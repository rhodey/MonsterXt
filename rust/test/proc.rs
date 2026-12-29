use bytes::Bytes;
use monsterxt::{
    Value,
    error::Code,
    local::{Input, LocalReply, OrderedInput, StartupRequest},
    proc::{Options, Proc},
    protocol::Envelope,
    storage::ProcRole,
    wire,
};
use std::{cell::RefCell, rc::Rc, time::Duration};

fn cid(value: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for byte in value.bytes() {
        hash = (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3);
    }
    if hash == 0 { 1 } else { hash }
}
type Replies = Rc<RefCell<Vec<LocalReply>>>;
fn owner(role: ProcRole) -> (Proc, Replies) {
    let fake_mono = Rc::new(std::cell::Cell::new(0u64));
    let m = fake_mono.clone();
    let (proc, replies) = owner_with_mono(role, Rc::new(move || m.get()));
    (proc, replies)
}
fn owner_with_mono(role: ProcRole, mono: monsterxt::clock::MonoClock) -> (Proc, Replies) {
    let replies = Rc::new(RefCell::new(Vec::new()));
    let sent = replies.clone();
    let mut proc = Proc::with_mono(
        role,
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(move |to, frame| {
            assert_eq!(to, "gate");
            sent.borrow_mut().push(wire::decode_frame(&frame)?);
            Ok(())
        }),
        Options::default(),
        mono,
    )
    .unwrap();
    for request in [
        StartupRequest::Hello {
            cid: cid("hello"),
            seed: [1; 16],
        },
        StartupRequest::Open { cid: cid("open") },
    ] {
        proc.on_receive(wire::encode_frame(&request).unwrap(), "gate");
        assert!(!proc.is_stopped(), "{:?}", proc.fatal_error());
    }
    (proc, replies)
}
fn input(proc: &mut Proc, tick: i64, time: u64, input: Input) {
    proc.on_receive(
        wire::encode_frame(&OrderedInput {
            cid: cid(&format!("input-{tick}")),
            tick_count: tick,
            timems: time,
            mono_ns: time.saturating_mul(1_000_000),
            input,
        })
        .unwrap(),
        "gate",
    );
}
fn start(proc: &mut Proc) {
    let mut open = LocalReply::ack(1);
    if let LocalReply::Ack {
        module_hash,
        ram_hash,
        ..
    } = &mut open
    {
        *module_hash = Some([2; 16]);
        *ram_hash = Some([3; 16]);
    }
    input(
        proc,
        1,
        1,
        Input::Start {
            frame: wire::encode_frame(&open).unwrap(),
        },
    );
    assert!(proc.is_open(), "{:?}", proc.fatal_error());
}
fn outputs(reply: &LocalReply) -> &[Bytes] {
    let LocalReply::Ack {
        outputs: Some(items),
        ..
    } = reply
    else {
        panic!("missing outputs: {reply:?}")
    };
    items
}

#[test]
fn proc_b_checksums_match_proc_a_payloads() {
    let mono = Rc::new(std::cell::Cell::new(1_000_000u64));
    let ma = mono.clone();
    let mb = mono.clone();
    let (mut a, ar) = owner_with_mono(ProcRole::A, Rc::new(move || ma.get()));
    let (mut b, br) = owner_with_mono(ProcRole::B, Rc::new(move || mb.get()));
    start(&mut a);
    start(&mut b);
    for tick in 2..5 {
        let time = 500 * tick as u64;
        mono.set(time * 1_000_000);
        input(&mut a, tick, time, Input::Tick);
        input(&mut b, tick, time, Input::Tick);
    }
    assert!(!a.is_stopped());
    assert!(!b.is_stopped());
    let ar = ar.borrow();
    let br = br.borrow();
    assert_eq!(ar.len(), br.len());
    for (a, b) in ar.iter().skip(2).zip(br.iter().skip(2)) {
        let (a, b) = (outputs(a), outputs(b));
        assert_eq!(a.len(), b.len());
        for (payload, digest) in a.iter().zip(b) {
            assert_eq!(digest.len(), wire::frame_bytes());
            assert_eq!(wire::checksum(payload).as_ref(), digest.as_ref());
        }
    }
    assert!(a.store.db().unwrap().is_autocommit());
    assert!(b.store.db().unwrap().is_autocommit());
    a.close().unwrap();
    b.close().unwrap();
}
#[test]
fn duplicate_tick_is_terminal_and_cleanup_remains_available() {
    let (mut proc, replies) = owner(ProcRole::A);
    start(&mut proc);
    input(&mut proc, 1, 2, Input::Tick);
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
    proc.on_receive(
        wire::encode_frame(&StartupRequest::Close { cid: cid("close") }).unwrap(),
        "gate",
    );
    assert!(
        matches!(replies.borrow().last(),Some(LocalReply::Ack{cid:id,..}) if *id==cid("close"))
    );
}
#[test]
fn checksum_failure_is_local_and_terminal() {
    let (mut proc, replies) = owner(ProcRole::A);
    start(&mut proc);
    let before = replies.borrow().len();
    let mut bad = wire::encode_frame(&OrderedInput {
        cid: cid("bad"),
        tick_count: 2,
        timems: 2,
        mono_ns: 2_000_000,
        input: Input::Tick,
    })
    .unwrap()
    .to_vec();
    bad[0] ^= 1;
    proc.on_receive(bad.into(), "gate");
    assert!(proc.is_stopped());
    assert_eq!(replies.borrow().len(), before);
}
#[test]
fn nested_checksum_failure_is_local_after_gate_accepts_frame() {
    let (mut proc, _) = owner(ProcRole::A);
    start(&mut proc);
    input(
        &mut proc,
        2,
        2,
        Input::ClusterMessage {
            frame: Bytes::from_static(b"broken frame"),
        },
    );
    assert!(proc.is_stopped());
}
#[test]
fn bad_remote_envelope_warns_after_committed_completion() {
    let (mut proc, replies) = owner(ProcRole::A);
    start(&mut proc);
    let warned = Rc::new(RefCell::new(false));
    let marker = warned.clone();
    let sent = replies.clone();
    proc.diagnostics.on_warn(move |_| {
        assert!(matches!(
            sent.borrow().last(),
            Some(LocalReply::Ack {
                tick_count: Some(2),
                ..
            })
        ));
        *marker.borrow_mut() = true;
    });
    let envelope = Envelope {
        to: "wrong".to_string(),
        message: Value::Map(vec![
            ("type".into(), "vote".into()),
            ("from".into(), "b".into()),
        ]),
    };
    input(
        &mut proc,
        2,
        2,
        Input::ClusterMessage {
            frame: wire::encode_frame(&envelope).unwrap(),
        },
    );
    assert!(*warned.borrow());
    assert!(proc.is_open());
    assert!(proc.store.db().unwrap().is_autocommit());
    proc.close().unwrap();
}
#[test]
fn watchdog_does_not_require_protocol_clock_advance() {
    let (mut proc, _) = owner(ProcRole::A);
    start(&mut proc);
    let deadline = proc.watchdog_deadline().unwrap();
    proc.check_watchdog(deadline - Duration::from_millis(1));
    assert!(proc.is_open());
    proc.check_watchdog(deadline);
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::LocalTimeout));
}
#[test]
fn wrong_local_sender_warns_without_advancing_the_proc() {
    let (mut proc, _) = owner(ProcRole::A);
    start(&mut proc);
    proc.on_receive(Bytes::from_static(b"irrelevant"), "procB");
    assert_eq!(proc.tick_count, 1);
    assert!(proc.is_open());
    proc.close().unwrap();
}
#[test]
fn late_hello_is_a_runtime_state_error() {
    let (mut proc, _) = owner(ProcRole::A);
    start(&mut proc);
    proc.on_receive(
        wire::encode_frame(&StartupRequest::Hello {
            cid: cid("late"),
            seed: [4; 16],
        })
        .unwrap(),
        "gate",
    );
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
}

#[test]
fn correlated_input_failure_reports_error_before_fatal_diagnostics() {
    let (mut proc, replies) = owner(ProcRole::A);
    start(&mut proc);
    let observed = Rc::new(RefCell::new(Vec::new()));
    let captured = observed.clone();
    let sent = replies.clone();
    proc.diagnostics.on_error(move |error| {
        captured
            .borrow_mut()
            .push((error.code, sent.borrow().last().cloned()));
    });
    input(&mut proc, 1, 2, Input::Tick);
    assert!(proc.is_stopped());
    let observed = observed.borrow();
    assert_eq!(observed.len(), 1);
    assert_eq!(observed[0].0, Some(Code::MonsterIllegal));
    assert!(
        matches!(&observed[0].1,Some(LocalReply::Err{cid:id,error,..}) if *id==cid("input-1")&&error.code==Some(Code::MonsterIllegal)&&error.stack.is_none())
    );
}

#[test]
fn failed_checkpoint_install_reports_specific_error_before_closing() {
    let (mut proc, replies) = owner(ProcRole::A);
    start(&mut proc);
    let observed = Rc::new(RefCell::new(None));
    let captured = observed.clone();
    let sent = replies.clone();
    proc.diagnostics.on_error(move |_| {
        *captured.borrow_mut() = sent.borrow().last().cloned();
    });
    let request = Value::Map(vec![
        ("type".into(), "repair_install".into()),
        ("cid".into(), cid("install").into()),
        ("run".into(), "a".repeat(16).into()),
        ("seq".into(), 1.into()),
        ("digest".into(), Value::Binary(vec![7; wire::cmd_bytes()])),
    ]);
    proc.on_receive(wire::encode_frame(&request).unwrap(), "gate");
    assert!(proc.is_stopped());
    assert!(
        matches!(&*observed.borrow(),Some(LocalReply::Err{cid:id,error,..}) if *id==cid("install")&&error.code==Some(Code::MonsterIllegal))
    );
    proc.on_receive(
        wire::encode_frame(&StartupRequest::Close { cid: cid("close") }).unwrap(),
        "gate",
    );
    assert!(
        matches!(replies.borrow().last(),Some(LocalReply::Ack{cid:id,..}) if *id==cid("close"))
    );
}

#[test]
fn best_effort_err_send_failure_does_not_mask_original_fatal_error() {
    let fail_send = Rc::new(RefCell::new(false));
    let flag = fail_send.clone();
    let mut proc = Proc::new(
        ProcRole::A,
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(move |_to, _frame| {
            if *flag.borrow() {
                return Err(monsterxt::error::Error::new(
                    Code::SendError,
                    "transport closed",
                ));
            }
            Ok(())
        }),
        Options::default(),
    )
    .unwrap();
    for request in [
        StartupRequest::Hello {
            cid: cid("hello"),
            seed: [1; 16],
        },
        StartupRequest::Open { cid: cid("open") },
    ] {
        proc.on_receive(wire::encode_frame(&request).unwrap(), "gate");
        assert!(!proc.is_stopped(), "{:?}", proc.fatal_error());
    }
    start(&mut proc);
    *fail_send.borrow_mut() = true;
    input(&mut proc, 1, 2, Input::Tick);
    assert!(proc.is_stopped());
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
}

#[test]
fn proc_enforces_bounded_clock_steps_after_start() {
    let mono = Rc::new(std::cell::Cell::new(1_000_000u64));
    let m = mono.clone();
    let (mut proc, _replies) = owner_with_mono(ProcRole::A, Rc::new(move || m.get()));
    // Default Options: election_timeout = 100, local_timeout = 500 -> max_time_step = 1_000.
    // start() delivers tick_count = 1, timems = 1.
    start(&mut proc);
    mono.set(1_001 * 1_000_000);
    input(&mut proc, 2, 1_001, Input::Tick);
    assert!(proc.is_open(), "{:?}", proc.fatal_error());
    mono.set(2_002 * 1_000_000);
    input(&mut proc, 3, 2_002, Input::Tick);
    assert!(proc.is_stopped());
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
}

#[test]
fn default_options_match_64_mib_baseline() {
    let proc_opts = Options::default();
    assert_eq!(proc_opts.local_timeout, Duration::from_millis(500));
    assert_eq!(
        proc_opts.protocol.election_timeout,
        Duration::from_millis(100)
    );
    assert_eq!(
        proc_opts.protocol.append_timeout,
        Duration::from_millis(300)
    );
    let keep = proc_opts.protocol.keep.expect("default retention enabled");
    assert_eq!(keep.target, 1_000);
    assert_eq!(keep.trigger, 1_500);
    assert_eq!(proc_opts.protocol.repair.pages, 256);
    assert_eq!(proc_opts.protocol.repair.timeout, Duration::from_secs(10));
    assert_eq!(
        monsterxt::gate::GateOptions::default().local_timeout,
        Duration::from_millis(500)
    );
    assert_eq!(
        monsterxt::supervisor::SupervisorOptions::default().startup_timeout,
        Duration::from_secs(3)
    );
}
