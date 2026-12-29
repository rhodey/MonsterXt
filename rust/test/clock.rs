#[path = "support/protocol.rs"]
mod support;

use monsterxt::{
    Bytes, Code,
    clock::{
        DISSENT_CONFIRM_PROBES, FOLLOWER_SELF_FENCE_PROBES, GateClock, validate_sample_options,
    },
    engine,
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{Input, LocalReply, OrderedInput, StartupRequest},
    peer::{self, GATE_PEER_PREFIX, GateEnvelope, GateRpc},
    proc::{Options as ProcOptions, Proc},
    protocol::{State, Status},
    rpc::Rpc,
    storage::ProcRole,
    wire,
};
use std::{
    cell::{Cell, RefCell},
    rc::Rc,
    time::Duration,
};
use support::owners::Cluster;
use tokio::task::LocalSet;

const RUN1: &str = "1111111111111111";

fn status(state: State, leader: Option<&str>, run: Option<&str>) -> Status {
    Status {
        state,
        leader: leader.map(str::to_owned),
        term: 1,
        seq: 0,
        commit_seq: 0,
        run: run.map(str::to_owned),
        followers: Vec::new(),
    }
}

#[test]
fn clock_and_sample_option_validation() {
    validate_sample_options(1024, 16 * 1024 * 1024).unwrap();
    let noop = || -> monsterxt::local::SendFrame { Box::new(|_, _| Ok(())) };
    for opts in [
        GateOptions {
            max_samples: 0,
            ..Default::default()
        },
        GateOptions {
            max_sample_bytes: 0,
            ..Default::default()
        },
    ] {
        let err = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            noop(),
            noop(),
            opts,
        )
        .err()
        .unwrap();
        assert_eq!(err.code, Some(Code::ArgumentIllegal));
    }

    let bad_proc = engine::Options {
        clock_sync_interval: Duration::from_micros(500),
        ..Default::default()
    };
    assert_eq!(
        bad_proc.validate().unwrap_err().code,
        Some(Code::ArgumentIllegal)
    );
}

#[test]
fn wire_peer_round_trips_clock_in_peer_and_sample_in_gate_peer() {
    let env = monsterxt::rpc::RpcEnvelope {
        from: "b".into(),
        run: Some(RUN1.into()),
        rpc: Rpc::ClockReq {
            t1: 123_456_789,
            dissent: -1,
        },
    };
    let encoded = peer::encode("a", env.clone()).unwrap();
    assert!(!peer::is_gate_peer(&encoded));
    let decoded = peer::decode(&encoded).unwrap();
    assert_eq!(decoded.to, "a");
    assert_eq!(decoded.message.from, "b");
    assert_eq!(decoded.message.run.as_deref(), Some(RUN1));
    assert!(matches!(
        decoded.message.rpc,
        Rpc::ClockReq {
            t1: 123_456_789,
            dissent: -1
        }
    ));

    let res = monsterxt::rpc::RpcEnvelope {
        from: "a".into(),
        run: Some(RUN1.into()),
        rpc: Rpc::ClockRes {
            t1: 100,
            t2: 200,
            t3: 200,
        },
    };
    let res_enc = peer::encode("b", res).unwrap();
    assert!(!peer::is_gate_peer(&res_enc));
    let res_dec = peer::decode(&res_enc).unwrap();
    assert!(matches!(
        res_dec.message.rpc,
        Rpc::ClockRes {
            t1: 100,
            t2: 200,
            t3: 200
        }
    ));

    let sample = GateEnvelope {
        to: "a".into(),
        from: "b".into(),
        run: RUN1.into(),
        body: GateRpc::Sample {
            timestamp: 987_654_321,
            data: Bytes::from_static(&[1, 2, 3]),
        },
    };
    let s_enc = peer::encode_gate_peer(&sample).unwrap();
    assert_eq!(s_enc[0], GATE_PEER_PREFIX);
    assert!(peer::is_gate_peer(&s_enc));
    assert_eq!(peer::decode_gate_peer(&s_enc).unwrap(), sample);
}

#[test]
fn gate_clock_sorts_enforces_limits_and_detects_raw_frame_bitflips() {
    let mut clock =
        GateClock::new("a".into(), vec!["a".into(), "b".into(), "c".into()], 3, 10).unwrap();
    clock.on_status(&status(State::Leader, Some("a"), Some(RUN1)));

    let push = |clock: &mut GateClock, from: &str, ts: u64, data: &'static [u8], local: bool| {
        let payload = peer::encode_gate_peer(&GateEnvelope {
            to: "a".into(),
            from: from.into(),
            run: RUN1.into(),
            body: GateRpc::Sample {
                timestamp: ts,
                data: Bytes::from_static(data),
            },
        })
        .unwrap();
        let frame = wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap();
        clock.push_frame(frame, &payload, local)
    };

    assert!(push(&mut clock, "b", 30, b"l1", false).is_none());
    assert!(push(&mut clock, "a", 40, b"l2", true).is_none());
    assert!(push(&mut clock, "b", 10, b"f1", false).is_none());
    assert!(push(&mut clock, "a", 50, b"l3", true).is_some());

    let (run, entries) = clock.samples(true).unwrap().unwrap();
    assert_eq!(run, RUN1);
    let summary: Vec<_> = entries
        .iter()
        .map(|(from, ts, data, _)| (from.as_str(), *ts, data.clone()))
        .collect();
    assert_eq!(
        summary,
        vec![
            ("b", 10, Bytes::from_static(b"f1")),
            ("a", 40, Bytes::from_static(b"l2")),
            ("a", 50, Bytes::from_static(b"l3")),
        ]
    );
    for (from, ts, data, frame) in &entries {
        let payload = wire::verify_frame(frame).unwrap();
        let decoded = peer::decode_gate_peer(payload).unwrap();
        assert_eq!(decoded.to, "a");
        assert_eq!(&decoded.from, from);
        assert_eq!(decoded.run, RUN1);
        let GateRpc::Sample {
            timestamp,
            data: decoded_data,
        } = decoded.body;
        assert_eq!(timestamp, *ts);
        assert_eq!(&decoded_data, data);
    }
    let mut tampered = entries[0].3.to_vec();
    let last = tampered.len() - 1;
    tampered[last] ^= 0x01;
    assert_eq!(
        wire::verify_frame(&tampered).unwrap_err().code,
        Some(Code::FrameCorrupt)
    );

    // Byte cap enforcement.
    assert!(push(&mut clock, "a", 60, &[1; 4], true).is_none());
    assert!(push(&mut clock, "a", 70, &[2; 4], true).is_none());
    assert!(push(&mut clock, "a", 80, &[3; 5], true).is_some());
    assert!(push(&mut clock, "a", 90, &[4; 11], true).is_some());
    let (_, sized) = clock.samples(true).unwrap().unwrap();
    let lengths: Vec<usize> = sized.into_iter().map(|(_, _, b, _)| b.len()).collect();
    assert_eq!(lengths, vec![4, 5]);
    // Raw-frame XXH3 bitflip detection on drain is covered by unit test in rust/src/clock.rs.
}

#[test]
fn proc_rejects_gate_mono_diverging_from_local_monotonic_clock() {
    let mono = Rc::new(Cell::new(1_000_000_000u64));
    let m = mono.clone();
    let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
    let r = replies.clone();
    let mut proc = Proc::with_mono(
        ProcRole::A,
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        Box::new(move |_, frame| {
            r.borrow_mut().push(wire::decode_frame(&frame)?);
            Ok(())
        }),
        ProcOptions {
            local_timeout: Duration::from_millis(200),
            ..Default::default()
        },
        Rc::new(move || m.get()),
    )
    .unwrap();
    for req in [
        StartupRequest::Hello {
            cid: 1,
            seed: [1; 16],
        },
        StartupRequest::Open { cid: 2 },
    ] {
        proc.on_receive(wire::encode_frame(&req).unwrap(), "gate");
    }
    let mut open = LocalReply::ack(2);
    if let LocalReply::Ack {
        module_hash,
        ram_hash,
        ..
    } = &mut open
    {
        *module_hash = Some([2; 16]);
        *ram_hash = Some([3; 16]);
    }
    proc.on_receive(
        wire::encode_frame(&OrderedInput {
            cid: 3,
            tick_count: 1,
            timems: 0,
            mono_ns: 0,
            input: Input::Start {
                frame: wire::encode_frame(&open).unwrap(),
            },
        })
        .unwrap(),
        "gate",
    );
    // Gate mono jumps +500ms while Proc's own monotonic clock stayed flat (> 200ms tolerance).
    proc.on_receive(
        wire::encode_frame(&OrderedInput {
            cid: 4,
            tick_count: 2,
            timems: 500,
            mono_ns: 500_000_000,
            input: Input::Tick,
        })
        .unwrap(),
        "gate",
    );
    assert_eq!(proc.fatal_error().unwrap().code, Some(Code::MonsterIllegal));
    assert!(matches!(
        replies.borrow().last(),
        Some(LocalReply::Err { error, .. }) if error.code == Some(Code::MonsterIllegal)
    ));
}

#[test]
fn marzullo_watchdog_constants_and_quorum_checks() {
    assert_eq!(DISSENT_CONFIRM_PROBES, 3);
    assert_eq!(FOLLOWER_SELF_FENCE_PROBES, 6);
    // Full end-to-end watchdog behavior is also tested via Proc below.
    let mut p = support::Protocol::new(&["a", "b", "c"], engine::Options::default());
    p.leader();
    let run = p.status.as_ref().unwrap().run.clone().unwrap();
    // 2 distinct followers sending dissent=1 on ClockReq trigger quorum fail-stop on leader.
    let out_b = p.send(
        "b",
        Rpc::ClockReq {
            t1: 1_000_000,
            dissent: 1,
        },
    );
    assert!(p.procs.iter().all(|proc| proc.fatal_error().is_none()));
    assert!(
        out_b
            .iter()
            .any(|o| o.to == "b" && support::kind(&o.message) == "clock_res")
    );
    let out_c = p.send(
        "c",
        Rpc::ClockReq {
            t1: 1_000_000,
            dissent: 1,
        },
    );
    assert!(support::matching(&out_c, Code::MonsterIllegal));
    let _ = run;
}

#[tokio::test(flavor = "current_thread")]
async fn cluster_clock_sync_samples_bypass_leader_procs_and_commit_via_append() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader_id = c.leader().await;
            let followers: Vec<_> = c
                .ids
                .iter()
                .filter(|id| **id != leader_id)
                .cloned()
                .collect();
            let leader = c.nodes[&leader_id].gate.clone();
            let run = leader.run().expect("leader has active run");

            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                if leader.now().unwrap().is_some()
                    && followers
                        .iter()
                        .all(|id| c.nodes[id].gate.now().unwrap().is_some())
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "clocks did not sync"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }

            for id in &followers {
                let f_now = c.nodes[id].gate.now().unwrap().unwrap();
                let l_now = leader.now().unwrap().unwrap();
                assert!(
                    f_now.abs_diff(l_now) < 50_000_000,
                    "follower {id} clock diff {}ns",
                    f_now.abs_diff(l_now)
                );
            }

            c.nodes[&followers[0]]
                .gate
                .sample(Bytes::from_static(b"sensor-0"))
                .unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            leader.sample(Bytes::from_static(b"sensor-leader")).unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            c.nodes[&followers[1]].gate.sample(Bytes::new()).unwrap();

            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while collected.len() < 3 {
                if let Some((batch_run, entries)) = leader.samples().unwrap() {
                    assert_eq!(batch_run, run);
                    collected.extend(entries);
                }
                if collected.len() >= 3 {
                    break;
                }
                assert!(tokio::time::Instant::now() < deadline, "missing samples");
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let by_from: std::collections::BTreeMap<_, _> = collected
                .iter()
                .map(|(from, ts, data, frame)| (from.clone(), (*ts, data.clone(), frame.clone())))
                .collect();
            assert_eq!(
                by_from.get(&followers[0]).map(|v| &v.1),
                Some(&Bytes::from_static(b"sensor-0"))
            );
            assert_eq!(
                by_from.get(&leader_id).map(|v| &v.1),
                Some(&Bytes::from_static(b"sensor-leader"))
            );
            assert_eq!(
                by_from.get(&followers[1]).map(|v| &v.1),
                Some(&Bytes::new())
            );
            for (from, (ts, data, frame)) in &by_from {
                let payload = wire::verify_frame(frame).unwrap();
                let decoded = peer::decode_gate_peer(payload).unwrap();
                assert_eq!(decoded.to, leader_id);
                assert_eq!(&decoded.from, from);
                assert_eq!(decoded.run, run);
                let GateRpc::Sample {
                    timestamp,
                    data: decoded_data,
                } = decoded.body;
                assert_eq!(timestamp, *ts);
                assert_eq!(&decoded_data, data);
            }

            let (append_run, _, value) = c.append(&leader_id, collected.len() as u64).await;
            assert_eq!(append_run, run);
            assert_eq!(value, 3);
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_peer_frames_never_enter_procs() {
    LocalSet::new()
        .run_until(async {
            let proc_saw_gate_peer = Rc::new(RefCell::new(false));
            let flag = proc_saw_gate_peer.clone();
            let local_send: monsterxt::local::SendFrame = Box::new(move |to, frame| {
                if (to == "procA" || to == "procB")
                    && let Ok(ordered) = wire::decode_frame::<OrderedInput>(&frame)
                    && let Input::ClusterMessage { frame: inner } = ordered.input
                    && let Ok(payload) = wire::verify_frame(&inner)
                    && peer::is_gate_peer(payload)
                {
                    *flag.borrow_mut() = true;
                }
                Ok(())
            });
            let (gate, runner) = Gate::new(
                "a",
                vec!["a".into(), "b".into(), "c".into()],
                Box::new(|_, _| Ok(())),
                local_send,
                GateOptions::default(),
            )
            .unwrap();
            let task = tokio::task::spawn_local(runner.run());
            let payload = peer::encode_gate_peer(&GateEnvelope {
                to: "a".into(),
                from: "b".into(),
                run: RUN1.into(),
                body: GateRpc::Sample {
                    timestamp: 42,
                    data: Bytes::from_static(b"hi"),
                },
            })
            .unwrap();
            let frame = wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap();
            gate.on_receive(frame, None).unwrap();
            tokio::time::sleep(Duration::from_millis(10)).await;
            assert!(!*proc_saw_gate_peer.borrow());
            gate.stop().unwrap();
            drop(gate);
            let _ = task.await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn clock_event_fires_once_per_run_and_guards_stopped_gate() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            let events = Rc::new(RefCell::new(Vec::<String>::new()));
            for id in c.ids.clone() {
                c.add(&id).await;
                let ev = events.clone();
                let id_c = id.clone();
                c.nodes[&id]
                    .gate
                    .on(EventKind::Clock, move |e| {
                        if let GateEvent::Clock(run) = e {
                            ev.borrow_mut().push(format!("{id_c}:{run}"));
                        }
                    })
                    .unwrap();
            }
            let leader_id = c.leader().await;
            let run = c.nodes[&leader_id].gate.run().unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while events.borrow().len() < 3 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "clock events missing"
                );
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
            assert_eq!(events.borrow().len(), 3);
            for id in &c.ids {
                assert!(events.borrow().contains(&format!("{id}:{run}")));
            }
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn clock_sync_interval_zero_disables_clock_and_sampling() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.options.clock_sync_interval = Duration::ZERO;
            c.start().await;
            let leader_id = c.leader().await;
            let leader = c.nodes[&leader_id].gate.clone();
            assert_eq!(leader.now().unwrap_err().code, Some(Code::ArgumentIllegal));
            assert_eq!(
                leader.samples().unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert_eq!(
                leader
                    .sample(Bytes::from_static(b"ignored"))
                    .unwrap_err()
                    .code,
                Some(Code::ArgumentIllegal)
            );
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}
