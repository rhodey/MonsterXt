#[path = "support/protocol.rs"]
mod support;

use monsterxt::{
    Bytes, Code,
    clock::{Outbound, RunClock, StatusAction, validate_clock_options},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{Input, OrderedInput, SendFrame},
    peer::{self, GATE_PEER_PREFIX, GateEnvelope, GateRpc},
    protocol::{State, Status},
    wire,
};
use std::{
    cell::{Cell, RefCell},
    collections::VecDeque,
    rc::Rc,
    time::Duration,
};
use support::owners::Cluster;
use tokio::task::LocalSet;

const RUN1: &str = "1111111111111111";
const RUN2: &str = "2222222222222222";

fn hex_bytes(hex: &str) -> Vec<u8> {
    hex.as_bytes()
        .chunks_exact(2)
        .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
        .collect()
}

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

struct ClockHarness {
    sim_time: Rc<Cell<u64>>,
    leader: RunClock,
    follower: RunClock,
    sent: VecDeque<Outbound>,
    leader_warnings: Vec<monsterxt::Error>,
    follower_warnings: Vec<monsterxt::Error>,
}

impl ClockHarness {
    fn new(follower_skew_ppm: i64, max_samples: usize, clock_sync_interval: Duration) -> Self {
        let sim_time = Rc::new(Cell::new(0u64));
        let leader_sim = sim_time.clone();
        let leader_mono = Rc::new(move || 5_000_000_000u64 + leader_sim.get());
        let follower_sim = sim_time.clone();
        let follower_mono = Rc::new(move || {
            let t = follower_sim.get() as i128;
            let drift = (t * follower_skew_ppm as i128) / 1_000_000;
            (90_000_000_000i128 + t + drift) as u64
        });
        let nodes = vec!["a".into(), "b".into(), "c".into()];
        let leader = RunClock::with_mono(
            "a".into(),
            nodes.clone(),
            max_samples,
            clock_sync_interval,
            leader_mono,
        )
        .unwrap();
        let follower = RunClock::with_mono(
            "b".into(),
            nodes,
            max_samples,
            clock_sync_interval,
            follower_mono,
        )
        .unwrap();
        Self {
            sim_time,
            leader,
            follower,
            sent: VecDeque::new(),
            leader_warnings: Vec::new(),
            follower_warnings: Vec::new(),
        }
    }

    fn advance(&self, ns: u64) {
        self.sim_time.set(self.sim_time.get() + ns);
    }

    fn deliver_one(&mut self, outbound_delay_ns: u64, return_delay_ns: u64) -> Option<String> {
        let req = self.sent.pop_front().expect("expected outbound request");
        self.advance(outbound_delay_ns);
        let payload = wire::verify_frame(&req.frame).unwrap();
        let req_action = if req.to == "a" {
            self.leader.on_receive(payload).unwrap()
        } else {
            self.follower.on_receive(payload).unwrap()
        };
        if let Some(err) = req_action.warning {
            if req.to == "a" {
                self.leader_warnings.push(err);
            } else {
                self.follower_warnings.push(err);
            }
        }
        if let Some(res) = req_action.outbound {
            self.advance(return_delay_ns);
            let res_payload = wire::verify_frame(&res.frame).unwrap();
            let res_action = if res.to == "a" {
                self.leader.on_receive(res_payload).unwrap()
            } else {
                self.follower.on_receive(res_payload).unwrap()
            };
            if let Some(err) = res_action.warning {
                if res.to == "a" {
                    self.leader_warnings.push(err);
                } else {
                    self.follower_warnings.push(err);
                }
            }
            return res_action.ready_run;
        }
        None
    }
}

#[test]
fn clock_option_validation_and_zero_pair_disabling() {
    assert!(validate_clock_options(1024, Duration::from_millis(500)).unwrap());
    assert!(!validate_clock_options(0, Duration::ZERO).unwrap());

    let noop = || -> SendFrame { Box::new(|_, _| Ok(())) };
    for (max_samples, interval) in [
        (0, Duration::from_millis(500)),
        (1024, Duration::ZERO),
        (0, Duration::from_millis(1)),
        (1, Duration::ZERO),
    ] {
        let err = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            noop(),
            noop(),
            GateOptions {
                max_samples,
                clock_sync_interval: interval,
                ..Default::default()
            },
        )
        .err()
        .expect("mismatched zero option must fail");
        assert_eq!(err.code, Some(Code::ArgumentIllegal));
    }

    let (disabled, _runner) = Gate::new(
        "a",
        vec!["a".into(), "b".into(), "c".into()],
        noop(),
        noop(),
        GateOptions {
            max_samples: 0,
            clock_sync_interval: Duration::ZERO,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(disabled.run(), None);
    assert_eq!(
        disabled.now().unwrap_err().code,
        Some(Code::ArgumentIllegal)
    );
    assert_eq!(
        disabled.sample(Bytes::from_static(b"x")).unwrap_err().code,
        Some(Code::ArgumentIllegal)
    );
    assert_eq!(
        disabled.samples().unwrap_err().code,
        Some(Code::ArgumentIllegal)
    );
    let rt = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let wait_err = rt
        .block_on(disabled.await_event(EventKind::Clock, |_| Ok(true)))
        .unwrap_err();
    assert_eq!(wait_err.code, Some(Code::ArgumentIllegal));
}

#[test]
fn gate_peer_wire_matches_node_vectors_byte_for_byte() {
    let cases = [
        (
            GateEnvelope {
                to: "a".into(),
                from: "b".into(),
                run: RUN1.into(),
                body: GateRpc::ClockReq { t1: 123_456_789 },
            },
            "010a0161120162191111111111111111220508959aef3a",
        ),
        (
            GateEnvelope {
                to: "b".into(),
                from: "a".into(),
                run: RUN1.into(),
                body: GateRpc::ClockRes {
                    t1: 100,
                    t2: 200,
                    t3: 250,
                },
            },
            "010a01621201611911111111111111112a08086410c80118fa01",
        ),
        (
            GateEnvelope {
                to: "a".into(),
                from: "b".into(),
                run: RUN1.into(),
                body: GateRpc::Sample {
                    timestamp: 987_654_321,
                    data: Bytes::from_static(&[1, 2, 3]),
                },
            },
            "010a0161120162191111111111111111320b08b1d1f9d6031203010203",
        ),
        (
            GateEnvelope {
                to: "a".into(),
                from: "b".into(),
                run: RUN1.into(),
                body: GateRpc::Sample {
                    timestamp: 0,
                    data: Bytes::new(),
                },
            },
            "010a016112016219111111111111111132020800",
        ),
    ];

    for (envelope, expected_hex) in cases {
        let encoded = peer::encode_gate_peer(&envelope).unwrap();
        assert_eq!(encoded[0], GATE_PEER_PREFIX);
        assert!(peer::is_gate_peer(&encoded));
        assert_eq!(encoded.as_ref(), hex_bytes(expected_hex).as_slice());
        assert_eq!(peer::decode_gate_peer(&encoded).unwrap(), envelope);
    }

    assert!(!peer::is_gate_peer(&[]));
    assert!(!peer::is_gate_peer(&[0x0a, 0x01, b'a']));
    assert_eq!(
        peer::decode_gate_peer(&[0x0a, 0x01, b'a'])
            .unwrap_err()
            .code,
        Some(Code::RpcIllegal)
    );
}

#[test]
fn run_clock_min_rtt_filter_and_strict_monotonic_slew() {
    let mut h = ClockHarness::new(0, 1024, Duration::from_millis(100));
    assert_eq!(
        h.leader
            .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
            .unwrap(),
        StatusAction::LeaderReady(RUN1.into())
    );
    assert_eq!(h.leader.now(true).unwrap(), Some(0));

    h.advance(10_000_000);
    let action = h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN1)))
        .unwrap();
    let mut next_delay = match action {
        StatusAction::Probe { outbound, delay } => {
            h.sent.push_back(outbound);
            delay
        }
        other => panic!("expected initial probe, got {other:?}"),
    };
    assert_eq!(h.follower.now(true).unwrap(), None);
    assert_eq!(
        h.follower
            .sample(Bytes::from_static(b"early"), true)
            .unwrap()
            .0,
        None
    );

    assert_eq!(h.deliver_one(50_000, 50_000), Some(RUN1.into()));
    let after_first = h.follower.now(true).unwrap().unwrap();
    let truth = h.leader.now(true).unwrap().unwrap();
    assert!(after_first.abs_diff(truth) <= 10_000);

    let mut delays = vec![next_delay];
    for i in 0..5 {
        h.advance(next_delay.as_nanos() as u64);
        let (outbound, delay) = h.follower.probe().unwrap().unwrap();
        next_delay = delay;
        delays.push(delay);
        h.sent.push_back(outbound);
        let ready = if i == 1 {
            h.deliver_one(10_000_000, 50_000)
        } else {
            h.deliver_one(50_000, 50_000)
        };
        assert_eq!(ready, None);
    }
    assert_eq!(
        delays,
        vec![
            Duration::from_millis(5),
            Duration::from_millis(5),
            Duration::from_millis(5),
            Duration::from_millis(5),
            Duration::from_millis(100),
            Duration::from_millis(100),
        ]
    );
    assert!(
        h.follower
            .now(true)
            .unwrap()
            .unwrap()
            .abs_diff(h.leader.now(true).unwrap().unwrap())
            < 100_000
    );

    // Start a fresh run with an asymmetric 4ms outbound delay so follower starts ~2ms ahead,
    // then verify strictly monotonic convergence back to tight sync.
    h.leader
        .on_status(&status(State::Leader, Some("a"), Some(RUN2)))
        .unwrap();
    h.advance(5_000_000);
    next_delay = match h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN2)))
        .unwrap()
    {
        StatusAction::Probe { outbound, delay } => {
            h.sent.push_back(outbound);
            delay
        }
        other => panic!("expected probe, got {other:?}"),
    };
    h.deliver_one(4_000_000, 0);
    let mut prev = h.follower.now(true).unwrap().unwrap();
    assert!(prev > h.leader.now(true).unwrap().unwrap());

    for _ in 0..12 {
        h.advance(next_delay.as_nanos() as u64);
        let (outbound, delay) = h.follower.probe().unwrap().unwrap();
        next_delay = delay;
        h.sent.push_back(outbound);
        h.deliver_one(50_000, 50_000);
        let cur = h.follower.now(true).unwrap().unwrap();
        assert!(cur >= prev, "clock went backward: {cur} < {prev}");
        prev = cur;
    }
    assert!(prev.abs_diff(h.leader.now(true).unwrap().unwrap()) < 100_000);

    // A delayed ClockRes arriving after run/leader returns to None must not signal ready_run.
    h.leader
        .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
        .unwrap();
    if let StatusAction::Probe { outbound, .. } = h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN1)))
        .unwrap()
    {
        let req_payload = wire::verify_frame(&outbound.frame).unwrap();
        let res = h.leader.on_receive(req_payload).unwrap().outbound.unwrap();
        h.follower
            .on_status(&status(State::Follower, None, None))
            .unwrap();
        let late = h
            .follower
            .on_receive(wire::verify_frame(&res.frame).unwrap())
            .unwrap();
        assert_eq!(late.ready_run, None);
        assert_eq!(h.follower.now(true).unwrap(), None);
    }
}

#[test]
fn run_clock_estimates_skew_across_holdover() {
    let mut h = ClockHarness::new(100, 1024, Duration::from_millis(500));
    h.leader
        .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
        .unwrap();
    if let StatusAction::Probe { outbound, .. } = h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN1)))
        .unwrap()
    {
        h.sent.push_back(outbound);
    }
    h.deliver_one(50_000, 50_000);

    for _ in 0..24 {
        h.advance(500_000_000);
        let (outbound, _) = h.follower.probe().unwrap().unwrap();
        h.sent.push_back(outbound);
        h.deliver_one(50_000, 50_000);
    }

    h.advance(5_000_000_000);
    let est = h.follower.now(true).unwrap().unwrap();
    let truth = h.leader.now(true).unwrap().unwrap();
    assert!(
        est.abs_diff(truth) < 100_000,
        "skew holdover error too large: {}ns",
        est.abs_diff(truth)
    );
}

#[test]
fn run_clock_sample_queue_drops_oldest_warns_and_sorts() {
    let mut h = ClockHarness::new(0, 3, Duration::from_millis(500));
    h.leader
        .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
        .unwrap();
    if let StatusAction::Probe { outbound, .. } = h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN1)))
        .unwrap()
    {
        h.sent.push_back(outbound);
    }
    h.deliver_one(50_000, 50_000);

    h.advance(10_000_000);
    let (ts_f1, outbound_f1, _) = h.follower.sample(Bytes::from_static(b"f1"), true).unwrap();
    let ts_f1 = ts_f1.unwrap();

    h.advance(10_000_000);
    let (ts_l1, _, w1) = h.leader.sample(Bytes::from_static(b"l1"), true).unwrap();
    assert!(w1.is_none());
    h.advance(10_000_000);
    let (ts_l2, _, w2) = h.leader.sample(Bytes::from_static(b"l2"), true).unwrap();
    assert!(w2.is_none());
    let ts_l2 = ts_l2.unwrap();
    assert!(ts_f1 < ts_l1.unwrap() && ts_l1.unwrap() < ts_l2);

    // Deliver follower's earlier-stamped sample after leader's two samples.
    let f1_frame = outbound_f1.unwrap().frame;
    let action = h
        .leader
        .on_receive(wire::verify_frame(&f1_frame).unwrap())
        .unwrap();
    assert!(action.warning.is_none());

    // 4th sample drops oldest arrival ('l1') and warns.
    h.advance(10_000_000);
    let (ts_l3, _, w3) = h.leader.sample(Bytes::from_static(b"l3"), true).unwrap();
    assert!(w3.is_some());
    let ts_l3 = ts_l3.unwrap();

    let (run, entries) = h.leader.samples(true).unwrap().unwrap();
    assert_eq!(run, RUN1);
    assert_eq!(
        entries,
        vec![
            ("b".into(), ts_f1, Bytes::from_static(b"f1")),
            ("a".into(), ts_l2, Bytes::from_static(b"l2")),
            ("a".into(), ts_l3, Bytes::from_static(b"l3")),
        ]
    );
    assert_eq!(h.leader.samples(true).unwrap(), Some((RUN1.into(), vec![])));
    assert_eq!(h.follower.samples(true).unwrap(), None);
}

#[tokio::test(flavor = "current_thread")]
async fn cluster_clock_sync_samples_bypass_procs_and_commit_via_append() {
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
            assert_eq!(Some(run.clone()), leader.status().run);
            assert!(leader.now().unwrap().is_some());

            // Wait until both followers sync their run clock.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            loop {
                if followers
                    .iter()
                    .all(|id| c.nodes[id].gate.now().unwrap().is_some())
                {
                    break;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "followers did not sync"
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

            let t0 = c.nodes[&followers[0]]
                .gate
                .sample(Bytes::from_static(b"sensor-0"))
                .unwrap()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            let t1 = leader
                .sample(Bytes::from_static(b"sensor-leader"))
                .unwrap()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            let t2 = c.nodes[&followers[1]]
                .gate
                .sample(Bytes::new())
                .unwrap()
                .unwrap();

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
            collected.sort_by_key(|e| e.1);
            assert_eq!(
                collected,
                vec![
                    (followers[0].clone(), t0, Bytes::from_static(b"sensor-0")),
                    (leader_id.clone(), t1, Bytes::from_static(b"sensor-leader")),
                    (followers[1].clone(), t2, Bytes::new()),
                ]
            );

            // Pack collected sample count into a normal append command.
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
            let local_send: SendFrame = Box::new(move |to, frame| {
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
                GateOptions {
                    max_samples: 0,
                    clock_sync_interval: Duration::ZERO,
                    ..Default::default()
                },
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
            c.start().await;
            let leader_id = c.leader().await;
            let run = c.nodes[&leader_id].gate.run().unwrap();
            let followers: Vec<_> = c
                .ids
                .iter()
                .filter(|id| **id != leader_id)
                .cloned()
                .collect();

            // Wait for follower clock via await_event if not already synced.
            for id in &followers {
                let gate = &c.nodes[id].gate;
                if gate.now().unwrap().is_none() {
                    let event = tokio::time::timeout(
                        Duration::from_secs(3),
                        gate.await_event(EventKind::Clock, |_| Ok(true)),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                    assert_eq!(event, GateEvent::Clock(run.clone()));
                }
                assert!(gate.now().unwrap().is_some());
                assert_eq!(gate.run().as_deref(), Some(run.as_str()));
            }

            // Steady-state probes must not fire Clock again in the same run.
            let extra = Rc::new(Cell::new(0usize));
            for id in &c.ids {
                let count = extra.clone();
                c.nodes[id]
                    .gate
                    .on(EventKind::Clock, move |_| count.set(count.get() + 1))
                    .unwrap();
            }
            tokio::time::sleep(Duration::from_millis(80)).await;
            assert_eq!(extra.get(), 0);
            c.close().await;

            // Restart a fresh cluster with Clock listeners registered before election
            // and verify every member sees Clock exactly once with non-None now() and active leader/run.
            let mut c2 = Cluster::new(3);
            type ClockLog = Rc<RefCell<Vec<(String, String, bool, bool)>>>;
            let seen: ClockLog = Rc::new(RefCell::new(Vec::new()));
            for id in c2.ids.clone() {
                c2.add(&id).await;
                let gate = c2.nodes[&id].gate.clone();
                let log = seen.clone();
                let node_id = id.clone();
                c2.nodes[&id]
                    .gate
                    .on(EventKind::Clock, move |event| {
                        if let GateEvent::Clock(event_run) = event {
                            let status = gate.status();
                            let has_now = gate.now().unwrap().is_some();
                            let matches = status.run.as_deref() == Some(event_run.as_str())
                                && status.leader.is_some();
                            log.borrow_mut().push((
                                node_id.clone(),
                                event_run.clone(),
                                has_now,
                                matches,
                            ));
                        }
                    })
                    .unwrap();
            }
            let leader2 = c2.leader().await;
            let run2 = c2.nodes[&leader2].gate.run().unwrap();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while seen.borrow().len() < 3 {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "expected 3 clock events"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            assert_eq!(seen.borrow().len(), 3);
            for (_, event_run, has_now, matches) in seen.borrow().iter() {
                assert_eq!(event_run, &run2);
                assert!(*has_now);
                assert!(*matches);
            }
            c2.close().await;

            // Stopping Gate inside a Change listener must prevent Clock from firing.
            let mut c3 = Cluster::new(3);
            let stopped_clock = Rc::new(Cell::new(false));
            for id in c3.ids.clone() {
                c3.add(&id).await;
                let gate = c3.nodes[&id].gate.clone();
                c3.nodes[&id]
                    .gate
                    .on(EventKind::Change, move |event| {
                        if let GateEvent::Change(status) = event
                            && status.state == State::Leader
                        {
                            let _ = gate.stop();
                        }
                    })
                    .unwrap();
                let gate = c3.nodes[&id].gate.clone();
                let flag = stopped_clock.clone();
                c3.nodes[&id]
                    .gate
                    .on(EventKind::Clock, move |_| {
                        if gate.is_stopped() {
                            flag.set(true);
                        }
                    })
                    .unwrap();
            }
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while !c3.ids.iter().any(|id| c3.nodes[id].gate.is_stopped()) {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "leader never stopped"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            tokio::time::sleep(Duration::from_millis(30)).await;
            assert!(!stopped_clock.get());
            c3.close().await;
        })
        .await;
}

#[test]
fn run_clock_stays_monotonic_across_leader_failover_and_candidate_gap() {
    let mut h = ClockHarness::new(0, 1024, Duration::from_millis(100));
    h.leader
        .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
        .unwrap();
    h.advance(20_000_000);
    if let StatusAction::Probe { outbound, .. } = h
        .follower
        .on_status(&status(State::Follower, Some("a"), Some(RUN1)))
        .unwrap()
    {
        h.sent.push_back(outbound);
    }
    assert_eq!(h.deliver_one(50_000, 50_000), Some(RUN1.into()));
    let t_synced = h.follower.now(true).unwrap().unwrap();
    assert!(t_synced >= 20_000_000);

    // Follower becomes Candidate on the same run: clock keeps ticking monotonically without resetting to None.
    h.advance(5_000_000);
    assert_eq!(
        h.follower
            .on_status(&status(State::Candidate, None, Some(RUN1)))
            .unwrap(),
        StatusAction::Cleared
    );
    let t_cand = h.follower.now(true).unwrap().unwrap();
    assert!(t_cand >= t_synced + 4_900_000);

    // Candidate wins leadership on the same run: monotonic carry, no duplicate LeaderReady.
    h.advance(5_000_000);
    assert_eq!(
        h.follower
            .on_status(&status(State::Leader, Some("b"), Some(RUN1)))
            .unwrap(),
        StatusAction::Cleared
    );
    let t_promoted = h.follower.now(true).unwrap().unwrap();
    assert!(t_promoted >= t_cand + 4_900_000);

    // Demoted leader switching to follow a new leader on the same run also preserves monotonicity and probes.
    h.advance(5_000_000);
    let action = h
        .follower
        .on_status(&status(State::Follower, Some("c"), Some(RUN1)))
        .unwrap();
    assert!(matches!(action, StatusAction::Probe { .. }));
    let t_demoted = h.follower.now(true).unwrap().unwrap();
    assert!(t_demoted >= t_promoted + 4_900_000);
}

#[test]
fn run_clock_enforces_max_sample_bytes_alongside_max_samples() {
    let now = Rc::new(Cell::new(0u64));
    let mono_now = now.clone();
    let mut clock = RunClock::with_limits(
        "a".into(),
        vec!["a".into(), "b".into(), "c".into()],
        10,
        10,
        Duration::from_millis(100),
        Rc::new(move || mono_now.get()),
    )
    .unwrap();
    clock
        .on_status(&status(State::Leader, Some("a"), Some(RUN1)))
        .unwrap();
    now.set(100);
    assert!(
        clock
            .sample(Bytes::from(vec![1; 4]), true)
            .unwrap()
            .2
            .is_none()
    );
    now.set(200);
    assert!(
        clock
            .sample(Bytes::from(vec![2; 4]), true)
            .unwrap()
            .2
            .is_none()
    );
    now.set(300);
    assert!(
        clock
            .sample(Bytes::from(vec![3; 5]), true)
            .unwrap()
            .2
            .is_some()
    );
    now.set(400);
    let warn = clock
        .sample(Bytes::from(vec![4; 11]), true)
        .unwrap()
        .2
        .unwrap();
    assert!(warn.message.contains("maximum sample bytes"));
    let (_, drained) = clock.samples(true).unwrap().unwrap();
    let lengths: Vec<usize> = drained.into_iter().map(|(_, _, b)| b.len()).collect();
    assert_eq!(lengths, vec![4, 5]);
}
