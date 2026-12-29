use bytes::Bytes;
use monsterxt::{
    Value,
    error::{Code, Error},
    gate::{EventKind, Gate, GateEvent, GateOptions, GateRunner},
    local::{Input, LocalReply, OrderedInput, PROCS},
    rpc::{GateNotice, Output, OutputMessage},
    wire,
};
use std::{cell::RefCell, rc::Rc, sync::RwLock, time::Duration};
use tokio::{sync::mpsc, task::LocalSet};

static INBOX_ENV_LOCK: RwLock<()> = RwLock::new(());

struct InboxEnvGuard(Option<String>);
impl InboxEnvGuard {
    fn set(value: &str) -> Self {
        let previous = std::env::var("XT_MAX_INBOX").ok();
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively while mutating XT_MAX_INBOX across Gate::new.
        unsafe { std::env::set_var("XT_MAX_INBOX", value) };
        Self(previous)
    }
}
impl Drop for InboxEnvGuard {
    fn drop(&mut self) {
        // SAFETY: callers hold INBOX_ENV_LOCK exclusively until after this guard drops.
        unsafe {
            match &self.0 {
                Some(value) => std::env::set_var("XT_MAX_INBOX", value),
                None => std::env::remove_var("XT_MAX_INBOX"),
            }
        }
    }
}

type Frame = (String, Bytes);
struct Harness {
    gate: Gate,
    runner: Option<GateRunner>,
    local: mpsc::UnboundedReceiver<Frame>,
    remote: mpsc::UnboundedReceiver<Frame>,
    errors: mpsc::UnboundedReceiver<Error>,
    append_timeout: u64,
}
impl Harness {
    fn new() -> Self {
        Self::with_options(GateOptions {
            tick_interval: Duration::from_secs(3600),
            ..Default::default()
        })
    }
    fn with_options(options: GateOptions) -> Self {
        let _guard = INBOX_ENV_LOCK.read().unwrap();
        Self::new_inner(options)
    }
    fn with_max_inbox(options: GateOptions, max_inbox: usize) -> Self {
        let _lock = INBOX_ENV_LOCK.write().unwrap();
        let value = max_inbox.to_string();
        let _env = InboxEnvGuard::set(&value);
        Self::new_inner(options)
    }
    fn new_inner(options: GateOptions) -> Self {
        let (local_tx, local) = mpsc::unbounded_channel();
        let (remote_tx, remote) = mpsc::unbounded_channel();
        let (error_tx, errors) = mpsc::unbounded_channel();
        let (gate, runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(move |to, frame| {
                remote_tx.send((to.into(), frame)).unwrap();
                Ok(())
            }),
            Box::new(move |to, frame| {
                local_tx.send((to.into(), frame)).unwrap();
                Ok(())
            }),
            options,
        )
        .unwrap();
        gate.on_error(move |error| {
            error_tx.send(error.clone()).unwrap();
        });
        Self {
            gate,
            runner: Some(runner),
            local,
            remote,
            errors,
            append_timeout: 500,
        }
    }
    fn start(&mut self) -> tokio::task::JoinHandle<()> {
        tokio::task::spawn_local(self.runner.take().unwrap().run())
    }
    async fn open(&mut self) {
        let opening = self.gate.open();
        for (to, input) in self.start_requests().await {
            self.complete(&to, &input, vec![]);
        }
        opening.await.unwrap();
    }
    async fn start_requests(&mut self) -> Vec<(String, OrderedInput)> {
        let mut starts = Vec::new();
        while starts.len() < 2 {
            let (to, frame) = self.local.recv().await.unwrap();
            let value: Value = wire::decode_frame(&frame).unwrap();
            let fields = value.as_map().unwrap();
            let field = |name: &str| {
                fields
                    .iter()
                    .find(|(key, _)| key.as_str() == Some(name))
                    .map(|(_, value)| value)
                    .unwrap()
            };
            let kind = field("type").as_str().unwrap();
            let cid = field("cid").as_u64().unwrap();
            if kind == "start" {
                starts.push((to, wire::decode_frame::<OrderedInput>(&frame).unwrap()));
                continue;
            }
            let mut reply = startup_reply(kind, cid);
            if kind == "hello"
                && let LocalReply::Ack { append_timeout, .. } = &mut reply
            {
                *append_timeout = Some(self.append_timeout);
                if let LocalReply::Ack {
                    clock_sync_interval,
                    ..
                } = &mut reply
                {
                    *clock_sync_interval = Some(100);
                }
            }
            self.gate
                .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                .unwrap();
        }
        starts
    }
    fn complete(&self, to: &str, input: &OrderedInput, outputs: Vec<Bytes>) {
        let mut reply = LocalReply::ack(input.cid);
        if let LocalReply::Ack {
            tick_count,
            outputs: out,
            ..
        } = &mut reply
        {
            *tick_count = Some(input.tick_count);
            *out = Some(outputs);
        }
        self.gate
            .on_receive(wire::encode_frame(&reply).unwrap(), Some(to))
            .unwrap();
    }
    async fn next_input(&mut self) -> Vec<(String, OrderedInput)> {
        let mut result = Vec::new();
        for _ in 0..2 {
            let (to, frame) = self.local.recv().await.unwrap();
            result.push((to, wire::decode_frame(&frame).unwrap()));
        }
        result
    }
    fn trigger(&self) {
        self.gate
            .on_receive(
                {
                    let p = remote_payload();
                    wire::frame_payload(&p, &wire::checksum(&p)).unwrap()
                },
                None,
            )
            .unwrap();
    }
    async fn close(&mut self) {
        let closing = self.gate.close();
        for _ in 0..3 {
            let (to, frame) = self.local.recv().await.unwrap();
            let request: monsterxt::local::StartupRequest = wire::decode_frame(&frame).unwrap();
            assert!(matches!(
                request,
                monsterxt::local::StartupRequest::Close { .. }
            ));
            self.gate
                .on_receive(
                    wire::encode_frame(&LocalReply::ack(request.cid())).unwrap(),
                    Some(&to),
                )
                .unwrap();
        }
        closing.await.unwrap();
    }
}
fn startup_reply(kind: &str, cid: u64) -> LocalReply {
    let mut reply = LocalReply::ack(cid);
    if let LocalReply::Ack {
        module_hash,
        ram_hash,
        append_timeout,
        clock_sync_interval,
        repair,
        ..
    } = &mut reply
    {
        if kind == "hello" {
            *append_timeout = Some(500);
            *clock_sync_interval = Some(100);
            *repair = Some(monsterxt::repair::types::RepairSettings {
                repair_pages: 256,
                repair_timeout: 10_000,
            });
        }
        if kind == "open" {
            *module_hash = Some([1; 16]);
            *ram_hash = Some([2; 16]);
        }
    }
    reply
}
fn remote_payload() -> Bytes {
    use monsterxt::{
        peer,
        rpc::{Rpc, RpcEnvelope},
    };
    peer::encode(
        "b",
        RpcEnvelope {
            from: "a".into(),
            run: None,
            rpc: Rpc::Vote {
                cid: 1,
                term: 1,
                vote_granted: true,
            },
        },
    )
    .unwrap()
    .into()
}
fn outputs(payloads: &[Bytes], role: &str) -> Vec<Bytes> {
    payloads
        .iter()
        .map(|payload| match role {
            "procA" => payload.clone(),
            "procB" => Bytes::copy_from_slice(&wire::checksum(payload)),
            _ => panic!("unknown role"),
        })
        .collect()
}
fn fence(code: Code) -> Bytes {
    wire::encode_payload(&Output {
        to: "gate".into(),
        message: OutputMessage::Notice(GateNotice::Fence { code }),
    })
    .unwrap()
    .into()
}
fn shutdown_event_payload(kind: EventKind) -> Bytes {
    use monsterxt::protocol::{Envelope, Event, State, Status};
    let status = Status {
        state: State::Follower,
        leader: Some("b".into()),
        term: 1,
        seq: 1,
        commit_seq: 1,
        run: Some("1111111111111111".into()),
        followers: vec![],
    };
    let message = match kind {
        EventKind::Commit => Event::Commit { status, seq: 1 },
        EventKind::Cmd => Event::Cmd {
            status,
            cmd_seq: 1,
            cmd_count: 1,
        },
        EventKind::Change => Event::Change { status },
        _ => unreachable!(),
    };
    wire::encode_payload(&Envelope {
        to: "gate".into(),
        message,
    })
    .unwrap()
    .into()
}

#[tokio::test(flavor = "current_thread")]
async fn full_output_list_agreement_precedes_any_release() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let payload = remote_payload();
            let payloads = vec![payload.clone(), payload];
            for (to, input) in requests {
                let mut reported = outputs(&payloads, &to);
                if to == "procB" {
                    let mut corrupted = reported[1].to_vec();
                    corrupted[0] ^= 1;
                    reported[1] = corrupted.into();
                }
                h.complete(&to, &input, reported);
            }
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::LocalDisagree)
            );
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            assert!(h.gate.is_stopped());
            // Fatal handling does not coordinate shutdown; explicit cleanup still does.
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn second_completion_gates_outputs_and_the_next_input() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let payload = remote_payload();
            for (to, input) in &requests[..1] {
                h.complete(to, input, outputs(std::slice::from_ref(&payload), to));
            }
            h.trigger();
            tokio::task::yield_now().await;
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            let (to, input) = &requests[1];
            h.complete(to, input, outputs(std::slice::from_ref(&payload), to));
            let (to, frame) = h.remote.recv().await.unwrap();
            assert_eq!(to, "b");
            assert_eq!(&frame[wire::frame_bytes()..], payload.as_ref());
            assert_eq!(&frame[..wire::frame_bytes()], wire::checksum(&payload));
            let next = h.next_input().await;
            assert!(
                next.iter()
                    .all(|(_, next)| next.tick_count == input.tick_count + 1)
            );
            for (to, input) in next {
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            assert!(h.errors.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn stopped_gate_keeps_close_wait_until_explicit_successful_cleanup() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let wait = h.gate.await_event(EventKind::Close, |_| Ok(true));
            h.gate
                .on_receive(Bytes::from_static(b"bad local frame"), Some(PROCS[0]))
                .unwrap();
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::FrameCorrupt)
            );
            assert!(h.local.try_recv().is_err());
            h.close().await;
            assert_eq!(wait.await.unwrap(), GateEvent::Close);
            assert_eq!(
                h.gate.open().await.unwrap_err().code,
                Some(Code::FrameCorrupt)
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn late_close_wait_does_not_reinvoke_earlier_false_conditions() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            let calls = Rc::new(RefCell::new(0));
            let counter = calls.clone();
            let older = h.gate.await_event(EventKind::Close, move |_| {
                *counter.borrow_mut() += 1;
                Ok(false)
            });
            h.gate.close().await.unwrap();
            assert_eq!(*calls.borrow(), 1);
            assert_eq!(
                h.gate
                    .await_event(EventKind::Close, |_| Ok(true))
                    .await
                    .unwrap(),
                GateEvent::Close
            );
            assert_eq!(
                *calls.borrow(),
                1,
                "registration is not another close event"
            );
            drop(older);
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn panicking_local_transport_stops_gate_and_reports_local_failure() {
    LocalSet::new()
        .run_until(async {
            let (gate, runner) = {
                let _guard = INBOX_ENV_LOCK.read().unwrap();
                Gate::new(
                    "a",
                    vec!["a".into(), "b".into(), "c".into()],
                    Box::new(|_, _| Ok(())),
                    Box::new(|_, _| panic!("local transport panicked")),
                    GateOptions::default(),
                )
            }
            .unwrap();
            let errors = Rc::new(RefCell::new(Vec::new()));
            let capture = errors.clone();
            gate.on_error(move |error| capture.borrow_mut().push(error.clone()));
            let driver = tokio::task::spawn_local(runner.run());
            assert!(gate.open().await.is_err());
            assert!(
                gate.is_stopped(),
                "transport panic must not leave an apparently live owner"
            );
            assert_eq!(errors.borrow().len(), 1);
            assert!(
                errors.borrow()[0]
                    .message
                    .contains("local transport panicked")
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn input_timeout_stops_gate_without_automatic_close() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_options(GateOptions {
                local_timeout: Duration::from_millis(30),
                tick_interval: Duration::from_secs(3600),
                ..Default::default()
            });
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            for (to, input) in &requests[..1] {
                h.complete(to, input, vec![]);
            }
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::LocalTimeout)
            );
            assert!(h.local.try_recv().is_err());
            assert!(h.gate.is_stopped());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn explicit_close_failure_preserves_details_and_is_not_retried() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let wait = h.gate.await_event(EventKind::Close, |_| Ok(true));
            let closing = h.gate.close();
            let expected = Error::new(Code::FsError, "database owner close failed");
            for index in 0..3 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterxt::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                let reply = if index == 0 {
                    LocalReply::Err {
                        cid: request.cid(),
                        tick_count: None,
                        error: expected.clone(),
                    }
                } else {
                    LocalReply::ack(request.cid())
                };
                h.gate
                    .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                    .unwrap();
            }
            assert_eq!(closing.await.unwrap_err(), expected);
            assert_eq!(wait.await.unwrap_err(), expected);
            assert_eq!(h.gate.close().await.unwrap_err(), expected);
            assert!(h.local.try_recv().is_err());
            assert!(
                h.errors.try_recv().is_err(),
                "owner diagnostic is not mirrored by Gate"
            );
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn cancelled_owner_does_not_leave_a_live_public_handle() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let stopped = h.gate.wait_stopped();
            driver.abort();
            let _ = driver.await;
            assert_eq!(stopped.await.code, Some(Code::NodeNotOpen));
            assert!(h.gate.is_stopped());
            assert!(!h.gate.is_open());
            assert!(
                h.gate
                    .append(Bytes::from_static(b"not admitted"))
                    .await
                    .is_err()
            );
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn warning_listener_failure_stops_gate_before_later_listeners() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let observed = Rc::new(RefCell::new(false));
            h.gate.on_warn(|_| panic!("warning listener failed"));
            let gate = h.gate.clone();
            let later = observed.clone();
            h.gate.on_warn(move |_| {
                *later.borrow_mut() = gate.is_stopped();
            });
            h.gate.on_error(|_| panic!("error listener failed"));
            let (notice, mut received) = mpsc::unbounded_channel();
            h.gate.on_error(move |_| {
                notice.send(()).unwrap();
            });
            let driver = h.start();
            h.open().await;
            h.gate
                .on_receive(Bytes::from_static(b"bad remote checksum"), None)
                .unwrap();
            received.recv().await.unwrap();
            assert!(h.gate.is_stopped());
            assert!(*observed.borrow());
            assert!(
                h.errors
                    .recv()
                    .await
                    .unwrap()
                    .message
                    .contains("warning listener failed")
            );
            assert!(h.local.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn event_listener_failure_stops_gate_before_later_listeners_or_outputs() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate
                .on(EventKind::Commit, |_| panic!("commit listener failed"))
                .unwrap();
            let gate = h.gate.clone();
            let (notice, mut received) = mpsc::unbounded_channel();
            h.gate
                .on(EventKind::Commit, move |_| {
                    notice.send(gate.is_stopped()).unwrap();
                })
                .unwrap();
            let status = monsterxt::protocol::Status {
                state: monsterxt::protocol::State::Follower,
                leader: Some("b".into()),
                term: 1,
                seq: 0,
                commit_seq: 0,
                run: Some("1111111111111111".into()),
                followers: vec![],
            };
            let payloads = vec![
                Bytes::from(
                    wire::encode_payload(&monsterxt::protocol::Envelope {
                        to: "gate".into(),
                        message: monsterxt::protocol::Event::Commit { status, seq: 0 },
                    })
                    .unwrap(),
                ),
                remote_payload(),
            ];
            h.trigger();
            for (to, input) in h.next_input().await {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            assert!(received.recv().await.unwrap());
            assert!(h.gate.is_stopped());
            assert!(
                h.errors
                    .recv()
                    .await
                    .unwrap()
                    .message
                    .contains("commit listener failed")
            );
            assert!(h.remote.try_recv().is_err());
            assert!(h.local.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn listener_shutdown_is_immediate_and_skips_later_outputs_and_inputs() {
    LocalSet::new()
        .run_until(async {
            for kind in [EventKind::Change, EventKind::Commit, EventKind::Cmd] {
                for close in [false, true] {
                    let mut h = Harness::new();
                    let driver = h.start();
                    h.open().await;
                    let gate = h.gate.clone();
                    h.gate
                        .on(kind, move |_| {
                            if close {
                                drop(gate.close());
                            } else {
                                gate.stop().unwrap();
                            }
                            assert!(gate.is_stopped());
                            assert!(!gate.is_open());
                        })
                        .unwrap();
                    let gate = h.gate.clone();
                    let (notice, mut received) = mpsc::unbounded_channel();
                    h.gate
                        .on(kind, move |_| {
                            notice.send(gate.is_stopped()).unwrap();
                        })
                        .unwrap();
                    let pending = h.gate.append_batch(vec![Bytes::from_static(b"command")]);
                    let inputs = h.next_input().await;
                    // Already queued work must not start after this input's listener stops Gate.
                    h.trigger();
                    let payloads = vec![shutdown_event_payload(kind), remote_payload()];
                    for (to, input) in inputs {
                        h.complete(&to, &input, outputs(&payloads, &to));
                    }
                    assert!(received.recv().await.unwrap());
                    assert_eq!(pending.await.unwrap_err().code, Some(Code::NodeNotOpen));
                    assert!(h.remote.try_recv().is_err());
                    assert!(h.errors.try_recv().is_err());
                    if !close {
                        assert!(h.local.try_recv().is_err());
                    }
                    // Accepted close survives dropping its result; explicit close after stop still works.
                    h.close().await;
                    assert!(h.local.try_recv().is_err());
                    driver.abort();
                }
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn condition_shutdown_rejects_itself_and_all_other_ordinary_waits() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let gate = h.gate.clone();
            let waiting = h.gate.await_event(EventKind::Cmd, move |_| {
                drop(gate.close());
                Ok(true)
            });
            let other = h.gate.await_event(EventKind::Change, |_| {
                panic!("cancelled predicate must not run")
            });
            let pending = h.gate.append_batch(vec![Bytes::from_static(b"command")]);
            let inputs = h.next_input().await;
            let payloads = vec![
                shutdown_event_payload(EventKind::Cmd),
                shutdown_event_payload(EventKind::Change),
            ];
            for (to, input) in inputs {
                h.complete(&to, &input, outputs(&payloads, &to));
            }
            assert_eq!(waiting.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert_eq!(other.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert_eq!(pending.await.unwrap_err().code, Some(Code::NodeNotOpen));
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn rejected_shutdown_admission_does_not_mark_gate_stopped() {
    {
        let _lock = INBOX_ENV_LOCK.write().unwrap();
        let _env = InboxEnvGuard::set("0");
        let err = match Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions::default(),
        ) {
            Ok(_) => panic!("zero XT_MAX_INBOX must be rejected"),
            Err(error) => error,
        };
        assert_eq!(err.code, Some(Code::ArgumentIllegal));
    }
    let h = Harness::with_max_inbox(GateOptions::default(), 1);
    drop(h.gate.open());
    assert_eq!(
        h.gate.close().await.unwrap_err().code,
        Some(Code::SendError)
    );
    assert!(!h.gate.is_stopped());
    assert!(h.gate.stop().is_err());
    assert!(!h.gate.is_stopped());
}

#[tokio::test(flavor = "current_thread")]
async fn synchronous_listener_and_waiter_registration_sees_queued_incoming_events() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            for seq in 1..=32_i64 {
                let status = monsterxt::protocol::Status {
                    state: monsterxt::protocol::State::Follower,
                    leader: Some("b".into()),
                    term: 1,
                    seq,
                    commit_seq: seq,
                    run: Some("1111111111111111".into()),
                    followers: vec![],
                };
                let payloads = vec![Bytes::from(
                    wire::encode_payload(&monsterxt::protocol::Envelope {
                        to: "gate".into(),
                        message: monsterxt::protocol::Event::Commit { status, seq },
                    })
                    .unwrap(),
                )];
                h.trigger();
                let inputs = h.next_input().await;
                for (to, input) in inputs {
                    h.complete(&to, &input, outputs(&payloads, &to));
                }
                let (tx, mut rx) = mpsc::unbounded_channel();
                h.gate
                    .on(EventKind::Commit, move |event| {
                        if let GateEvent::Commit(seen) = event
                            && *seen == seq
                        {
                            let _ = tx.send(*seen);
                        }
                    })
                    .unwrap();
                let wait = h.gate.await_event(EventKind::Commit, move |event| {
                    Ok(matches!(event, GateEvent::Commit(seen) if *seen == seq))
                });
                let observed = tokio::time::timeout(Duration::from_millis(500), wait)
                    .await
                    .expect("waiter should not miss already-queued incoming commit")
                    .unwrap();
                assert_eq!(observed, GateEvent::Commit(seq));
                let notified = tokio::time::timeout(Duration::from_millis(500), rx.recv())
                    .await
                    .expect("listener should not miss already-queued incoming commit")
                    .unwrap();
                assert_eq!(notified, seq);
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn accepted_stop_is_immediate_and_preserves_existing_fatal_error() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate.stop().unwrap();
            assert!(h.gate.is_stopped());
            assert!(!h.gate.is_open());
            let error = h.gate.wait_stopped().await;
            assert_eq!(error.code, Some(Code::NodeNotOpen));
            h.gate.stop().unwrap();
            assert_eq!(h.gate.wait_stopped().await, error);
            h.close().await;
            driver.abort();

            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.gate
                .on_receive(Bytes::from_static(b"bad local frame"), Some("procA"))
                .unwrap();
            let error = h.errors.recv().await.unwrap();
            h.gate.stop().unwrap();
            assert_eq!(h.gate.wait_stopped().await, error);
            h.close().await;
            assert_eq!(h.gate.wait_stopped().await, error);
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn fence_waits_for_both_completions_and_preserves_prior_outputs() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let payloads = vec![remote_payload(), fence(Code::RepairOutcomeTimeout)];
            let (to, input) = &requests[0];
            h.complete(to, input, outputs(&payloads, to));
            tokio::task::yield_now().await;
            assert!(h.gate.is_open());
            assert!(h.remote.try_recv().is_err());
            let (to, input) = &requests[1];
            h.complete(to, input, outputs(&payloads, to));
            assert_eq!(
                h.errors.recv().await.unwrap().code,
                Some(Code::RepairOutcomeTimeout)
            );
            assert!(h.remote.try_recv().is_ok());
            assert!(h.gate.is_stopped());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn append_timeout_is_soft_and_does_not_cancel_work_waiting_behind_an_input() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            h.append_timeout = 20;
            let driver = h.start();
            h.open().await;
            h.trigger();
            let held = h.next_input().await;
            let operation = h.gate.append(Bytes::new());
            tokio::time::sleep(Duration::from_millis(40)).await;
            assert_eq!(operation.await.unwrap_err().code, Some(Code::AppendTimeout));
            assert!(h.gate.is_open());
            for (to, input) in held {
                h.complete(&to, &input, vec![]);
            }
            let requests = h.next_input().await;
            assert!(matches!(requests[0].1.input, Input::Append { .. }));
            for (to, input) in requests {
                h.complete(&to, &input, vec![]);
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn apply_watchdog_inherits_twice_append_timeout_and_allows_override() {
    LocalSet::new()
        .run_until(async {
            for explicit in [None, Some(Duration::from_millis(200))] {
                let mut h = Harness::with_options(GateOptions {
                    tick_interval: Duration::from_secs(3600),
                    apply_timeout: explicit,
                    ..Default::default()
                });
                h.append_timeout = 60;
                let driver = h.start();
                h.open().await;
                h.trigger();
                let requests = h.next_input().await;
                let execute = monsterxt::protocol::Execute {
                    cid: 2,
                    tick_count: requests[0].1.tick_count,
                    run: "a".repeat(16),
                    seq: 1,
                    entry_hash: [1; 16].into(),
                    items: vec![Bytes::new()],
                };
                let payload: Bytes = wire::encode_payload(&Output {
                    to: "apply".into(),
                    message: OutputMessage::Apply(monsterxt::rpc::ApplyRequest::Execute {
                        execute,
                    }),
                })
                .unwrap()
                .into();
                for (to, input) in requests {
                    h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
                }
                assert_eq!(h.local.recv().await.unwrap().0, "apply");
                tokio::time::sleep(Duration::from_millis(90)).await;
                assert!(h.gate.is_open());
                if explicit.is_some() {
                    tokio::time::sleep(Duration::from_millis(60)).await;
                    assert!(h.gate.is_open());
                }
                assert_eq!(h.gate.wait_stopped().await.code, Some(Code::ApplyTimeout));
                h.close().await;
                driver.abort();
            }
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_last_close_error_keeps_its_timeout_instead_of_hanging() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_options(GateOptions {
                local_timeout: Duration::from_millis(40),
                tick_interval: Duration::from_secs(3600),
                ..Default::default()
            });
            let driver = h.start();
            h.open().await;
            let closing = h.gate.close();
            for index in 0..3 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterxt::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                let reply = if index < 2 {
                    wire::encode_frame(&LocalReply::ack(request.cid())).unwrap()
                } else {
                    wire::encode_frame(&Value::Map(vec![
                        ("type".into(), "err".into()),
                        ("cid".into(), request.cid().into()),
                        ("message".into(), 123.into()),
                        ("code".into(), Code::MonsterIllegal.number().into()),
                        ("sqlCode".into(), Value::Nil),
                    ]))
                    .unwrap()
                };
                h.gate.on_receive(reply, Some(&to)).unwrap();
                tokio::task::yield_now().await;
            }
            let result = tokio::time::timeout(Duration::from_secs(1), closing)
                .await
                .expect("close must retain a deadline");
            assert_eq!(result.unwrap_err().code, Some(Code::LocalTimeout));
            assert!(h.gate.is_stopped());
            assert!(h.errors.try_recv().is_err());
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn malformed_successful_client_result_is_fatal_but_reported_error_is_soft() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            for malformed in [false, true] {
                let pending = h.gate.append(Bytes::new());
                let inputs = h.next_input().await;
                let Input::Append { client_id, .. } = &inputs[0].1.input else {
                    panic!("expected append")
                };
                let message = if malformed {
                    monsterxt::rpc::ClientReply::Ack {
                        client_id: *client_id,
                        result: Some(monsterxt::protocol::CommandResult {
                            run: "a".repeat(16),
                            cmd_seq: 1,
                            results: vec![],
                        }),
                    }
                } else {
                    monsterxt::rpc::ClientReply::Err {
                        client_id: *client_id,
                        error: Error::new(Code::AppendTimeout, "client wait expired"),
                    }
                };
                let payload: Bytes = wire::encode_payload(&Output {
                    to: "gate".into(),
                    message: OutputMessage::Client(message),
                })
                .unwrap()
                .into();
                for (to, input) in inputs {
                    h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
                }
                let error = pending.await.unwrap_err();
                if malformed {
                    assert_eq!(error.code, Some(Code::MonsterIllegal));
                    assert_eq!(
                        h.errors.recv().await.unwrap().code,
                        Some(Code::MonsterIllegal)
                    );
                    assert!(h.gate.is_stopped());
                } else {
                    assert_eq!(error.code, Some(Code::AppendTimeout));
                    assert!(h.gate.is_open());
                    assert!(h.errors.try_recv().is_err());
                }
            }
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn installation_waits_for_both_db1_owners_then_validates_apply_before_ordered_completion() {
    LocalSet::new().run_until(async {
        for corrupt in [false,true] {
            let mut h=Harness::new();let driver=h.start();h.open().await;h.trigger();let input=h.next_input().await;
            let cid: u64 = 20;let run="aaaaaaaaaaaaaaaa";
            let payload:Bytes=wire::encode_payload(&monsterxt::protocol::Envelope {to:"gate".to_string(),message:Value::Map(vec![
                ("type".into(),"repair_install".into()),("cid".into(),cid.into()),("run".into(),run.into()),("seq".into(),7.into()),
                ("db1Hash".into(),Value::Binary(vec![1;wire::cmd_bytes()])),("checkpointDigest".into(),Value::Binary(monsterxt::protocol::digest_checkpoint(run,7,&[2;16],&[3;16]).unwrap().as_slice().to_vec())),
            ])}).unwrap().into();
            for(to,input)in input{h.complete(&to,&input,outputs(std::slice::from_ref(&payload),&to));}
            let mut requests=Vec::new();
            for _ in 0..2 {
                let(to,frame)=h.local.recv().await.unwrap();let value:Value=wire::decode_frame(&frame).unwrap();
                assert_eq!(value.as_map().unwrap().iter().find(|(k,_)|k.as_str()==Some("type")).unwrap().1.as_str(),Some("repair_install"));
                let request:monsterxt::repair::types::RepairInstall=wire::decode_frame(&frame).unwrap();assert_eq!(request.cid,cid);requests.push(to);
            }
            let mut ack=LocalReply::ack(cid);
            if let LocalReply::Ack{run:r,seq,digest,..}=&mut ack{*r=Some(run.into());*seq=Some(7);*digest=Some([1;16].into());}
            h.gate.on_receive(wire::encode_frame(&ack).unwrap(),Some(&requests[0])).unwrap();tokio::task::yield_now().await;
            assert!(h.local.try_recv().is_err(),"Apply installation waits for both DB1 ACKs");
            h.gate.on_receive(wire::encode_frame(&ack).unwrap(),Some(&requests[1])).unwrap();
            let(to,frame)=h.local.recv().await.unwrap();assert_eq!(to,"apply");let request:monsterxt::repair::types::RepairApplyRequest=wire::decode_frame(&frame).unwrap();assert!(matches!(request,monsterxt::repair::types::RepairApplyRequest::RepairRamInstall{..}));
            let mut ack=LocalReply::ack(cid);
            if let LocalReply::Ack{run:r,seq,module_hash,ram_hash,..}=&mut ack{*r=Some(run.into());*seq=Some(7);*module_hash=Some([2;16]);*ram_hash=Some([if corrupt{4}else{3};16]);}
            let install_frame = wire::encode_frame(&ack).unwrap();
            h.gate.on_receive(install_frame.clone(),Some("apply")).unwrap();
            if corrupt {
                assert_eq!(h.errors.recv().await.unwrap().code,Some(Code::MonsterIllegal));assert!(h.gate.is_stopped());
            } else {
                for(to,input)in h.next_input().await{
                    assert!(matches!(&input.input,Input::Repair(monsterxt::repair::types::RepairInput::RepairInstallResult{frame}) if frame == &install_frame));
                    if let Input::Repair(r) = &input.input {
                        assert!(matches!(r.decode().unwrap(), monsterxt::repair::types::DecodedRepairInput::RepairInstallResult { reply } if reply.cid==cid && reply.run==run && reply.seq==7));
                    }
                    h.complete(&to,&input,vec![]);
                }
                assert!(h.gate.is_open());
            }
            h.close().await;driver.abort();
        }
    }).await;
}

#[tokio::test(flavor = "current_thread")]
async fn pre_open_malformed_local_frame_is_ignored_before_startup() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.gate
                .on_receive(Bytes::from_static(b"not a valid frame"), Some("procA"))
                .unwrap();
            tokio::task::yield_now().await;
            assert!(!h.gate.is_stopped());
            assert!(h.errors.try_recv().is_err());
            h.open().await;
            assert!(h.gate.is_open());
            assert!(h.errors.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn drain_cmd_rejects_when_ordered_queue_is_at_capacity_without_stopping_gate() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_max_inbox(
                GateOptions {
                    tick_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                4,
            );
            let driver = h.start();
            h.open().await;
            h.trigger();
            let first = h.next_input().await;
            for _ in 0..4 {
                h.trigger();
            }
            tokio::task::yield_now().await;
            let err = h.gate.drain_cmd().await.unwrap_err();
            assert_eq!(err.code, Some(Code::SendError));
            assert!(h.gate.is_open());
            assert!(h.errors.try_recv().is_err());
            for (to, input) in first {
                h.complete(&to, &input, vec![]);
            }
            for _ in 0..4 {
                for (to, input) in h.next_input().await {
                    h.complete(&to, &input, vec![]);
                }
            }
            let draining = h.gate.drain_cmd();
            let drain_input = h.next_input().await;
            let client_id = match &drain_input[0].1.input {
                Input::Drain { client_id } => *client_id,
                other => panic!("expected drain input, got {other:?}"),
            };
            let ack: Bytes = wire::encode_payload(&monsterxt::protocol::Envelope {
                to: "gate".to_string(),
                message: Value::Map(vec![
                    ("type".into(), "ack".into()),
                    ("clientId".into(), client_id.into()),
                ]),
            })
            .unwrap()
            .into();
            for (to, input) in drain_input {
                h.complete(&to, &input, outputs(std::slice::from_ref(&ack), &to));
            }
            for _ in 0..3 {
                let (to, frame) = h.local.recv().await.unwrap();
                let request: monsterxt::local::StartupRequest = wire::decode_frame(&frame).unwrap();
                assert!(matches!(
                    request,
                    monsterxt::local::StartupRequest::Close { .. }
                ));
                h.gate
                    .on_receive(
                        wire::encode_frame(&LocalReply::ack(request.cid())).unwrap(),
                        Some(&to),
                    )
                    .unwrap();
            }
            draining.await.unwrap();
            h.gate.close().await.unwrap();
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn saturated_pre_open_queue_evicts_cluster_message_and_opens_at_open_apply() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_max_inbox(
                GateOptions {
                    tick_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                4,
            );
            let driver = h.start();
            let opening = h.gate.open();
            let mut apply_open_cid = None;
            while apply_open_cid.is_none() {
                let (to, frame) = h.local.recv().await.unwrap();
                let value: Value = wire::decode_frame(&frame).unwrap();
                let fields = value.as_map().unwrap();
                let field = |name: &str| {
                    fields
                        .iter()
                        .find(|(key, _)| key.as_str() == Some(name))
                        .map(|(_, value)| value)
                        .unwrap()
                };
                let kind = field("type").as_str().unwrap();
                let cid = field("cid").as_u64().unwrap();
                if kind == "open" && to == "apply" {
                    apply_open_cid = Some(cid);
                    break;
                }
                let mut reply = startup_reply(kind, cid);
                if kind == "hello"
                    && let LocalReply::Ack { append_timeout, .. } = &mut reply
                {
                    *append_timeout = Some(h.append_timeout);
                }
                h.gate
                    .on_receive(wire::encode_frame(&reply).unwrap(), Some(&to))
                    .unwrap();
            }
            for term in 1i64..=4 {
                let payload = monsterxt::peer::encode(
                    "a",
                    monsterxt::rpc::RpcEnvelope {
                        from: "b".into(),
                        run: None,
                        rpc: monsterxt::rpc::Rpc::VoteRequest {
                            cid: term as u64,
                            term,
                            term_p: -1,
                            seq_p: -1,
                        },
                    },
                )
                .unwrap();
                h.gate
                    .on_receive(
                        wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap(),
                        None,
                    )
                    .unwrap();
                tokio::task::yield_now().await;
            }
            let reply = startup_reply("open", apply_open_cid.unwrap());
            h.gate
                .on_receive(wire::encode_frame(&reply).unwrap(), Some("apply"))
                .unwrap();
            let starts = h.next_input().await;
            assert!(matches!(starts[0].1.input, Input::Start { .. }));
            for (to, input) in starts {
                h.complete(&to, &input, vec![]);
            }
            opening
                .await
                .expect("saturated pre-open queue must evict cluster_message and open");
            assert!(h.gate.is_open());
            let mut terms = Vec::new();
            for _ in 0..3 {
                let reqs = h.next_input().await;
                let Input::ClusterMessage { frame } = &reqs[0].1.input else {
                    panic!("expected buffered cluster_message");
                };
                let payload = wire::verify_frame(frame).unwrap();
                let env = monsterxt::peer::decode(payload).unwrap();
                let monsterxt::rpc::Rpc::VoteRequest { term, .. } = env.message.rpc else {
                    panic!("expected vote_request");
                };
                terms.push(term);
                for (to, input) in reqs {
                    h.complete(&to, &input, vec![]);
                }
            }
            assert_eq!(terms, vec![2, 3, 4]);
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn gate_rejects_oversized_append_with_argument_illegal_and_internal_codes_stay_classified() {
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;
            let oversized = Bytes::from(vec![0u8; 64 * 1024 * 1024]);
            assert_eq!(
                h.gate.append(oversized.clone()).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert_eq!(
                h.gate.append_batch(vec![oversized]).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert!(h.gate.is_open());
            assert!(h.local.try_recv().is_err());
            h.close().await;
            driver.abort();
        })
        .await;

    assert_eq!(
        monsterxt::random::Random::new([0; 16]).unwrap_err().code,
        Some(Code::MonsterIllegal)
    );
    let mut rng = monsterxt::random::Random::new([1; 16]).unwrap();
    assert_eq!(rng.int(5, 2).unwrap_err().code, Some(Code::MonsterIllegal));
}

#[tokio::test(flavor = "current_thread")]
async fn gate_listener_off_removes_protocol_warn_and_error_listeners() {
    use monsterxt::protocol::{Event, State, Status};
    use std::cell::Cell;
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::new();
            let driver = h.start();
            h.open().await;

            let events = Rc::new(RefCell::new(Vec::<&'static str>::new()));
            let removed_warn_id = Rc::new(Cell::new(None));
            let self_warn_id = Rc::new(Cell::new(None));

            let gate_for_warn = h.gate.clone();
            let ev = events.clone();
            let target_warn = removed_warn_id.clone();
            let own_warn = self_warn_id.clone();
            let w1 = h.gate.on_warn(move |_| {
                ev.borrow_mut().push("warn1");
                if let Some(id) = own_warn.get() {
                    assert!(gate_for_warn.off(id));
                }
                if let Some(id) = target_warn.get() {
                    assert!(gate_for_warn.off(id));
                    assert!(!gate_for_warn.off(id));
                }
            });
            self_warn_id.set(Some(w1));
            let ev2 = events.clone();
            let w2 = h.gate.on_warn(move |_| ev2.borrow_mut().push("warn2"));
            removed_warn_id.set(Some(w2));

            let ev3 = events.clone();
            let c1 = h
                .gate
                .on(EventKind::Commit, move |_| ev3.borrow_mut().push("commit1"))
                .unwrap();
            let ev4 = events.clone();
            let _c2 = h
                .gate
                .on(EventKind::Commit, move |_| ev4.borrow_mut().push("commit2"))
                .unwrap();
            assert!(h.gate.off(c1));
            assert!(!h.gate.off(c1));

            let ev5 = events.clone();
            let e1 = h.gate.on_error(move |_| ev5.borrow_mut().push("err1"));
            assert!(h.gate.off(e1));

            // Bad cluster frame triggers warn listeners without stopping Gate.
            h.gate.on_receive(Bytes::from_static(b"bad"), None).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1"]);

            // Next warning sees neither w1 nor w2.
            h.gate.on_receive(Bytes::from_static(b"bad"), None).unwrap();
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1"]);

            // Trigger a Commit event via Proc outputs: only c2 runs.
            h.trigger();
            let requests = h.next_input().await;
            let payload: Bytes = wire::encode_payload(&Output {
                to: "gate".into(),
                message: OutputMessage::Event(Event::Commit {
                    status: Status {
                        state: State::Leader,
                        leader: Some("a".into()),
                        term: 1,
                        seq: 1,
                        commit_seq: 1,
                        run: Some("aaaaaaaaaaaaaaaa".into()),
                        followers: vec!["b".into(), "c".into()],
                    },
                    seq: 1,
                }),
            })
            .unwrap()
            .into();
            for (to, input) in requests {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            tokio::task::yield_now().await;
            assert_eq!(*events.borrow(), vec!["warn1", "commit2"]);

            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn runtime_apply_result_evicts_droppable_cluster_message_when_inbox_full() {
    use monsterxt::{protocol::Execute, rpc::ApplyRequest, storage::Receipt};
    LocalSet::new()
        .run_until(async {
            let mut h = Harness::with_max_inbox(
                GateOptions {
                    tick_interval: Duration::from_secs(3600),
                    ..Default::default()
                },
                4,
            );
            let driver = h.start();
            h.open().await;
            h.trigger();
            let requests = h.next_input().await;
            let exec_tick = requests[0].1.tick_count;
            let exec_cid = 505u64;
            let execute = Execute {
                cid: exec_cid,
                run: "aaaaaaaaaaaaaaaa".into(),
                tick_count: exec_tick,
                seq: 1,
                entry_hash: [0; 16].into(),
                items: vec![Bytes::from_static(b"work")],
            };
            let payload: Bytes = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute { execute }),
            })
            .unwrap()
            .into();
            for (to, input) in requests {
                h.complete(&to, &input, outputs(std::slice::from_ref(&payload), &to));
            }
            let (apply_to, _) = h.local.recv().await.unwrap();
            assert_eq!(apply_to, "apply");

            // Occupy in-flight slot and fill all 4 queue slots with cluster_messages.
            let _a0 = h.gate.append(Bytes::from_static(b"hold"));
            let held = h.next_input().await;
            for _ in 0..4 {
                h.trigger();
                tokio::task::yield_now().await;
            }
            // Deliver Apply execute completion while queue is saturated.
            let mut apply_reply = LocalReply::ack(exec_cid);
            if let LocalReply::Ack {
                tick_count,
                receipt,
                outcomes,
                ..
            } = &mut apply_reply
            {
                *tick_count = Some(exec_tick);
                *receipt = Some(Receipt {
                    seq: 1,
                    entry_hash: [0; 16].into(),
                    local_digest: [0; 16].into(),
                });
                *outcomes = Some(vec![monsterxt::protocol::Outcome::Fulfilled(
                    Bytes::from_static(b"ok"),
                )]);
            }
            h.gate
                .on_receive(wire::encode_frame(&apply_reply).unwrap(), Some("apply"))
                .unwrap();
            tokio::task::yield_now().await;
            assert!(
                h.gate.is_open(),
                "apply_result must evict droppable cluster_message"
            );

            for (to, input) in held {
                h.complete(&to, &input, vec![]);
            }
            let mut saw_apply_result = false;
            for _ in 0..4 {
                let reqs = h.next_input().await;
                if matches!(reqs[0].1.input, Input::ApplyResult { .. }) {
                    saw_apply_result = true;
                }
                for (to, input) in reqs {
                    h.complete(&to, &input, vec![]);
                }
            }
            assert!(saw_apply_result);
            assert!(h.gate.is_open());
            h.close().await;
            driver.abort();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn command_bytes_boundary_accounts_for_longest_node_id_and_protobuf_envelopes() {
    use monsterxt::{
        log::LogEntry,
        peer,
        protocol::{Entry, Execute},
        rpc::{ApplyRequest, Rpc, RpcEnvelope},
    };
    LocalSet::new()
        .run_until(async {
            let long_id = format!("node-{}", "x".repeat(80));
            let nodes = vec!["a".into(), "b".into(), long_id.clone()];
            let limit = wire::max_frame_bytes().unwrap();
            let max_item_len = limit - (256 + 2 * long_id.len() + 9 * nodes.len() + 6);
            let at_limit = Bytes::from(vec![7u8; max_item_len]);
            let over_limit = Bytes::from(vec![7u8; max_item_len + 1]);

            let packed_cmd = wire::encode_payload(&Entry::Cmd {
                items: vec![at_limit.clone()],
                match_index: vec![1 << 60, 1 << 60, 1 << 60],
            })
            .unwrap();
            let append_rpc = peer::encode(
                &long_id,
                RpcEnvelope {
                    from: long_id.clone(),
                    run: Some("aaaaaaaaaaaaaaaa".into()),
                    rpc: Rpc::Append {
                        cid: (1u64 << 63) - 1,
                        term: (1i64 << 62) - 1,
                        seq_p: (1i64 << 62) - 1,
                        term_p: (1i64 << 62) - 1,
                        commit_seq: (1i64 << 62) - 1,
                        repl_cancelled: None,
                        repair_required: true,
                        run_active: true,
                        data: Some(vec![LogEntry {
                            term: (1i64 << 62) - 1,
                            entry: packed_cmd,
                        }]),
                    },
                },
            )
            .unwrap();
            assert!(append_rpc.len() + wire::HASH_BYTES <= limit);

            let fwd_rpc = peer::encode(
                &long_id,
                RpcEnvelope {
                    from: long_id.clone(),
                    run: Some("aaaaaaaaaaaaaaaa".into()),
                    rpc: Rpc::FwdCmd {
                        cid: (1u64 << 63) - 1,
                        term: (1i64 << 62) - 1,
                        items: vec![at_limit.clone()],
                    },
                },
            )
            .unwrap();
            assert!(fwd_rpc.len() + wire::HASH_BYTES <= limit);

            let exec_frame = wire::encode_payload(&Output {
                to: "apply".into(),
                message: OutputMessage::Apply(ApplyRequest::Execute {
                    execute: Execute {
                        cid: (1u64 << 63) - 1,
                        run: "aaaaaaaaaaaaaaaa".into(),
                        tick_count: (1i64 << 62) - 1,
                        seq: (1i64 << 62) - 1,
                        entry_hash: [1; 16].into(),
                        items: vec![at_limit.clone()],
                    },
                }),
            })
            .unwrap();
            assert!(exec_frame.len() + wire::HASH_BYTES <= limit);

            let (local_tx, mut local_rx) = mpsc::unbounded_channel();
            let (gate, runner) = Gate::new(
                "a",
                nodes,
                Box::new(move |_, _| Ok(())),
                Box::new(move |to, frame| {
                    let _ = local_tx.send((to.to_owned(), frame));
                    Ok(())
                }),
                GateOptions::default(),
            )
            .unwrap();
            let driver = tokio::task::spawn_local(runner.run());
            assert_eq!(
                gate.append(over_limit).await.unwrap_err().code,
                Some(Code::ArgumentIllegal)
            );
            assert!(local_rx.try_recv().is_err());
            gate.close().await.unwrap();
            driver.abort();
        })
        .await;
}
