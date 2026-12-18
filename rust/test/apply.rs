use bytes::Bytes;
use monsterxt::{
    apply::{Apply, Guest},
    error::{Code, Error, Result},
    local::{LocalReply, Received, StartupRequest},
    protocol::{Execute, Outcome},
    repair::types::RepairApplyRequest as Repair,
    wire,
};
use std::{cell::RefCell, rc::Rc};
use tokio::sync::{mpsc, oneshot};

const RUN: &str = "1111111111111111";
const CID: u64 = 2;
#[derive(Default)]
struct Counter {
    ram: [u8; 8],
    calls: Rc<RefCell<Vec<(u64, u32)>>>,
    delay: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    trap: bool,
    bad_swap: bool,
}
impl Guest for Counter {
    fn init(&mut self) -> Result<()> {
        self.ram.fill(0);
        Ok(())
    }
    async fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> Result<Bytes> {
        self.calls.borrow_mut().push((seq, idx));
        let delay = self.delay.borrow_mut().take();
        if let Some(delay) = delay {
            let _ = delay.await;
        }
        let n = u64::from_le_bytes(self.ram) + input.first().copied().unwrap_or(0) as u64;
        self.ram = n.to_le_bytes();
        if self.trap {
            return Err(Error::new(Code::ApplyError, "guest trap"));
        }
        Ok(Bytes::copy_from_slice(&self.ram))
    }
    fn snapshot(&self) -> Result<Bytes> {
        Ok(Bytes::copy_from_slice(&self.ram))
    }
    fn swap(&mut self, image: &[u8]) -> Result<()> {
        self.ram.copy_from_slice(image);
        if self.bad_swap {
            self.ram[0] ^= 1;
        }
        Ok(())
    }
}
fn execute(seq: i64, tick: i64, items: Vec<Bytes>) -> Execute {
    Execute {
        cid: CID,
        tick_count: tick,
        run: RUN.into(),
        seq,
        entry_hash: [1; 16].into(),
        items,
    }
}
fn owner(guest: Counter) -> Apply<Counter> {
    let mut apply = Apply::new("A", [7; 16], guest).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    apply
}
fn run(future: impl Future<Output = ()>) {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            tokio::time::timeout(std::time::Duration::from_secs(5), future)
                .await
                .unwrap()
        })
}

#[test]
fn batches_preserve_owned_bytes_and_pass_the_cmd_seq_and_item_idx() {
    run(async {
        let calls = Rc::new(RefCell::new(Vec::new()));
        let mut apply = owner(Counter {
            calls: calls.clone(),
            ..Default::default()
        });
        let first = apply
            .execute(execute(
                1,
                1,
                vec![
                    Bytes::from_static(&[2]),
                    Bytes::new(),
                    Bytes::from_static(&[3]),
                ],
            ))
            .await
            .unwrap();
        assert_eq!(
            first.outcomes,
            vec![
                Outcome::Fulfilled(Bytes::copy_from_slice(&2u64.to_le_bytes())),
                Outcome::Fulfilled(Bytes::copy_from_slice(&2u64.to_le_bytes())),
                Outcome::Fulfilled(Bytes::copy_from_slice(&5u64.to_le_bytes()))
            ]
        );
        let seq = (1_i64 << 53) + 1;
        let next = apply
            .execute(execute(seq, 2, vec![Bytes::from_static(&[4])]))
            .await
            .unwrap();
        assert_eq!(next.ram_hash, wire::hash(&9u64.to_le_bytes()));
        assert_eq!(&*calls.borrow(), &[(1, 0), (1, 1), (1, 2), (seq as u64, 0)]);
        assert_eq!(first.outcomes[0].value().as_ref(), &2u64.to_le_bytes());
    })
}
#[test]
fn duplicate_execution_and_guest_traps_stop_the_owner() {
    run(async {
        let mut apply = owner(Counter::default());
        let request = execute(1, 1, vec![Bytes::new()]);
        apply.execute(request.clone()).await.unwrap();
        assert_eq!(
            apply.execute(request).await.unwrap_err().code,
            Some(Code::MonsterIllegal)
        );
        assert!(apply.is_stopped());
        let mut apply = owner(Counter {
            trap: true,
            ..Default::default()
        });
        assert_eq!(
            apply
                .execute(execute(1, 1, vec![Bytes::from_static(&[8])]))
                .await
                .unwrap_err()
                .code,
            Some(Code::ApplyError)
        );
        assert!(!apply.is_open());
    })
}
#[test]
fn checkpoint_remains_frozen_and_install_continues_at_the_next_cmd_seq() {
    run(async {
        let mut donor = owner(Counter::default());
        donor
            .execute(execute(1, 1, vec![Bytes::from_static(&[5])]))
            .await
            .unwrap();
        let pin = donor
            .repair(Repair::RepairRamPin {
                cid: CID,
                run: RUN.into(),
                seq: 3,
            })
            .unwrap();
        let LocalReply::Ack {
            ram_hash: Some(hash),
            ..
        } = pin
        else {
            panic!("pin")
        };
        donor
            .execute(execute(4, 2, vec![Bytes::from_static(&[2])]))
            .await
            .unwrap();
        let read = donor
            .repair(Repair::RepairRamRead {
                cid: CID,
                run: RUN.into(),
                seq: 3,
                offset: 0,
                length: 8,
            })
            .unwrap();
        let LocalReply::Ack {
            data: Some(data), ..
        } = read
        else {
            panic!("read")
        };
        assert_eq!(data.as_ref(), &5u64.to_le_bytes());
        let calls = Rc::new(RefCell::new(Vec::new()));
        let mut target = owner(Counter {
            calls: calls.clone(),
            ..Default::default()
        });
        for offset in [0, 4] {
            target
                .repair(Repair::RepairRamStage {
                    cid: CID,
                    run: RUN.into(),
                    seq: 3,
                    checkpoint_digest: monsterxt::protocol::digest_checkpoint(
                        RUN, 3, &[7; 16], &hash,
                    )
                    .unwrap(),
                    size: 8,
                    offset,
                    data: data.slice(offset..offset + 4),
                })
                .unwrap();
        }
        target
            .repair(Repair::RepairRamInstall {
                cid: CID,
                run: RUN.into(),
                seq: 3,
                checkpoint_digest: monsterxt::protocol::digest_checkpoint(RUN, 3, &[7; 16], &hash)
                    .unwrap(),
            })
            .unwrap();
        let result = target
            .execute(execute(4, 1, vec![Bytes::from_static(&[2])]))
            .await
            .unwrap();
        assert_eq!(result.ram_hash, wire::hash(&7u64.to_le_bytes()));
        assert_eq!(&*calls.borrow(), &[(4, 0)]);
        donor
            .repair(Repair::RepairRamRelease {
                cid: CID,
                run: RUN.into(),
                seq: 3,
            })
            .unwrap();
        assert!(
            donor
                .repair(Repair::RepairRamRead {
                    cid: CID,
                    run: RUN.into(),
                    seq: 3,
                    offset: 0,
                    length: 8
                })
                .is_err()
        );
    })
}
#[test]
fn installation_checks_final_memory_and_module_identity() {
    for (bad_swap, module_hash, expected) in [
        (true, [7; 16], Code::RepairFailed),
        (false, [8; 16], Code::RepairFailed),
    ] {
        let mut target = owner(Counter {
            bad_swap,
            ..Default::default()
        });
        let data = Bytes::copy_from_slice(&5u64.to_le_bytes());
        let hash = wire::hash(&data);
        target
            .repair(Repair::RepairRamStage {
                cid: CID,
                run: RUN.into(),
                seq: 3,
                checkpoint_digest: monsterxt::protocol::digest_checkpoint(
                    RUN,
                    3,
                    &module_hash,
                    &hash,
                )
                .unwrap(),
                size: 8,
                offset: 0,
                data,
            })
            .unwrap();
        assert_eq!(
            target
                .repair(Repair::RepairRamInstall {
                    cid: CID,
                    run: RUN.into(),
                    seq: 3,
                    checkpoint_digest: monsterxt::protocol::digest_checkpoint(
                        RUN,
                        3,
                        &module_hash,
                        &hash
                    )
                    .unwrap()
                })
                .unwrap_err()
                .code,
            Some(expected)
        );
        assert!(target.is_stopped());
    }
}
#[test]
fn frozen_reads_and_release_are_serviced_while_step_waits() {
    run(async {
        tokio::task::LocalSet::new()
            .run_until(async {
                let calls = Rc::new(RefCell::new(Vec::new()));
                let delay = Rc::new(RefCell::new(None));
                let mut apply = owner(Counter {
                    calls: calls.clone(),
                    delay: delay.clone(),
                    ..Default::default()
                });
                apply
                    .execute(execute(1, 1, vec![Bytes::from_static(&[5])]))
                    .await
                    .unwrap();
                apply
                    .repair(Repair::RepairRamPin {
                        cid: CID,
                        run: RUN.into(),
                        seq: 3,
                    })
                    .unwrap();
                let (release, wait) = oneshot::channel();
                *delay.borrow_mut() = Some(wait);
                let (tx, rx) = mpsc::channel(16);
                let (reply, mut replies) = mpsc::unbounded_channel();
                let send = Box::new(move |_: &str, frame: Bytes| {
                    reply.send(frame).unwrap();
                    Ok(())
                });
                let task = tokio::task::spawn_local(apply.run(rx, send));
                let mut value = wire::decode_payload::<monsterxt::Value>(
                    &wire::encode_payload(&execute(4, 2, vec![Bytes::from_static(&[2])])).unwrap(),
                )
                .unwrap();
                if let monsterxt::Value::Map(fields) = &mut value {
                    fields.push(("type".into(), "execute".into()));
                }
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&value).unwrap(),
                })
                .await
                .unwrap();
                tokio::time::timeout(std::time::Duration::from_secs(1), async {
                    while calls.borrow().len() < 2 {
                        assert!(!task.is_finished(), "owner exited before step");
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&Repair::RepairRamRead {
                        cid: CID,
                        run: RUN.into(),
                        seq: 3,
                        offset: 0,
                        length: 8,
                    })
                    .unwrap(),
                })
                .await
                .unwrap();
                let reply: LocalReply = wire::decode_frame(
                    &tokio::time::timeout(std::time::Duration::from_secs(1), replies.recv())
                        .await
                        .unwrap()
                        .unwrap(),
                )
                .unwrap();
                let LocalReply::Ack {
                    data: Some(data), ..
                } = reply
                else {
                    panic!("frozen read must finish before pending step")
                };
                assert_eq!(data.as_ref(), &5u64.to_le_bytes());
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&Repair::RepairRamRelease {
                        cid: CID,
                        run: RUN.into(),
                        seq: 3,
                    })
                    .unwrap(),
                })
                .await
                .unwrap();
                replies.recv().await.unwrap();
                release.send(()).unwrap();
                let reply: LocalReply = wire::decode_frame(&replies.recv().await.unwrap()).unwrap();
                let LocalReply::Ack {
                    ram_hash: Some(hash),
                    ..
                } = reply
                else {
                    panic!("execution completion")
                };
                assert_eq!(hash, wire::hash(&7u64.to_le_bytes()));
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&StartupRequest::Close { cid: CID }).unwrap(),
                })
                .await
                .unwrap();
                replies.recv().await.unwrap();
                task.await.unwrap().unwrap();
            })
            .await;
    })
}

#[test]
fn empty_memory_can_be_staged_installed_and_stepped() {
    struct Empty;
    impl Guest for Empty {
        fn init(&mut self) -> Result<()> {
            Ok(())
        }
        async fn step(&mut self, _: &[u8], seq: u64, idx: u32) -> Result<Bytes> {
            assert_eq!((seq, idx), (4, 0));
            Ok(Bytes::new())
        }
        fn snapshot(&self) -> Result<Bytes> {
            Ok(Bytes::new())
        }
        fn swap(&mut self, image: &[u8]) -> Result<()> {
            assert!(image.is_empty());
            Ok(())
        }
    }
    run(async {
        let mut apply = Apply::new("A", [7; 16], Empty).unwrap();
        apply.hello([1; 16]).unwrap();
        apply.open().unwrap();
        let hash = wire::hash(&[]);
        apply
            .repair(Repair::RepairRamStage {
                cid: CID,
                run: RUN.into(),
                seq: 3,
                checkpoint_digest: monsterxt::protocol::digest_checkpoint(RUN, 3, &[7; 16], &hash)
                    .unwrap(),
                size: 0,
                offset: 0,
                data: Bytes::new(),
            })
            .unwrap();
        apply
            .repair(Repair::RepairRamInstall {
                cid: CID,
                run: RUN.into(),
                seq: 3,
                checkpoint_digest: monsterxt::protocol::digest_checkpoint(RUN, 3, &[7; 16], &hash)
                    .unwrap(),
            })
            .unwrap();
        let result = apply
            .execute(execute(4, 1, vec![Bytes::new()]))
            .await
            .unwrap();
        assert_eq!(result.ram_hash, hash);
        assert_eq!(result.outcomes, vec![Outcome::Fulfilled(Bytes::new())]);
    });
}

#[test]
fn real_guest_trap_is_fatal_without_a_rejected_outcome() {
    let directory = tempfile::tempdir().unwrap();
    let wasm = directory.path().join("step.wasm");
    let build = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../wasm/build.sh");
    assert!(
        std::process::Command::new(build)
            .arg(&wasm)
            .status()
            .unwrap()
            .success()
    );
    let mut apply = Apply::wasm("A", &std::fs::read(wasm).unwrap()).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    run(async {
        // The C guest accepts only an empty input or a full uint64 and traps otherwise.
        let error = apply
            .execute(execute(1, 1, vec![Bytes::from_static(&[1])]))
            .await
            .unwrap_err();
        assert_eq!(error.code, Some(Code::ApplyError));
        assert!(apply.is_stopped());
        assert!(!apply.is_open());
        assert_eq!(apply.fatal_error(), Some(&error));
    });
}

#[test]
fn execution_error_reply_is_attempted_before_fatal_listeners() {
    run(async {
        let events = Rc::new(RefCell::new(Vec::new()));
        let apply = owner(Counter {
            trap: true,
            ..Default::default()
        });
        let observed = events.clone();
        apply
            .diagnostics()
            .on_error(move |_| observed.borrow_mut().push("fatal"));
        let observed = events.clone();
        let send = Box::new(move |_: &str, frame: Bytes| {
            let reply: LocalReply = wire::decode_frame(&frame)?;
            assert!(matches!(
                reply,
                LocalReply::Err {
                    error: Error {
                        code: Some(Code::ApplyError),
                        ..
                    },
                    ..
                }
            ));
            observed.borrow_mut().push("reply");
            Ok(())
        });
        let (tx, rx) = mpsc::channel(1);
        let request = monsterxt::rpc::ApplyRequest::Execute {
            execute: execute(1, 1, vec![Bytes::from_static(&[1])]),
        };
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&request).unwrap(),
        })
        .await
        .unwrap();
        assert_eq!(
            apply.run(rx, send).await.unwrap_err().code,
            Some(Code::ApplyError)
        );
        assert_eq!(&*events.borrow(), &["reply", "fatal"]);
    });
}

#[test]
fn startup_and_repair_error_replies_precede_fatal_listeners() {
    run(async {
        // 1. Startup failure (Open before Hello)
        let events = Rc::new(RefCell::new(Vec::new()));
        let apply = Apply::new("A", [7; 16], Counter::default()).unwrap();
        let observed = events.clone();
        apply
            .diagnostics()
            .on_error(move |_| observed.borrow_mut().push("error"));
        let observed = events.clone();
        apply
            .diagnostics()
            .on_close(move || observed.borrow_mut().push("close"));
        let observed = events.clone();
        let send = Box::new(move |_: &str, frame: Bytes| {
            let reply: LocalReply = wire::decode_frame(&frame)?;
            assert!(matches!(reply, LocalReply::Err { .. }));
            observed.borrow_mut().push("reply");
            Ok(())
        });
        let (tx, rx) = mpsc::channel(1);
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&monsterxt::local::StartupRequest::Open { cid: CID })
                .unwrap(),
        })
        .await
        .unwrap();
        assert_eq!(
            apply.run(rx, send).await.unwrap_err().code,
            Some(Code::MonsterIllegal)
        );
        assert_eq!(*events.borrow(), vec!["reply", "error", "close"]);

        // 2. Repair failure (RepairRamRead for missing snapshot)
        let events = Rc::new(RefCell::new(Vec::new()));
        let apply = owner(Counter::default());
        let observed = events.clone();
        apply
            .diagnostics()
            .on_error(move |_| observed.borrow_mut().push("error"));
        let observed = events.clone();
        apply
            .diagnostics()
            .on_close(move || observed.borrow_mut().push("close"));
        let observed = events.clone();
        let send = Box::new(move |_: &str, frame: Bytes| {
            let reply: LocalReply = wire::decode_frame(&frame)?;
            assert!(matches!(reply, LocalReply::Err { .. }));
            observed.borrow_mut().push("reply");
            Ok(())
        });
        let (tx, rx) = mpsc::channel(1);
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&Repair::RepairRamRead {
                cid: CID,
                run: RUN.into(),
                seq: 1,
                offset: 0,
                length: 1,
            })
            .unwrap(),
        })
        .await
        .unwrap();
        assert_eq!(
            apply.run(rx, send).await.unwrap_err().code,
            Some(Code::MonsterIllegal)
        );
        assert_eq!(*events.borrow(), vec!["reply", "error", "close"]);
    });
}

#[test]
fn repair_ram_stage_rejects_mismatched_size_before_allocating() {
    let mut apply = Apply::new("A", [7; 16], Counter::default()).unwrap();
    apply.hello([1; 16]).unwrap();
    apply.open().unwrap();
    let err = apply
        .repair(Repair::RepairRamStage {
            cid: CID,
            run: RUN.into(),
            seq: 1,
            checkpoint_digest: [1; 16].into(),
            size: 1024 * 1024 * 1024,
            offset: 0,
            data: Bytes::from_static(b"x"),
        })
        .unwrap_err();
    assert_eq!(err.code, Some(Code::MonsterIllegal));
}

#[test]
fn fresh_pin_stage_retry_digest_check_and_warn_panic_error_propagation() {
    // Fresh pin before any execute binds run, and rejects a different run afterward.
    let mut donor = Apply::new("A", [7; 16], Counter::default()).unwrap();
    donor.hello([1; 16]).unwrap();
    donor.open().unwrap();
    let pin = donor
        .repair(Repair::RepairRamPin {
            cid: CID,
            run: RUN.into(),
            seq: 2,
        })
        .unwrap();
    assert!(matches!(pin, LocalReply::Ack { .. }));
    let wrong_run = donor
        .repair(Repair::RepairRamPin {
            cid: CID,
            run: "bbbbbbbbbbbbbbbb".into(),
            seq: 3,
        })
        .unwrap_err();
    assert_eq!(wrong_run.code, Some(Code::MonsterIllegal));

    // Stage retry from offset 0 resets cleanly; mismatched continuation digest is rejected.
    let mut target = Apply::new("B", [7; 16], Counter::default()).unwrap();
    target.hello([1; 16]).unwrap();
    target.open().unwrap();
    let digest_a = [0x11; 16].into();
    let digest_b = [0x22; 16].into();
    target
        .repair(Repair::RepairRamStage {
            cid: CID,
            run: RUN.into(),
            seq: 3,
            checkpoint_digest: digest_a,
            size: 8,
            offset: 0,
            data: Bytes::from_static(&[1, 2, 3, 4]),
        })
        .unwrap();
    target
        .repair(Repair::RepairRamStage {
            cid: CID,
            run: RUN.into(),
            seq: 3,
            checkpoint_digest: digest_a,
            size: 8,
            offset: 0,
            data: Bytes::from_static(&[5, 6, 7, 8]),
        })
        .unwrap();
    let bad_cont = target
        .repair(Repair::RepairRamStage {
            cid: CID,
            run: RUN.into(),
            seq: 3,
            checkpoint_digest: digest_b,
            size: 8,
            offset: 4,
            data: Bytes::from_static(&[9, 10, 11, 12]),
        })
        .unwrap_err();
    assert_eq!(bad_cont.code, Some(Code::MonsterIllegal));

    // Warning listener panic on bad sender in run() must return Err (not Ok(())) and exit.
    run(async {
        use monsterxt::local::SendFrame;
        let apply = Apply::new("A", [7; 16], Counter::default()).unwrap();
        apply
            .diagnostics()
            .on_warn(|_| panic!("bad sender warn boom"));
        let send: SendFrame = Box::new(|_, _| Ok(()));
        let (tx, rx) = mpsc::channel(2);
        tx.send(Received {
            from: "procA".into(),
            frame: Bytes::new(),
        })
        .await
        .unwrap();
        let err = apply.run(rx, send).await.unwrap_err();
        assert!(err.message.contains("bad sender warn boom"));
    });

    // Malformed request with a valid cid sends best-effort LocalReply::Err before failing.
    run(async {
        use monsterxt::{local::SendFrame, wire};
        let apply = Apply::new("A", [7; 16], Counter::default()).unwrap();
        let replies = Rc::new(RefCell::new(Vec::<LocalReply>::new()));
        let seen = replies.clone();
        let send: SendFrame = Box::new(move |_, frame| {
            seen.borrow_mut().push(wire::decode_frame(&frame)?);
            Ok(())
        });
        let (tx, rx) = mpsc::channel(2);
        let bad_cid = 22u64;
        let malformed = monsterxt::Value::Map(vec![
            ("type".into(), "bogus_op".into()),
            ("cid".into(), bad_cid.into()),
        ]);
        tx.send(Received {
            from: "gate".into(),
            frame: wire::encode_frame(&malformed).unwrap(),
        })
        .await
        .unwrap();
        let err = apply.run(rx, send).await.unwrap_err();
        assert_eq!(err.code, Some(Code::RpcIllegal));
        assert!(matches!(
            replies.borrow().as_slice(),
            [LocalReply::Err {
                cid,
                error,
                ..
            }] if *cid == bad_cid && error.code == Some(Code::RpcIllegal) && error.stack.is_none()
        ));
    });
}

#[test]
fn chunked_memory_hash_during_active_repair_matches_direct_hash_and_serves_reads() {
    struct BigGuest(Vec<u8>);
    impl Guest for BigGuest {
        fn init(&mut self) -> monsterxt::Result<()> {
            Ok(())
        }
        async fn step(&mut self, input: &[u8], _seq: u64, _idx: u32) -> monsterxt::Result<Bytes> {
            if let Some(first) = input.first() {
                self.0[0] = self.0[0].wrapping_add(*first);
            }
            Ok(Bytes::copy_from_slice(&self.0[..4]))
        }
        fn snapshot(&self) -> monsterxt::Result<Bytes> {
            Ok(Bytes::copy_from_slice(&self.0))
        }
        fn memory_size(&self) -> monsterxt::Result<usize> {
            Ok(self.0.len())
        }
        fn memory_hash(&self) -> monsterxt::Result<[u8; 16]> {
            Ok(monsterxt::wire::hash(&self.0))
        }
        fn memory_bytes(&self) -> Option<&[u8]> {
            Some(&self.0)
        }
        fn swap(&mut self, image: &[u8]) -> monsterxt::Result<()> {
            self.0.copy_from_slice(image);
            Ok(())
        }
    }

    run(async {
        use monsterxt::{local::SendFrame, wire};
        let mem = vec![0x5au8; 9 * 1024 * 1024]; // > 2 x 4 MiB chunks
        let mut expected = mem.clone();
        expected[0] = expected[0].wrapping_add(7);
        let expected_hash = wire::hash(&expected);

        let mut apply = Apply::new("A", [7; 16], BigGuest(mem)).unwrap();
        apply.hello([1; 16]).unwrap();
        apply.open().unwrap();
        apply
            .repair(Repair::RepairRamPin {
                cid: 10,
                run: RUN.into(),
                seq: 0,
            })
            .unwrap();

        let (reply_tx, mut reply_rx) = mpsc::channel(4);
        let send: SendFrame = Box::new(move |_, frame| {
            reply_tx.try_send(frame).unwrap();
            Ok(())
        });
        let (tx, rx) = mpsc::channel(4);
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async move {
                let task = tokio::task::spawn_local(apply.run(rx, send));
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&monsterxt::Value::Map(vec![
                        ("to".into(), "apply".into()),
                        (
                            "message".into(),
                            wire::decode_payload::<monsterxt::Value>(
                                &wire::encode_payload(&monsterxt::rpc::ApplyRequest::Execute {
                                    execute: execute(1, 1, vec![Bytes::from_static(&[7])]),
                                })
                                .unwrap(),
                            )
                            .unwrap(),
                        ),
                    ]))
                    .unwrap(),
                })
                .await
                .unwrap();
                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&Repair::RepairRamRead {
                        cid: 11,
                        run: RUN.into(),
                        seq: 0,
                        offset: 0,
                        length: 16,
                    })
                    .unwrap(),
                })
                .await
                .unwrap();

                let first: LocalReply =
                    wire::decode_frame(&reply_rx.recv().await.unwrap()).unwrap();
                let second: LocalReply =
                    wire::decode_frame(&reply_rx.recv().await.unwrap()).unwrap();
                // Because Apply yields during chunked memory_hash with biased select!, RepairRamRead (cid 11) completes before Execute (cid 1)!
                assert_eq!(first.cid(), 11);
                assert_eq!(second.cid(), CID);
                let LocalReply::Ack {
                    ram_hash: Some(hash),
                    ..
                } = second
                else {
                    panic!("expected execute completion ack");
                };
                assert_eq!(hash, expected_hash);

                tx.send(Received {
                    from: "gate".into(),
                    frame: wire::encode_frame(&StartupRequest::Close { cid: 12 }).unwrap(),
                })
                .await
                .unwrap();
                reply_rx.recv().await.unwrap();
                task.await.unwrap().unwrap();
            })
            .await;
    });
}
