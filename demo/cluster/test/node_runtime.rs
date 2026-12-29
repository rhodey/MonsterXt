use bytes::Bytes;
use monsterxt_demo_cluster::{
    node_runtime::{
        ActiveIpc, ActiveIpcSlot, CleanupInFlightGuard, CloseOutcome, EXIT_CLOSE_TIMEOUT,
        EXIT_CRASH_LOOP, EXIT_HEALTH_TIMEOUT, EXIT_LINK_IO, EXIT_POLL_TIMEOUT, EmergencyCleanup,
        WorkerFaultController, acquire_exclusive_lock, cleanup_failed_attempt_ipc,
        cleanup_prev_active_ipc, emergency_kill_and_reap_pids, fatal_exit_code,
        finish_parent_process, finish_parent_shutdown, finish_worker_owner, forward_ipc_to_worker,
        is_fd_closed_nonblock, parse_parent_args, reap_remaining_children_until,
        record_attempt_is_crash_loop, remove_dir_all_ignore_not_found,
        spawn_parent_lifeline_watcher,
    },
    protocol::FaultInject,
    superlink::{DisconnectReason, SuperLink},
};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    io,
    os::fd::AsRawFd,
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::sync::mpsc;

#[test]
fn exclusive_lock_rejects_concurrent_owner_and_releases_on_drop() {
    let dir = tempfile::tempdir().unwrap();
    let lock_path = dir.path().join("1.lock");
    let guard = acquire_exclusive_lock(&lock_path).expect("first lock should succeed");
    assert!(acquire_exclusive_lock(&lock_path).is_err());
    drop(guard);
    let guard2 = acquire_exclusive_lock(&lock_path).expect("lock should succeed after drop");
    drop(guard2);
}

#[test]
fn exclusive_lock_retries_transient_contention_and_is_fd_closed_detects_eof() {
    let dir = tempfile::tempdir().unwrap();
    let lock_path = dir.path().join("transient.lock");
    let guard = acquire_exclusive_lock(&lock_path).expect("initial lock");

    let handle = std::thread::spawn(move || {
        std::thread::sleep(Duration::from_millis(25));
        drop(guard);
    });
    let reacquired = acquire_exclusive_lock(&lock_path).expect("transient lock retry succeeds");
    handle.join().unwrap();
    drop(reacquired);

    let mut fds = [-1; 2];
    assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
    assert!(!is_fd_closed_nonblock(fds[0]));
    unsafe {
        libc::close(fds[1]);
    }
    assert!(is_fd_closed_nonblock(fds[0]));
    unsafe {
        libc::close(fds[0]);
    }
    assert!(is_fd_closed_nonblock(-1));
}

#[test]
fn crash_loop_detector_trips_on_rapid_restarts_and_prunes_old_window() {
    let t0 = Instant::now();
    let mut starts = VecDeque::new();
    for i in 0..5 {
        assert!(!record_attempt_is_crash_loop(
            &mut starts,
            t0 + Duration::from_secs(i)
        ));
    }
    assert!(record_attempt_is_crash_loop(
        &mut starts,
        t0 + Duration::from_secs(5)
    ));
    assert!(!record_attempt_is_crash_loop(
        &mut starts,
        t0 + Duration::from_secs(16)
    ));
}

#[test]
fn parse_parent_args_validates_required_and_rejects_legacy_flags() {
    let ok = parse_parent_args(
        &[
            "--id".into(),
            "2".into(),
            "--wasm".into(),
            "/tmp/step.wasm".into(),
            "--super-fd".into(),
            "7".into(),
            "--parent-fd".into(),
            "8".into(),
        ],
        "--wasm",
    )
    .unwrap();
    assert_eq!(ok.id, "2");
    assert_eq!(ok.extra_path, PathBuf::from("/tmp/step.wasm"));
    assert_eq!(ok.super_fd, 7);
    assert_eq!(ok.parent_fd, Some(8));

    assert!(
        parse_parent_args(
            &[
                "--id".into(),
                "1".into(),
                "--super-addr".into(),
                "127.0.0.1:9".into(),
            ],
            "--wasm",
        )
        .is_err()
    );
    assert!(
        parse_parent_args(
            &["--id".into(), "1".into(), "--wasm".into(), "a".into()],
            "--wasm",
        )
        .is_err()
    );
}

#[tokio::test(flavor = "current_thread")]
async fn worker_fault_controller_preserves_unreaped_pids_across_stop_and_clears_on_reap() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let mut child = std::process::Command::new("/bin/sleep")
                .arg("30")
                .spawn()
                .expect("spawn sleep");
            let pid = child.id();

            let ctrl = WorkerFaultController::default();
            let mut map = BTreeMap::new();
            map.insert("procB".to_owned(), pid);
            ctrl.set_attempt_workers(map);

            // Freeze then stop: on_stop() must thaw + block further faults, yet keep unreaped_pids!
            ctrl.inject(
                FaultInject::FreezeWorker {
                    role: "procB".into(),
                    duration_ms: 5000,
                },
                false,
            );
            ctrl.on_stop();
            // Subsequent kill_worker fault must be ignored once on_stop() cleared live_workers.
            ctrl.inject(
                FaultInject::KillWorker {
                    role: "procB".into(),
                },
                false,
            );
            assert!(child.try_wait().unwrap().is_none());

            let unreaped = ctrl.take_unreaped_pids();
            assert_eq!(unreaped, vec![pid]);

            // Re-populate and verify on_workers_reaped() clears unreaped_pids.
            let mut map2 = BTreeMap::new();
            map2.insert("procB".to_owned(), pid);
            ctrl.set_attempt_workers(map2);
            ctrl.on_workers_reaped();
            assert!(ctrl.take_unreaped_pids().is_empty());

            let _ = child.kill();
            let _ = child.wait();
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn worker_drain_exits_on_ok_and_survives_incoming_frames_during_drain() {
    let draining = Rc::new(Cell::new(false));
    let (incoming_tx, incoming_rx) = mpsc::channel::<Bytes>(4);
    let (ipc_tx, mut ipc_rx) = mpsc::channel::<Bytes>(4);

    let (done_tx, done_rx) = tokio::sync::oneshot::channel::<()>();
    let t0 = Instant::now();
    let owner = async {
        let _ = done_rx.await;
        drop(incoming_rx);
        let err = finish_worker_owner(
            "test/procA",
            &draining,
            Duration::from_millis(60),
            Ok::<(), &'static str>(()),
            || "procA stopped unexpectedly",
        )
        .await;
        Err::<(), &'static str>(err)
    };
    let recv_count = Rc::new(Cell::new(0usize));
    let recv_count_net = recv_count.clone();
    let network = forward_ipc_to_worker(
        &draining,
        async || {
            let frame = ipc_rx.recv().await.ok_or("ipc closed")?;
            recv_count_net.set(recv_count_net.get() + 1);
            Ok(frame)
        },
        |frame| incoming_tx.try_send(frame).map_err(|_| "incoming closed"),
    );

    let driver = async {
        let _ = done_tx.send(());
        tokio::time::sleep(Duration::from_millis(5)).await;
        ipc_tx
            .send(Bytes::from_static(b"late-frame-1"))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
        ipc_tx
            .send(Bytes::from_static(b"late-frame-2"))
            .await
            .unwrap();
        std::future::pending::<()>().await;
    };

    let res = tokio::select! {
        biased;
        r = owner => r,
        r = network => r,
        _ = driver => unreachable!(),
    };
    assert_eq!(res.unwrap_err(), "procA stopped unexpectedly");
    assert!(t0.elapsed() >= Duration::from_millis(50));
    // Both late frames must be polled and discarded so IpcEndpoint::recv() stays pumped during drain.
    assert_eq!(recv_count.get(), 2);
}

#[test]
fn fatal_exit_code_maps_disconnect_crash_and_close_timeout() {
    assert_eq!(
        fatal_exit_code::<&str>(true, Some(DisconnectReason::PollTimeout), &CloseOutcome::Ok),
        EXIT_CRASH_LOOP
    );
    assert_eq!(
        fatal_exit_code::<&str>(
            false,
            Some(DisconnectReason::PollTimeout),
            &CloseOutcome::Ok
        ),
        EXIT_POLL_TIMEOUT
    );
    assert_eq!(
        fatal_exit_code::<&str>(
            false,
            Some(DisconnectReason::HealthTimeout),
            &CloseOutcome::Ok
        ),
        EXIT_HEALTH_TIMEOUT
    );
    assert_eq!(
        fatal_exit_code::<&str>(false, Some(DisconnectReason::IoError), &CloseOutcome::Ok),
        EXIT_LINK_IO
    );
    assert_eq!(
        fatal_exit_code::<&str>(false, None, &CloseOutcome::TimedOut),
        EXIT_CLOSE_TIMEOUT
    );
    assert_eq!(fatal_exit_code::<&str>(false, None, &CloseOutcome::Ok), 1);
}

#[test]
fn finish_parent_process_reaps_untracked_child_and_skips_in_flight_cleanup() {
    let mut child = std::process::Command::new("/bin/sh")
        .args(["-c", "exit 0"])
        .spawn()
        .expect("spawn short child");
    let pid = child.id() as libc::pid_t;
    reap_remaining_children_until(Instant::now() + Duration::from_secs(1));
    let mut status: libc::c_int = 0;
    let rc = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
    assert_eq!(rc, -1);
    assert_eq!(
        io::Error::last_os_error().raw_os_error(),
        Some(libc::ECHILD)
    );
    let _ = child.try_wait();

    // Active in-flight blocking cleanup prevents concurrent fallback cleanup_ns invocation.
    let dir1 = tempfile::tempdir().unwrap().keep();
    let ipc1 = ActiveIpc::new(dir1.clone(), "pfx1_".into());
    let guard = CleanupInFlightGuard::enter(ipc1.cleanup_in_flight.clone());
    let rt1 = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut called1 = false;
    let in_flight1 = finish_parent_process(
        rt1,
        EmergencyCleanup {
            unreaped_pids: Vec::new(),
            active_ipc: Some(ipc1),
        },
        |_, _| {
            called1 = true;
            Ok(())
        },
    );
    assert!(in_flight1);
    assert!(!called1);
    assert!(dir1.exists());
    drop(guard);
    let _ = std::fs::remove_dir_all(&dir1);

    // Once guard drops (cleanup_in_flight == false), fallback cleanup_ns runs and removes dir.
    let dir2 = tempfile::tempdir().unwrap().keep();
    let ipc2 = ActiveIpc::new(dir2.clone(), "pfx2_".into());
    let rt2 = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let mut called2 = false;
    let in_flight2 = finish_parent_process(
        rt2,
        EmergencyCleanup {
            unreaped_pids: Vec::new(),
            active_ipc: Some(ipc2),
        },
        |dir, _| {
            called2 = true;
            remove_dir_all_ignore_not_found(dir)
        },
    );
    assert!(!in_flight2);
    assert!(called2);
    assert!(!dir2.exists());
}

#[test]
fn parent_lifeline_rejects_stdio_fds() {
    for fd in [-1, 0, 1, 2] {
        let err = spawn_parent_lifeline_watcher(fd, Duration::from_millis(50)).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }
    let f = tempfile::tempfile().unwrap();
    let _ = f.as_raw_fd();
}

#[test]
fn emergency_kill_and_reap_pids_kills_and_reaps_own_pgroup_child() {
    let mut child = std::process::Command::new("/bin/sleep")
        .arg("30")
        .spawn()
        .expect("spawn sleep");
    let pid = child.id();

    emergency_kill_and_reap_pids(&[pid, std::process::id()], Duration::from_secs(1));

    let mut status: libc::c_int = 0;
    let rc = unsafe { libc::waitpid(pid as libc::pid_t, &mut status, libc::WNOHANG) };
    assert_eq!(rc, -1);
    assert_eq!(
        io::Error::last_os_error().raw_os_error(),
        Some(libc::ECHILD)
    );
    let _ = child.try_wait();
}

#[test]
fn remove_dir_all_ignore_not_found_succeeds_for_missing_and_existing_dirs() {
    let dir = tempfile::tempdir().unwrap().keep();
    std::fs::write(dir.join("file.txt"), b"ok").unwrap();
    remove_dir_all_ignore_not_found(&dir).expect("existing dir removed");
    assert!(!dir.exists());
    remove_dir_all_ignore_not_found(&dir).expect("missing dir ignored");
}

#[tokio::test(flavor = "current_thread")]
async fn finish_parent_shutdown_skips_close_when_driver_done_and_drains_superlink() {
    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (a, b) = tokio::io::duplex(1024);
            let (a_rd, a_wr) = tokio::io::split(a);
            let (link, tasks) = SuperLink::spawn_io(a_rd, a_wr, 1024);

            let close_polled = Rc::new(Cell::new(false));
            let close_polled_flag = close_polled.clone();
            let close_fut = async move {
                close_polled_flag.set(true);
                Err::<(), &'static str>("Supervisor API queue is full or stopped")
            };

            let mut driver_task = tokio::task::spawn_local(async {});
            let _ = (&mut driver_task).await;

            let mut shutdown_err_called = false;
            let (outcome, join_err) = finish_parent_shutdown(
                "test-node",
                close_fut,
                true,
                &mut driver_task,
                &link,
                Some(tasks),
                |_| shutdown_err_called = true,
            )
            .await;

            assert!(matches!(outcome, CloseOutcome::Ok));
            assert!(join_err.is_none());
            assert!(!close_polled.get());
            assert!(!shutdown_err_called);
            assert!(link.is_closed());
            drop(b);
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_prev_active_ipc_clears_slot_on_ok() {
    let dir = PathBuf::from("/tmp/mxt-test-prev-ok");
    let ipc = ActiveIpc::new(dir, "mxtd1_ok_".to_owned());
    let flag = ipc.cleanup_in_flight.clone();
    let slot: ActiveIpcSlot = Rc::new(RefCell::new(Some(ipc)));

    let res = cleanup_prev_active_ipc(&slot, move |d, p| {
        assert_eq!(d, Path::new("/tmp/mxt-test-prev-ok"));
        assert_eq!(p, "mxtd1_ok_");
        Ok(())
    })
    .await;

    assert!(res.is_ok());
    assert!(slot.borrow().is_none());
    assert!(!flag.load(Ordering::Acquire));
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_prev_active_ipc_preserves_slot_on_err_until_retry_succeeds() {
    let dir = PathBuf::from("/tmp/mxt-test-prev-retry");
    let ipc = ActiveIpc::new(dir, "mxtd1_retry_".to_owned());
    let flag = ipc.cleanup_in_flight.clone();
    let slot: ActiveIpcSlot = Rc::new(RefCell::new(Some(ipc)));

    let first = cleanup_prev_active_ipc(&slot, |_, _| Err(io::Error::other("transient"))).await;
    assert!(first.is_err());
    assert!(slot.borrow().is_some());
    assert!(!flag.load(Ordering::Acquire));

    let second = cleanup_prev_active_ipc(&slot, |_, _| Ok(())).await;
    assert!(second.is_ok());
    assert!(slot.borrow().is_none());
    assert!(!flag.load(Ordering::Acquire));
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_prev_active_ipc_errs_without_invoking_when_in_flight() {
    let dir = PathBuf::from("/tmp/mxt-test-prev-inflight");
    let ipc = ActiveIpc::new(dir, "mxtd1_busy_".to_owned());
    ipc.cleanup_in_flight.store(true, Ordering::Release);
    let slot: ActiveIpcSlot = Rc::new(RefCell::new(Some(ipc)));
    let calls = Arc::new(AtomicUsize::new(0));
    let calls_cb = calls.clone();

    let res = cleanup_prev_active_ipc(&slot, move |_, _| {
        calls_cb.fetch_add(1, Ordering::SeqCst);
        Ok(())
    })
    .await;

    assert!(res.is_err());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert!(slot.borrow().is_some());
}

#[tokio::test(flavor = "current_thread")]
async fn cleanup_failed_attempt_ipc_preserves_on_err_and_clears_on_ok() {
    let dir = PathBuf::from("/tmp/mxt-test-attempt");
    let attempt = ActiveIpc::new(dir, "mxtd1_attempt_".to_owned());
    let flag = attempt.cleanup_in_flight.clone();
    let slot: ActiveIpcSlot = Rc::new(RefCell::new(Some(attempt.clone())));

    let fail_res =
        cleanup_failed_attempt_ipc(&slot, &attempt, |_, _| Err(io::Error::other("busy"))).await;
    assert!(fail_res.is_err());
    assert!(slot.borrow().is_some());
    assert!(!flag.load(Ordering::Acquire));

    let ok_res = cleanup_failed_attempt_ipc(&slot, &attempt, |_, _| Ok(())).await;
    assert!(ok_res.is_ok());
    assert!(slot.borrow().is_none());
    assert!(!flag.load(Ordering::Acquire));
}
