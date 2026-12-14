use bytes::Bytes;
use futures_util::FutureExt;
use monsterft::{
    Value,
    apply::{Apply, apply_sync},
    engine::Retention,
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{COMPONENTS, Received, SendFrame},
    net::{
        ipc::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace},
        lifeline::{LifetimePipe, ParentLifetime},
    },
    proc::{Options as ProcOptions, Proc},
    protocol::{Outcome, State},
    rusqlite::{Connection, params},
    storage::ProcRole,
    supervisor::{ChildSpec, Children, Setup, Supervisor, SupervisorOptions},
};
use monsterxt_demo_cluster::{
    autopilot::command_crc32,
    node_runtime::{
        self, ActiveIpc, ActiveIpcSlot, CleanupInFlightGuard, CloseOutcome, EmergencyCleanup,
        NODES, ParentArgs, WorkerFaultController, create_attempt_ipc_dir, disconnect_error_message,
        endpoints, fatal_exit_code, finish_parent_process, finish_parent_shutdown,
        finish_worker_owner, forward_ipc_to_worker, laptop_timeouts_enabled, parse_parent_args,
        prepare_parent_process, record_attempt_is_crash_loop, run_health_loop,
    },
    protocol::{FaultInject, FtToSim, PollFtReply, SimToFt},
    superlink::{SuperLink, SuperLinkTasks},
};
use serde::{Deserialize, Serialize};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    env,
    ffi::OsString,
    io,
    os::fd::RawFd,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    process::ExitCode,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::{
    signal::unix::{SignalKind, signal},
    sync::{Notify, mpsc, oneshot},
    task::LocalSet,
};

fn io_error(err: io::Error) -> Error {
    Error::new(Code::SupervisorError, err.to_string())
}

fn data_dir_lock_path(data_dir: &Path) -> PathBuf {
    let mut os = data_dir.as_os_str().to_os_string();
    os.push(".lock");
    PathBuf::from(os)
}

async fn wait_ipc_ready(ipc: &mut IpcEndpoint, parent: &ParentLifetime) -> Result<()> {
    tokio::select! {
        res = ipc.ready() => Ok(res?),
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

fn error(message: impl Into<String>) -> Error {
    Error::new(Code::SupervisorError, message)
}

fn send_error(err: std::io::Error) -> Error {
    Error::new(Code::SendError, err.to_string())
}

fn join_error(err: tokio::task::JoinError) -> Error {
    Error::new(Code::SupervisorError, err.to_string())
}

fn proc_options() -> ProcOptions {
    let mut opts = ProcOptions::default();
    if laptop_timeouts_enabled() {
        opts.protocol.election_timeout = 600;
        opts.protocol.append_timeout = 1_200;
        opts.local_timeout = Duration::from_secs(1);
    } else {
        opts.protocol.election_timeout = 350;
        opts.protocol.append_timeout = 1_000;
        opts.local_timeout = Duration::from_secs(1);
    }
    opts.protocol.keep = Some(Retention {
        target: 2_000,
        trigger: 2_500,
    });
    opts.protocol.repair.pages = 64;
    opts.protocol.repair.timeout = 30_000;
    opts
}

fn gate_options() -> GateOptions {
    GateOptions {
        local_timeout: Duration::from_secs(1),
        apply_timeout: Some(Duration::from_secs(2)),
        ..Default::default()
    }
}

fn supervisor_options() -> SupervisorOptions {
    let mut opts = SupervisorOptions {
        restart_delay: Duration::from_millis(100),
        ..SupervisorOptions::default()
    };
    if laptop_timeouts_enabled() {
        opts.startup_timeout = opts.startup_timeout.max(Duration::from_secs(5));
    }
    opts
}

struct ChildArgs {
    role: String,
    id: String,
    data_dir: PathBuf,
    namespace: IpcNamespace,
    parent_fd: RawFd,
}

impl ChildArgs {
    fn parse(args: &[String]) -> Result<Self> {
        if args.len() != 6 || !NODES.contains(&args[1].as_str()) {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "expected <role> <id> <data_dir> <ipc_dir> <ipc_prefix> <parent_fd>",
            ));
        }
        Ok(Self {
            role: args[0].clone(),
            id: args[1].clone(),
            data_dir: PathBuf::from(&args[2]),
            namespace: IpcNamespace {
                directory: PathBuf::from(&args[3]),
                prefix: args[4].clone(),
            },
            parent_fd: args[5]
                .parse()
                .map_err(|_| Error::new(Code::ArgumentIllegal, "invalid parent fd"))?,
        })
    }
}

fn child_endpoint(args: &ChildArgs, role: &str) -> Result<IpcEndpoint> {
    let (to_child, to_gate) = endpoints(role);
    // SAFETY: Parent maps inherited IPC descriptors starting at 4 (lifeline pipe is 3).
    Ok(unsafe {
        IpcEndpoint::from_inherited(
            &to_child,
            &to_gate,
            IpcOptions {
                namespace: Some(args.namespace.clone()),
                ..IpcOptions::default()
            },
            4,
        )
    }?)
}

fn parent_lifetime(args: &ChildArgs) -> Result<ParentLifetime> {
    // SAFETY: Parent maps lifeline pipe read end to args.parent_fd.
    Ok(unsafe { ParentLifetime::from_inherited(args.parent_fd) }?)
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum DbResult {
    Maneuver {
        mission_seq: u64,
        mode: u32,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
        crc32: u32,
    },
    Stats {
        missions: i64,
        black_box_rows: i64,
        faults: i64,
    },
}

fn apply_sql(db: &Connection, command: Option<&[u8]>) -> Result<Value> {
    if command.is_none() {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS mission_state (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 mission_seq INTEGER NOT NULL,
                 mode INTEGER NOT NULL,
                 target_alt_ft REAL NOT NULL,
                 target_ias_kt REAL NOT NULL,
                 param_deg REAL NOT NULL
             );
             INSERT OR IGNORE INTO mission_state VALUES (1, 0, 0, 9000.0, 350.0, 15.0);
             CREATE TABLE IF NOT EXISTS black_box_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 xt_run TEXT NOT NULL,
                 xt_seq INTEGER NOT NULL,
                 mode TEXT NOT NULL,
                 alt_ft REAL NOT NULL,
                 ias_kt REAL NOT NULL,
                 roll_deg REAL NOT NULL,
                 pitch_deg REAL NOT NULL,
                 imu_count INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS fault_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 cluster TEXT NOT NULL,
                 node TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 detail TEXT NOT NULL
             );",
        )?;
        return Ok(Value::Nil);
    }

    let raw = command.unwrap();
    let msg: SimToFt = serde_json::from_slice(raw)
        .map_err(|e| Error::new(Code::ApplyError, format!("bad ft command JSON: {e}")))?;

    let reply = match msg {
        SimToFt::IssueManeuver {
            mode,
            target_alt_ft,
            target_ias_kt,
            param_deg,
            min_mission_seq,
        } => {
            let min_seq = min_mission_seq.min(i64::MAX as u64) as i64;
            db.execute(
                "UPDATE mission_state
                 SET mission_seq = MAX(mission_seq + 1, ?5),
                     mode = ?1,
                     target_alt_ft = ?2,
                     target_ias_kt = ?3,
                     param_deg = ?4
                 WHERE id = 1",
                params![
                    mode as i64,
                    target_alt_ft as f64,
                    target_ias_kt as f64,
                    param_deg as f64,
                    min_seq
                ],
            )?;
            let mission_seq: i64 = db.query_row(
                "SELECT mission_seq FROM mission_state WHERE id = 1",
                [],
                |row| row.get(0),
            )?;
            let crc32 = command_crc32(
                mode,
                mission_seq as u64,
                target_alt_ft,
                target_ias_kt,
                param_deg,
            );
            DbResult::Maneuver {
                mission_seq: mission_seq as u64,
                mode,
                target_alt_ft,
                target_ias_kt,
                param_deg,
                crc32,
            }
        }
        SimToFt::RecordBlackBox {
            xt_run,
            xt_seq,
            mode,
            alt_ft,
            ias_kt,
            roll_deg,
            pitch_deg,
            imu_count,
        } => {
            db.execute(
                "INSERT INTO black_box_log (xt_run, xt_seq, mode, alt_ft, ias_kt, roll_deg, pitch_deg, imu_count)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    xt_run,
                    xt_seq,
                    mode,
                    alt_ft as f64,
                    ias_kt as f64,
                    roll_deg as f64,
                    pitch_deg as f64,
                    imu_count as i64
                ],
            )?;
            let row_id = db.last_insert_rowid();
            if row_id > 2_000 {
                db.execute(
                    "DELETE FROM black_box_log WHERE id <= ?1",
                    params![row_id - 2_000],
                )?;
            }
            query_stats(db)?
        }
        SimToFt::RecordFault {
            cluster,
            node,
            kind,
            detail,
        } => {
            db.execute(
                "INSERT INTO fault_log (cluster, node, kind, detail) VALUES (?1, ?2, ?3, ?4)",
                params![cluster, node, kind, detail],
            )?;
            let row_id = db.last_insert_rowid();
            if row_id > 2_000 {
                db.execute(
                    "DELETE FROM fault_log WHERE id <= ?1",
                    params![row_id - 2_000],
                )?;
            }
            query_stats(db)?
        }
    };

    let json =
        serde_json::to_string(&reply).map_err(|e| Error::new(Code::ApplyError, e.to_string()))?;
    Ok(Value::from(json))
}

fn query_stats(db: &Connection) -> Result<DbResult> {
    let missions: i64 = db.query_row(
        "SELECT mission_seq FROM mission_state WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    let black_box_rows: i64 =
        db.query_row("SELECT COUNT(*) FROM black_box_log", [], |r| r.get(0))?;
    let faults: i64 = db.query_row("SELECT COUNT(*) FROM fault_log", [], |r| r.get(0))?;
    Ok(DbResult::Stats {
        missions,
        black_box_rows,
        faults,
    })
}

async fn run_proc_child(args: ChildArgs, role: ProcRole) -> Result<()> {
    let parent = parent_lifetime(&args)?;
    node_runtime::install_sigusr1(role == ProcRole::A);

    let mut ipc = child_endpoint(&args, &args.role)?;
    let sender = ipc.sender();
    let corrupt_id = args.id.clone();
    let corrupt_role = args.role.clone();
    let local_send: SendFrame = Box::new(move |_, mut frame| {
        if role == ProcRole::A && node_runtime::take_corrupt_next() && !frame.is_empty() {
            eprintln!(
                "[ft-{corrupt_id}/{corrupt_role}] LOCAL FAULT: flipping bit in reply frame to Gate!"
            );
            let mut mutated = frame.to_vec();
            let idx = mutated.len() - 1;
            mutated[idx] ^= 0x01;
            frame = Bytes::from(mutated);
        }
        sender.send(frame).map_err(send_error)
    });

    let nodes = NODES.iter().map(|id| (*id).to_owned()).collect();
    let proc = Proc::new(
        role,
        &args.id,
        nodes,
        local_send,
        args.data_dir,
        proc_options(),
    )?;

    let id = args.id.clone();
    let role_name = args.role.clone();
    proc.diagnostics.on_error(move |err| {
        eprintln!("[ft-{id}/{role_name}] {err}");
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let draining = Rc::new(Cell::new(false));
    let log_prefix = format!("ft-{}/{}", args.id, args.role);
    let owner_role = args.role.clone();
    let owner_draining = draining.clone();
    let owner = async move {
        let res = proc.run(receiver).await;
        // Briefly allow Gate to read any final RepairStartup / error reply over IPC before exit.
        let exit_err = finish_worker_owner(
            &log_prefix,
            &owner_draining,
            Duration::from_millis(200),
            res,
            || error(format!("{owner_role} stopped unexpectedly")),
        )
        .await;
        Err::<(), Error>(exit_err)
    };
    let network = forward_ipc_to_worker(
        &draining,
        async || Ok(ipc.recv().await?),
        |frame| {
            incoming
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))
        },
    );
    tokio::select! {
        biased;
        res = owner => res,
        res = network => res,
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

async fn run_apply_child(args: ChildArgs) -> Result<()> {
    let parent = parent_lifetime(&args)?;
    node_runtime::install_sigusr1(false);

    let mut ipc = child_endpoint(&args, "apply")?;
    let sender = ipc.sender();
    let local_send: SendFrame = Box::new(move |_, frame| sender.send(frame).map_err(send_error));

    let cb = apply_sync(|db, command, _| apply_sql(db, command));
    let apply = Apply::new(&args.id, args.data_dir, cb)?;

    let id = args.id.clone();
    apply.diagnostics().on_error(move |err| {
        eprintln!("[ft-{id}/apply] {err}");
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let draining = Rc::new(Cell::new(false));
    let log_prefix = format!("ft-{}/apply", args.id);
    let owner_draining = draining.clone();
    let owner = async move {
        let res = apply.run(receiver, local_send).await;
        // Briefly allow Gate to read any final error/repair reply over IPC before exit.
        let exit_err = finish_worker_owner(
            &log_prefix,
            &owner_draining,
            Duration::from_millis(200),
            res,
            || error("apply stopped unexpectedly"),
        )
        .await;
        Err::<(), Error>(exit_err)
    };
    let network = forward_ipc_to_worker(
        &draining,
        async || Ok(ipc.recv().await?),
        |frame| {
            incoming
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))
        },
    );
    tokio::select! {
        biased;
        res = owner => res,
        res = network => res,
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

#[derive(Clone)]
struct AttemptHandles {
    active_ipc: ActiveIpcSlot,
    active_gate: Rc<RefCell<Option<Gate>>>,
    active_listeners: Rc<RefCell<Vec<monsterft::gate::ListenerId>>>,
    fault_ctrl: WorkerFaultController,
    last_stop_at: Rc<Cell<Option<Instant>>>,
    attempt_starts: Rc<RefCell<VecDeque<Instant>>>,
    crash_loop: Rc<Cell<bool>>,
    health_notify: Rc<Notify>,
}

fn cleanup_ft_namespace_dir(dir: &Path, prefix: &str) {
    let ns = IpcNamespace {
        directory: dir.to_owned(),
        prefix: prefix.to_owned(),
    };
    let _ = cleanup_namespace(&ns);
    let _ = std::fs::remove_dir_all(dir);
}

async fn setup_attempt(
    id: String,
    data_dir: PathBuf,
    super_link: SuperLink,
    handles: AttemptHandles,
) -> Result<Setup> {
    let AttemptHandles {
        active_ipc,
        active_gate,
        active_listeners,
        fault_ctrl,
        last_stop_at,
        attempt_starts,
        crash_loop,
        health_notify,
    } = handles;
    let setup_t0 = Instant::now();
    if record_attempt_is_crash_loop(&mut attempt_starts.borrow_mut(), setup_t0) {
        let detail =
            "hot crash-restart loop (>=6 attempts in 10s) — exiting for super-node backoff"
                .to_string();
        eprintln!("[ft-{id}/supervisor] {detail}");
        super_link.send_out_priority(&FtToSim::Fault {
            from: id,
            kind: "ft_supervisor_fatal".into(),
            detail,
        });
        crash_loop.set(true);
        health_notify.notify_one();
        return Err(error("hot crash-restart loop"));
    }
    if let Some(prev) = active_ipc.borrow_mut().take()
        && !prev
            .cleanup_in_flight
            .load(std::sync::atomic::Ordering::Acquire)
    {
        let guard = CleanupInFlightGuard::enter(prev.cleanup_in_flight);
        let _ = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            cleanup_ft_namespace_dir(&prev.dir, &prev.prefix);
        })
        .await;
    }

    let (dir_path, shm_prefix) = create_attempt_ipc_dir("mft-demo", "mftd", &id)?;
    let namespace = IpcNamespace {
        directory: dir_path.clone(),
        prefix: shm_prefix.clone(),
    };
    let attempt_ipc = ActiveIpc::new(dir_path.clone(), shm_prefix.clone());
    let attempt_cleanup_flag = attempt_ipc.cleanup_in_flight.clone();
    *active_ipc.borrow_mut() = Some(attempt_ipc);
    fault_ctrl.on_workers_reaped();

    let construction = (|| -> Result<_> {
        let mut endpoints_list = Vec::new();
        let mut senders = BTreeMap::new();
        let mut child_descriptors = BTreeMap::new();

        for role in COMPONENTS {
            let (outgoing, incoming) = endpoints(role);
            let (endpoint, descriptors) = IpcEndpoint::parent(
                &outgoing,
                &incoming,
                IpcOptions {
                    namespace: Some(namespace.clone()),
                    ..IpcOptions::default()
                },
            )?;
            child_descriptors.insert(role, descriptors);
            senders.insert(role.to_owned(), endpoint.sender());
            endpoints_list.push((role, endpoint));
        }

        let lifetime = LifetimePipe::new()?;
        let self_exe = env::current_exe()?;
        let mut children = Vec::new();
        for role in COMPONENTS {
            let child_args = vec![
                OsString::from(&id),
                data_dir.as_os_str().to_owned(),
                namespace.directory.as_os_str().to_owned(),
                OsString::from(&namespace.prefix),
                OsString::from("3"),
            ];
            let mut child = ChildSpec::new(&self_exe)
                .args(child_args)
                .fd_mapping(lifetime.child_reader()?, 3);
            for (index, fd) in child_descriptors
                .remove(role)
                .unwrap()
                .into_iter()
                .enumerate()
            {
                child = child.fd_mapping(fd, 4 + index as i32);
            }
            children.push(child);
        }
        let children: [ChildSpec; 4] = children
            .try_into()
            .map_err(|_| error("expected 4 child specs"))?;

        let peer_link = super_link.clone();
        let send: SendFrame =
            Box::new(move |to, frame| peer_link.send_peer(to, frame).map_err(send_error));

        let local = senders.clone();
        let local_send: SendFrame = Box::new(move |to, frame| {
            let s = local
                .get(to)
                .ok_or_else(|| Error::new(Code::SendError, "unknown local destination"))?;
            s.send(frame).map_err(send_error)
        });
        let nodes = NODES.iter().map(|n| (*n).to_owned()).collect();
        let (gate, driver) = Gate::new(&id, nodes, send, local_send, gate_options())?;
        let diag_id = id.clone();
        gate.on_error(move |err| eprintln!("[ft-{diag_id}/gate] {err}"));

        Ok((endpoints_list, senders, lifetime, children, gate, driver))
    })();

    let (endpoints_list, senders, lifetime, children, gate, driver) = match construction {
        Ok(res) => res,
        Err(failure) => {
            let guard = CleanupInFlightGuard::enter(attempt_cleanup_flag);
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                cleanup_ft_namespace_dir(&dir_path, &shm_prefix);
            })
            .await;
            *active_ipc.borrow_mut() = None;
            return Err(failure);
        }
    };

    let stopping = Rc::new(Cell::new(false));
    let (failed, mut failure) = mpsc::unbounded_channel::<Error>();
    let mut readiness = Vec::new();
    let mut pumps = Vec::new();

    for (role, mut endpoint) in endpoints_list {
        let (ready, wait) = oneshot::channel();
        readiness.push(wait);
        let gate = gate.clone();
        let id = id.clone();
        let failed = failed.clone();
        let stopping = stopping.clone();
        pumps.push(tokio::task::spawn_local(async move {
            if let Err(err) = endpoint.ready().await {
                let err = send_error(err);
                let _ = ready.send(Err(err.clone()));
                if !stopping.get() {
                    eprintln!("[ft-{id}/{role}/ipc] {err}");
                    let _ = failed.send(err);
                }
                return;
            }
            let _ = ready.send(Ok(()));
            loop {
                match endpoint.recv().await {
                    Ok(frame) => {
                        if let Err(err) = gate.on_receive(frame, Some(role)) {
                            if !stopping.get() {
                                let _ = failed.send(err);
                            }
                            break;
                        }
                    }
                    Err(err) => {
                        if !stopping.get() {
                            let _ = failed.send(send_error(err));
                        }
                        break;
                    }
                }
            }
        }));
    }

    let net_gate = gate.clone();
    let net_stopping = stopping.clone();
    super_link.set_peer_handler(move |frame| {
        if !net_stopping.get() {
            let _ = net_gate.on_receive(frame, None);
        }
    });

    let driver_failed = failed.clone();
    let driver_id = id.clone();
    let driver_task = tokio::task::spawn_local(async move {
        if let Err(panic) = AssertUnwindSafe(driver.run()).catch_unwind().await {
            let msg = panic
                .downcast_ref::<&str>()
                .copied()
                .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
                .unwrap_or("Gate driver panicked");
            let err = error(format!("Gate owner panicked: {msg}"));
            eprintln!("[ft-{driver_id}/gate] {err}");
            let _ = driver_failed.send(err);
        }
    });

    drop(failed);

    let stop_link = super_link.clone();
    let stop_mark = last_stop_at.clone();
    let stop_gate = active_gate.clone();
    let stop_listeners = active_listeners.clone();
    let stop_faults = fault_ctrl.clone();
    let ready_faults = fault_ctrl.clone();
    let cleanup_faults = fault_ctrl;
    let cleanup_ipc = active_ipc;
    let cleanup_id = id.clone();
    let cleanup_link = super_link.clone();
    let setup = Setup::new(gate, children)
        .ready(move |children: Children| {
            // Execute synchronously when Supervisor constructs the ready future (immediately after
            // spawning workers, before the future is polled) so emergency shutdown always tracks them.
            let workers: BTreeMap<String, u32> = children
                .iter()
                .map(|(role, child)| (role.as_str().to_owned(), child.id()))
                .collect();
            ready_faults.set_attempt_workers(workers);
            async move {
                for wait in readiness {
                    wait.await
                        .map_err(|_| error("ipc readiness channel closed"))??;
                }
                Ok(())
            }
        })
        .failed(async move {
            let err = failure
                .recv()
                .await
                .unwrap_or_else(|| error("transport tasks ended"));
            Err(err)
        })
        .stop(move || {
            stop_mark.set(Some(Instant::now()));
            stopping.set(true);
            // Thaw frozen worker and block new fault injections, while preserving unreaped_pids
            // until Supervisor finishes reaping all workers and enters `.cleanup()`.
            stop_faults.on_stop();
            if let Some(g) = stop_gate.borrow_mut().take() {
                for lid in stop_listeners.borrow_mut().drain(..) {
                    let _ = g.off(lid);
                }
            } else {
                stop_listeners.borrow_mut().clear();
            }
            stop_link.clear_peer_handler();
            for sender in senders.values() {
                sender.stop();
            }
            Ok(())
        })
        .cleanup(move || async move {
            // Supervisor enters `.cleanup()` only after all worker processes exited and were reaped.
            cleanup_faults.on_workers_reaped();
            let cleanup_t0 = Instant::now();
            let mut fail = None;
            for p in pumps {
                if let Err(err) = p.await {
                    fail.get_or_insert_with(|| join_error(err));
                }
            }
            driver_task.abort();
            if let Err(err) = driver_task.await
                && !err.is_cancelled()
            {
                fail.get_or_insert_with(|| join_error(err));
            }
            drop(lifetime);
            let drain_ms = cleanup_t0.elapsed().as_millis();
            let ns_t0 = Instant::now();
            let ns_for_cleanup = namespace.clone();
            let dir_for_cleanup = dir_path.clone();
            let guard = CleanupInFlightGuard::enter(attempt_cleanup_flag);
            let ns_res = match tokio::task::spawn_blocking(move || -> io::Result<()> {
                let _guard = guard;
                cleanup_namespace(&ns_for_cleanup)?;
                std::fs::remove_dir_all(&dir_for_cleanup)?;
                Ok(())
            })
            .await
            {
                Ok(res) => res,
                Err(err) => Err(io::Error::other(format!(
                    "cleanup_namespace task failed: {err}"
                ))),
            };
            if let Err(err) = ns_res {
                fail.get_or_insert_with(|| Error::from(err));
            } else {
                // Only clear active_ipc once both namespace SHM and directory removal succeeded.
                *cleanup_ipc.borrow_mut() = None;
            }
            let ns_ms = ns_t0.elapsed().as_millis();
            let total_ms = cleanup_t0.elapsed().as_millis();
            if total_ms >= 500 || ns_ms >= 250 {
                let detail = format!("cleanup={total_ms}ms (drain={drain_ms}ms ns={ns_ms}ms)");
                eprintln!("[ft-{cleanup_id}/timing] {detail}");
                cleanup_link.send_out(&FtToSim::Fault {
                    from: cleanup_id,
                    kind: "ft_slow_restart".into(),
                    detail,
                });
            }
            fail.map_or(Ok(()), Err)
        });

    let setup_ms = setup_t0.elapsed().as_millis();
    if setup_ms >= 500 {
        let detail = format!("setup_attempt={setup_ms}ms");
        eprintln!("[ft-{id}/timing] {detail}");
        super_link.send_out(&FtToSim::Fault {
            from: id,
            kind: "ft_slow_restart".into(),
            detail,
        });
    }

    Ok(setup)
}

fn state_str(s: &State) -> &'static str {
    match s {
        State::Follower => "follower",
        State::Candidate => "candidate",
        State::Leader => "leader",
    }
}

#[allow(clippy::too_many_arguments)]
async fn finalize_parent_shutdown(
    id: &str,
    supervisor: &Supervisor,
    open_lid: monsterft::supervisor::ListenerId,
    err_lid: monsterft::supervisor::ListenerId,
    active_gate: &Rc<RefCell<Option<Gate>>>,
    active_listeners: &Rc<RefCell<Vec<monsterft::gate::ListenerId>>>,
    active_ipc: &ActiveIpcSlot,
    fault_ctrl: &WorkerFaultController,
    super_link: &SuperLink,
    super_tasks: Option<SuperLinkTasks>,
    crash_loop: bool,
    fatal_fault_sent: &Rc<Cell<bool>>,
    driver_done: bool,
    driver_task: &mut tokio::task::JoinHandle<()>,
    mut driver_join_err: Option<Error>,
    task_exited_err: Option<Error>,
) -> (Result<()>, u8, EmergencyCleanup) {
    node_runtime::arm_shutdown_deadline(node_runtime::PARENT_HARD_SHUTDOWN_DEADLINE);
    if !crash_loop && !fatal_fault_sent.get() {
        let fatal_detail = if let Some(ref err) = driver_join_err {
            Some(format!("driver_task failed: {err}"))
        } else if driver_done {
            Some("supervisor driver exited unexpectedly".to_owned())
        } else {
            task_exited_err.as_ref().map(|err| err.to_string())
        };
        if let Some(detail) = fatal_detail {
            fatal_fault_sent.set(true);
            super_link.send_out_priority(&FtToSim::Fault {
                from: id.to_owned(),
                kind: "ft_supervisor_fatal".into(),
                detail,
            });
        }
    }
    let log_prefix = format!("ft-{id}");
    let (close_outcome, shutdown_driver_err) = finish_parent_shutdown(
        &log_prefix,
        supervisor.close(false),
        driver_done,
        driver_task,
        super_link,
        super_tasks,
        |detail| {
            super_link.send_out_priority(&FtToSim::Fault {
                from: id.to_owned(),
                kind: "ft_supervisor_fatal".into(),
                detail: detail.to_owned(),
            });
        },
    )
    .await;
    supervisor.off(open_lid);
    supervisor.off(err_lid);
    if let Some(g) = active_gate.borrow_mut().take() {
        for lid in active_listeners.borrow_mut().drain(..) {
            let _ = g.off(lid);
        }
    }
    if let Some(err) = shutdown_driver_err {
        driver_join_err.get_or_insert_with(|| join_error(err));
    }
    let closed = match &close_outcome {
        CloseOutcome::Ok => Ok(()),
        CloseOutcome::Err(err) => Err(err.clone()),
        CloseOutcome::TimedOut => Err(error("supervisor.close(false) timed out")),
    };
    let cleanup = EmergencyCleanup {
        unreaped_pids: fault_ctrl.take_unreaped_pids(),
        active_ipc: active_ipc.borrow_mut().take(),
    };
    let final_res = if let Some(err) = driver_join_err.or(task_exited_err) {
        Err(err)
    } else if driver_done && closed.is_ok() {
        Err(error("supervisor exited unexpectedly"))
    } else {
        closed
    };
    let exit_code = if final_res.is_ok() {
        0
    } else {
        fatal_exit_code(crash_loop, super_link.disconnect_reason(), &close_outcome)
    };
    (final_res, exit_code, cleanup)
}

async fn run_parent(args: ParentArgs) -> (Result<()>, u8, EmergencyCleanup) {
    let id = args.id;
    let data_dir = args.extra_path;

    let (super_link, super_tasks) = match SuperLink::from_fd(args.super_fd) {
        Ok(pair) => pair,
        Err(err) => return (Err(io_error(err)), 1, EmergencyCleanup::default()),
    };
    let mut super_tasks = Some(super_tasks);

    let active_ipc: ActiveIpcSlot = Rc::new(RefCell::new(None));
    let active_gate: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
    let active_listeners: Rc<RefCell<Vec<monsterft::gate::ListenerId>>> =
        Rc::new(RefCell::new(Vec::new()));
    let fault_ctrl = WorkerFaultController::default();
    let last_stop_at: Rc<Cell<Option<Instant>>> = Rc::new(Cell::new(None));
    let attempt_starts: Rc<RefCell<VecDeque<Instant>>> = Rc::new(RefCell::new(VecDeque::new()));
    let crash_loop: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let health_notify = Rc::new(Notify::new());

    let fault_handler_ctrl = fault_ctrl.clone();
    super_link.set_fault_handler(move |payload| {
        if let Ok(fault) = serde_json::from_slice::<FaultInject>(&payload) {
            fault_handler_ctrl.inject(fault, false);
        }
    });

    let handles = AttemptHandles {
        active_ipc: active_ipc.clone(),
        active_gate: active_gate.clone(),
        active_listeners: active_listeners.clone(),
        fault_ctrl: fault_ctrl.clone(),
        last_stop_at: last_stop_at.clone(),
        attempt_starts: attempt_starts.clone(),
        crash_loop: crash_loop.clone(),
        health_notify: health_notify.clone(),
    };
    let factory_id = id.clone();
    let factory_dir = data_dir.clone();
    let factory_link = super_link.clone();
    let factory_handles = handles.clone();

    let (supervisor, driver) = match Supervisor::new(
        move || {
            setup_attempt(
                factory_id.clone(),
                factory_dir.clone(),
                factory_link.clone(),
                factory_handles.clone(),
            )
        },
        supervisor_options(),
    ) {
        Ok(pair) => pair,
        Err(err) => {
            super_link.send_out_priority(&FtToSim::Fault {
                from: id.clone(),
                kind: "ft_supervisor_fatal".into(),
                detail: format!("Supervisor::new failed: {err}"),
            });
            if let Some(tasks) = super_tasks.take() {
                super_link
                    .shutdown_graceful(tasks, node_runtime::PARENT_LINK_DRAIN_TIMEOUT)
                    .await;
            }
            return (Err(err), 1, EmergencyCleanup::default());
        }
    };

    let fatal_fault_sent: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let diag_id = id.clone();
    let diag_link = super_link.clone();
    let diag_sup = supervisor.clone();
    let diag_notify = health_notify.clone();
    let diag_fatal_sent = fatal_fault_sent.clone();
    let err_lid = supervisor.on_error(move |err| {
        eprintln!("[ft-{diag_id}/supervisor] {err}");
        let is_fatal = diag_sup.is_stopped()
            || err.message.contains("panicked")
            || matches!(
                err.code,
                Some(Code::RepairNoQuorum | Code::RepairTimeout | Code::RepairFailed)
            );
        let detail = match err.code {
            Some(code) => format!("[{code:?}] {err}"),
            None => err.to_string(),
        };
        let msg = FtToSim::Fault {
            from: diag_id.clone(),
            kind: if is_fatal {
                "ft_supervisor_fatal".into()
            } else {
                "ft_supervisor_error".into()
            },
            detail,
        };
        if is_fatal {
            diag_link.send_out_priority(&msg);
        } else {
            diag_link.send_out(&msg);
        }
        if diag_sup.is_stopped() {
            diag_fatal_sent.set(true);
            diag_notify.notify_one();
        }
    });

    let open_gate_slot = active_gate.clone();
    let open_listeners = active_listeners.clone();
    let open_id = id.clone();
    let open_link = super_link.clone();
    let open_stop_at = last_stop_at.clone();
    let open_fatal_sent = fatal_fault_sent.clone();
    let open_lid = match supervisor.on_open(move |gate| {
        open_fatal_sent.set(false);
        if let Some(stopped_at) = open_stop_at.take() {
            let restart_ms = stopped_at.elapsed().as_millis();
            if restart_ms >= 1000 {
                let detail = format!("stop_to_open={restart_ms}ms");
                eprintln!("[ft-{open_id}/timing] {detail}");
                open_link.send_out(&FtToSim::Fault {
                    from: open_id.clone(),
                    kind: "ft_slow_restart".into(),
                    detail,
                });
            }
        }
        if let Some(prev_gate) = open_gate_slot.borrow_mut().replace(gate.clone()) {
            for lid in open_listeners.borrow_mut().drain(..) {
                let _ = prev_gate.off(lid);
            }
        }

        let mut lids = open_listeners.borrow_mut();
        lids.clear();

        let s = open_link.clone();
        let node = open_id.clone();
        if let Ok(lid) = gate.on(EventKind::Change, move |event| {
            if let GateEvent::Change(st) = event {
                s.send_out(&FtToSim::FtChange {
                    from: node.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader.clone(),
                    term: st.term,
                    seq: st.seq,
                    followers: st.followers.clone(),
                });
            }
        }) {
            lids.push(lid);
        }

        let s_sync = open_link.clone();
        let node_sync = open_id.clone();
        if let Ok(lid) = gate.on(EventKind::Sync, move |event| {
            if let GateEvent::Sync {
                cmd_seq,
                quorum: true,
                outcomes: Some(outcomes),
                ..
            } = event
            {
                for outcome in outcomes {
                    if let Outcome::Fulfilled(val) = outcome
                        && let Some(text) = val.as_str()
                        && let Ok(DbResult::Maneuver {
                            mission_seq,
                            mode,
                            target_alt_ft,
                            target_ias_kt,
                            param_deg,
                            crc32,
                        }) = serde_json::from_str::<DbResult>(text)
                    {
                        s_sync.send_out(&FtToSim::ManeuverCommitted {
                            from: node_sync.clone(),
                            ft_seq: *cmd_seq,
                            mission_seq,
                            mode,
                            target_alt_ft,
                            target_ias_kt,
                            param_deg,
                            crc32,
                        });
                    }
                }
            }
        }) {
            lids.push(lid);
        }
    }) {
        Ok(lid) => lid,
        Err(err) => {
            supervisor.off(err_lid);
            super_link.shutdown();
            return (Err(err), 1, EmergencyCleanup::default());
        }
    };

    let mut sigint = match signal(SignalKind::interrupt()) {
        Ok(s) => s,
        Err(err) => {
            supervisor.off(open_lid);
            supervisor.off(err_lid);
            super_link.shutdown();
            return (Err(io_error(err)), 1, EmergencyCleanup::default());
        }
    };
    let mut sigterm = match signal(SignalKind::terminate()) {
        Ok(s) => s,
        Err(err) => {
            supervisor.off(open_lid);
            supervisor.off(err_lid);
            super_link.shutdown();
            return (Err(io_error(err)), 1, EmergencyCleanup::default());
        }
    };
    let mut driver_task = tokio::task::spawn_local(driver.run());
    let health_sup = supervisor.clone();
    let health_gate = active_gate.clone();
    let health_link = super_link.clone();
    let health_id = format!("ft-{id}");
    let health_crash_loop = crash_loop.clone();
    let mut health_task = tokio::task::spawn_local(async move {
        run_health_loop(
            health_id,
            health_crash_loop,
            move || health_sup.is_stopped(),
            move || health_gate.borrow().as_ref().is_some_and(|g| g.is_open()),
            health_link,
            health_notify,
        )
        .await;
    });

    let mut open_done = false;
    let mut open_driver_done = false;
    let mut health_done = false;
    let mut open_driver_err: Option<Error> = None;
    {
        let open_fut = supervisor.open();
        tokio::pin!(open_fut);
        let super_closed_open = async { super_tasks.as_mut().unwrap().wait_disconnected().await };
        tokio::select! {
            biased;
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
            reason = super_closed_open => {
                if let Some(msg) = disconnect_error_message(reason) {
                    eprintln!("[ft-{id}] {msg} during open — exiting");
                    open_driver_err = Some(error(msg));
                } else {
                    eprintln!("[ft-{id}] SuperLink disconnected during open — shutting down cleanly");
                }
            }
            res = &mut open_fut => {
                match res {
                    Ok(()) => open_done = true,
                    Err(err) => open_driver_err = Some(err),
                }
            }
            res = &mut health_task => {
                health_done = true;
                open_driver_err = Some(match res {
                    Ok(()) => if crash_loop.get() {
                        error("hot crash-restart loop")
                    } else {
                        error("supervisor stopped during open")
                    },
                    Err(err) => join_error(err),
                });
            }
            res = &mut driver_task => {
                open_driver_done = true;
                if let Err(err) = res {
                    open_driver_err = Some(join_error(err));
                } else {
                    open_driver_err = Some(error("supervisor driver exited during open"));
                }
            }
        }
    }
    if !open_done {
        if !health_done {
            health_task.abort();
        }
        return finalize_parent_shutdown(
            &id,
            &supervisor,
            open_lid,
            err_lid,
            &active_gate,
            &active_listeners,
            &active_ipc,
            &fault_ctrl,
            &super_link,
            super_tasks.take(),
            crash_loop.get(),
            &fatal_fault_sent,
            open_driver_done,
            &mut driver_task,
            None,
            open_driver_err,
        )
        .await;
    }

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<Bytes>(64);
    let app_gate = active_gate.clone();
    let app_link = super_link.clone();
    let app_id = id.clone();
    let mut append_task = tokio::task::spawn_local(async move {
        while let Some(payload) = cmd_rx.recv().await {
            let Some(gate) = app_gate.borrow().clone() else {
                continue;
            };
            if !gate.is_open() || gate.status().state != State::Leader {
                continue;
            }
            match gate.append(payload).await {
                Ok((ft_seq, val)) => {
                    if let Some(text) = val.as_str()
                        && let Ok(parsed) = serde_json::from_str::<DbResult>(text)
                        && let DbResult::Stats {
                            missions,
                            black_box_rows,
                            faults,
                        } = parsed
                    {
                        app_link.send_out(&FtToSim::BlackBoxStats {
                            from: app_id.clone(),
                            ft_seq,
                            missions,
                            black_box_rows,
                            faults,
                        });
                    }
                }
                Err(err) if matches!(err.code, Some(Code::NotLeader | Code::NodeNotOpen)) => {}
                Err(err) => eprintln!("[ft-{app_id}/append] {err}"),
            }
        }
    });

    let poll_link = super_link.clone();
    let p_gate = active_gate.clone();
    let p_tx = cmd_tx;
    let p_id = id.clone();
    let mut poll_task = tokio::task::spawn_local(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(50));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let Some(gate) = p_gate.borrow().clone() else {
                continue;
            };
            if !gate.is_open() {
                continue;
            }
            let reply = match poll_link.poll::<PollFtReply>().await {
                Ok(reply) => reply,
                Err(err) if err.kind() == io::ErrorKind::InvalidData => {
                    eprintln!("[ft-{p_id}/poll] ignoring malformed poll reply: {err}");
                    continue;
                }
                Err(err) => {
                    if !poll_link.is_closed() {
                        eprintln!("[ft-{p_id}/poll] SuperLink poll exited: {err}");
                    }
                    break;
                }
            };
            if reply.cmds.is_empty() || gate.status().state != State::Leader {
                continue;
            }
            for cmd in reply.cmds {
                if let Ok(bytes) = serde_json::to_vec(&cmd) {
                    let _ = p_tx.try_send(Bytes::from(bytes));
                }
            }
        }
    });

    // Periodic leader status heartbeat (2s) so Director knows Ft cluster is healthy during pauses.
    let hb_gate = active_gate.clone();
    let hb_link = super_link.clone();
    let hb_id = id.clone();
    let mut heartbeat_task = tokio::task::spawn_local(async move {
        let mut ticker = tokio::time::interval(Duration::from_secs(2));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let Some(gate) = hb_gate.borrow().clone() else {
                continue;
            };
            if !gate.is_open() {
                continue;
            }
            let st = gate.status();
            if st.state == State::Leader {
                hb_link.send_out(&FtToSim::FtChange {
                    from: hb_id.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader,
                    term: st.term,
                    seq: st.seq,
                    followers: st.followers,
                });
            }
        }
    });

    let super_closed = async { super_tasks.as_mut().unwrap().wait_disconnected().await };
    let mut driver_done = false;
    let mut driver_join_err: Option<Error> = None;
    let mut task_exited_err: Option<Error> = None;
    tokio::select! {
        biased;
        _ = sigint.recv() => {}
        _ = sigterm.recv() => {}
        reason = super_closed => {
            if let Some(msg) = disconnect_error_message(reason) {
                eprintln!("[ft-{id}] {msg} — exiting");
                task_exited_err = Some(error(msg));
            } else {
                eprintln!("[ft-{id}] SuperLink disconnected — shutting down cleanly");
            }
        }
        res = &mut health_task => {
            health_done = true;
            task_exited_err = Some(match res {
                Ok(()) => if crash_loop.get() {
                    error("hot crash-restart loop")
                } else {
                    error("supervisor stopped")
                },
                Err(err) => join_error(err),
            });
        }
        res = &mut driver_task => {
            driver_done = true;
            eprintln!("[ft-{id}] Supervisor driver exited unexpectedly — exiting for super-node respawn");
            if let Err(err) = res {
                driver_join_err = Some(join_error(err));
            }
        }
        res = &mut poll_task => {
            if let Some(reason) = super_link.disconnect_reason() {
                if let Some(msg) = disconnect_error_message(reason) {
                    eprintln!("[ft-{id}] {msg} — exiting");
                    task_exited_err = Some(error(msg));
                }
            } else {
                eprintln!("[ft-{id}] SuperLink poll task exited unexpectedly: {res:?}");
                task_exited_err = Some(error("poll_task exited unexpectedly"));
            }
        }
        res = &mut append_task => {
            if let Some(reason) = super_link.disconnect_reason() {
                if let Some(msg) = disconnect_error_message(reason) {
                    eprintln!("[ft-{id}] {msg} — exiting");
                    task_exited_err = Some(error(msg));
                }
            } else {
                eprintln!("[ft-{id}] append_task exited unexpectedly: {res:?}");
                task_exited_err = Some(error("append_task exited unexpectedly"));
            }
        }
        res = &mut heartbeat_task => {
            eprintln!("[ft-{id}] heartbeat_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("heartbeat_task exited unexpectedly"));
        }
    }

    poll_task.abort();
    append_task.abort();
    heartbeat_task.abort();
    if !health_done {
        health_task.abort();
    }
    finalize_parent_shutdown(
        &id,
        &supervisor,
        open_lid,
        err_lid,
        &active_gate,
        &active_listeners,
        &active_ipc,
        &fault_ctrl,
        &super_link,
        super_tasks.take(),
        crash_loop.get(),
        &fatal_fault_sent,
        driver_done,
        &mut driver_task,
        driver_join_err,
        task_exited_err,
    )
    .await
}

fn main() -> ExitCode {
    node_runtime::install_sigusr1(false);
    node_runtime::install_sighup_ignore();
    let args: Vec<String> = env::args().skip(1).collect();
    let is_worker = matches!(
        args.first().map(String::as_str),
        Some("procA" | "procB" | "procC" | "apply")
    );
    if is_worker {
        node_runtime::enable_linux_pdeathsig(libc::SIGKILL);
        let rt = match tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        {
            Ok(rt) => rt,
            Err(err) => {
                eprintln!("Error: {err}");
                return ExitCode::FAILURE;
            }
        };
        let res = rt.block_on(async move {
            let child = ChildArgs::parse(&args)?;
            LocalSet::new()
                .run_until(async move {
                    match child.role.as_str() {
                        "procA" => run_proc_child(child, ProcRole::A).await,
                        "procB" => run_proc_child(child, ProcRole::B).await,
                        "procC" => run_proc_child(child, ProcRole::C).await,
                        "apply" => run_apply_child(child).await,
                        other => Err(error(format!("unknown child role: {other}"))),
                    }
                })
                .await
        });
        rt.shutdown_timeout(node_runtime::RUNTIME_SHUTDOWN_TIMEOUT);
        return match res {
            Ok(()) => ExitCode::SUCCESS,
            Err(err) => {
                eprintln!("Error: {err}");
                ExitCode::FAILURE
            }
        };
    }

    let parent_args = match parse_parent_args(&args, "--data-dir").map_err(error) {
        Ok(a) => a,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let lock_path = data_dir_lock_path(&parent_args.extra_path);
    // Hold the exclusive data-dir flock in main() across rt.shutdown_timeout() and fallback IPC cleanup;
    // returning ExitCode normally drops `_data_lock` cleanly before process exit.
    let _data_lock = match prepare_parent_process(&lock_path, parent_args.parent_fd).map_err(io_error)
    {
        Ok(lock) => lock,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };

    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };
    let (res, exit_code, cleanup) =
        rt.block_on(async move { LocalSet::new().run_until(run_parent(parent_args)).await });
    finish_parent_process(rt, cleanup, cleanup_ft_namespace_dir);
    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("Error: {err}");
            ExitCode::from(exit_code.max(1))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_dir_flock_rejects_concurrent_owner_and_releases_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let data_prefix = dir.path().join("1");
        let lock_path = data_dir_lock_path(&data_prefix);
        let guard =
            node_runtime::acquire_exclusive_lock(&lock_path).expect("first lock should succeed");
        assert!(node_runtime::acquire_exclusive_lock(&lock_path).is_err());
        drop(guard);
        let guard2 = node_runtime::acquire_exclusive_lock(&lock_path)
            .expect("lock should succeed after drop");
        drop(guard2);
    }

    #[test]
    fn issue_maneuver_respects_min_mission_seq_floor_after_wipe() {
        let db = Connection::open_in_memory().expect("in-memory sqlite");
        apply_sql(&db, None).expect("init schema");

        // Normal maneuver with default min_mission_seq=0 increments 0 -> 1.
        let cmd1 = br#"{"type":"issue_maneuver","mode":1,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":1.0}"#;
        let out1 = apply_sql(&db, Some(cmd1)).expect("apply cmd1");
        let Value::String(s1) = out1 else {
            panic!("expected json string");
        };
        let DbResult::Maneuver { mission_seq: seq1, .. } =
            serde_json::from_str(s1.as_str().unwrap()).unwrap()
        else {
            panic!("expected Maneuver");
        };
        assert_eq!(seq1, 1);

        // Simulated recovery after 3-node SQLite wipe: min_mission_seq jumps directly to 43.
        let cmd2 = br#"{"type":"issue_maneuver","mode":2,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":-1.0,"min_mission_seq":43}"#;
        let out2 = apply_sql(&db, Some(cmd2)).expect("apply cmd2");
        let Value::String(s2) = out2 else {
            panic!("expected json string");
        };
        let DbResult::Maneuver { mission_seq: seq2, .. } =
            serde_json::from_str(s2.as_str().unwrap()).unwrap()
        else {
            panic!("expected Maneuver");
        };
        assert_eq!(seq2, 43);

        // Subsequent maneuver with a lower floor still increments strictly monotonically (43 -> 44).
        let cmd3 = br#"{"type":"issue_maneuver","mode":3,"target_alt_ft":0.0,"target_ias_kt":0.0,"param_deg":1.0,"min_mission_seq":10}"#;
        let out3 = apply_sql(&db, Some(cmd3)).expect("apply cmd3");
        let Value::String(s3) = out3 else {
            panic!("expected json string");
        };
        let DbResult::Maneuver { mission_seq: seq3, .. } =
            serde_json::from_str(s3.as_str().unwrap()).unwrap()
        else {
            panic!("expected Maneuver");
        };
        assert_eq!(seq3, 44);
    }
}
