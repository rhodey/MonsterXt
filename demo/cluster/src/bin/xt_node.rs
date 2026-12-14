use bytes::Bytes;
use futures_util::FutureExt;
use monsterxt::{
    apply::{Apply, Guest, Program, WasmGuest},
    engine::Retention,
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{COMPONENTS, Received, SendFrame},
    net::{
        ipc::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace},
        lifeline::{LifetimePipe, ParentLifetime},
    },
    proc::Proc,
    protocol::{Hash, State},
    storage::ProcRole,
    supervisor::{ChildSpec, Children, Setup, Supervisor, SupervisorOptions},
};
use monsterxt_demo_cluster::{
    autopilot::{
        COMMAND_INPUT_SIZE, command_mission_seq, decode_control_output, encode_command_batch,
        encode_command_input_with_crc, encode_sensor_input, imu_sample_crc32, imu_sample_is_valid,
        select_imu_batch, verify_command_crc,
    },
    node_runtime::{
        self, ActiveIpc, ActiveIpcSlot, CleanupInFlightGuard, CloseOutcome, EmergencyCleanup,
        NODES, ParentArgs, WORKER_DRAIN_DELAY, WorkerFaultController, create_attempt_ipc_dir,
        disconnect_error_message, endpoints, fatal_exit_code, finish_parent_process,
        finish_parent_shutdown, finish_worker_owner, forward_ipc_to_worker, parse_parent_args,
        pi_115200_enabled, prepare_parent_process, record_attempt_is_crash_loop,
        remove_dir_all_ignore_not_found, run_health_loop,
    },
    protocol::{
        FaultInject, NodeToSim, PollXtReply, SamplePayload, decode_sample_wire, encode_imu_sample,
        encode_rf_cmd_sample,
    },
    superlink::{SuperLink, SuperLinkTasks},
};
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

// TDMA schedule on MonsterXt's synchronized RunClock (gate.now()):
//   - Default: 30 Hz (33 ms period, leader drains at +12 ms, 100 ms IMU freshness).
//   - --pi-115200: 10 Hz (100 ms period, leader drains at +30 ms, 250 ms IMU freshness).
const TDMA_POLL_PHASE_NS: u64 = 0;
const RF_RETRY_TTL: Duration = Duration::from_secs(5);
const RF_RETRY_MAX: usize = 16;

fn tdma_period_ns() -> u64 {
    if pi_115200_enabled() {
        100_000_000
    } else {
        33_000_000
    }
}

fn tdma_flight_phase_ns() -> u64 {
    if pi_115200_enabled() {
        30_000_000
    } else {
        12_000_000
    }
}

struct InFlightSensor {
    run: String,
    seq_before: i64,
    actual_seq: Option<i64>,
    started_at: Instant,
    sample_count: u32,
}

fn next_tdma_delay(gate: Option<&Gate>, period_ns: u64, phase_ns: u64) -> Duration {
    if let Some(Ok(Some(now_ns))) = gate.map(Gate::now) {
        let rem = now_ns % period_ns;
        let mut wait_ns = if rem < phase_ns {
            phase_ns - rem
        } else {
            period_ns - rem + phase_ns
        };
        if wait_ns < 2_000_000 {
            wait_ns += period_ns;
        }
        return Duration::from_nanos(wait_ns);
    }
    Duration::from_nanos(period_ns)
}

fn io_error(err: io::Error) -> Error {
    Error::new(Code::SupervisorError, err.to_string())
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

fn proc_options() -> monsterxt::proc::Options {
    let mut opts = monsterxt::proc::Options::default();
    if pi_115200_enabled() {
        opts.protocol.election_timeout = 2_500;
        opts.protocol.append_timeout = 1_500;
        opts.protocol.rpc_max = 16;
        opts.protocol.rpc_max_bytes = 3_072;
        opts.protocol.keep = Some(Retention {
            target: 500,
            trigger: 650,
        });
        opts.protocol.repair.pages = 1;
        opts.protocol.repair.timeout = 45_000;
        opts.local_timeout = Duration::from_millis(1_500);
    } else {
        opts.protocol.election_timeout = 450;
        opts.protocol.append_timeout = 600;
        opts.local_timeout = Duration::from_millis(800);
    }
    opts
}

fn gate_options() -> GateOptions {
    let mut opts = GateOptions::default();
    if pi_115200_enabled() {
        opts.local_timeout = Duration::from_millis(1_500);
        opts.apply_timeout = Some(Duration::from_millis(1_500));
        opts.clock_sync_interval = Duration::from_millis(500);
    } else {
        opts.local_timeout = Duration::from_millis(800);
        opts.apply_timeout = Some(Duration::from_millis(800));
    }
    opts
}

fn supervisor_options() -> SupervisorOptions {
    let mut opts = SupervisorOptions::default();
    if pi_115200_enabled() {
        opts.startup_timeout = Duration::from_secs(5);
    } else {
        opts.startup_timeout = Duration::from_secs(3);
    }
    opts
}

struct ChildArgs {
    role: String,
    id: String,
    wasm_path: PathBuf,
    namespace: IpcNamespace,
    parent_fd: RawFd,
}

impl ChildArgs {
    fn parse(args: &[String]) -> Result<Self> {
        if args.len() != 6 || !NODES.contains(&args[1].as_str()) {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "expected <role> <id> <wasm> <ipc_dir> <ipc_prefix> <parent_fd>",
            ));
        }
        Ok(Self {
            role: args[0].clone(),
            id: args[1].clone(),
            wasm_path: PathBuf::from(&args[2]),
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

/// Wraps WasmGuest so SIGUSR1 flips a real bit in WASM linear memory on the next step,
/// forcing MonsterXt's RAM hash check to detect corruption and run live online repair.
struct FaultableGuest {
    inner: WasmGuest,
    id: String,
}

impl Guest for FaultableGuest {
    fn init(&mut self) -> Result<()> {
        self.inner.init()
    }

    async fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> Result<Bytes> {
        let mut out = self.inner.step(input, seq, idx).await?;
        if node_runtime::take_corrupt_next() {
            eprintln!(
                "[{}/apply] COSMIC RAY HIT: flipping bit in WASM RAM & output!",
                self.id
            );
            let mut img = self.inner.snapshot()?.to_vec();
            if !img.is_empty() {
                img[0] ^= 0x01;
                self.inner.swap(&img)?;
            }
            if out.len() >= 4 {
                let mut mutated = out.to_vec();
                mutated[0..4].copy_from_slice(&(-1.0f32).to_le_bytes());
                out = Bytes::from(mutated);
            }
        }
        Ok(out)
    }

    fn snapshot(&self) -> Result<Bytes> {
        self.inner.snapshot()
    }

    fn memory_hash(&self) -> Result<Hash> {
        self.inner.memory_hash()
    }

    fn swap(&mut self, image: &[u8]) -> Result<()> {
        self.inner.swap(image)
    }
}

async fn run_proc_child(args: ChildArgs, role: ProcRole) -> Result<()> {
    let parent = parent_lifetime(&args)?;
    if node_runtime::is_fd_closed_nonblock(args.parent_fd) {
        return Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"));
    }

    // Install SIGUSR1 handler before signalling readiness so Chaos signals never race default termination.
    node_runtime::install_sigusr1(role == ProcRole::A);

    let mut ipc = child_endpoint(&args, &args.role)?;
    let sender = ipc.sender();
    let corrupt_id = args.id.clone();
    let corrupt_role = args.role.clone();
    let local_send: SendFrame = Box::new(move |_, mut frame| {
        if role == ProcRole::A && node_runtime::take_corrupt_next() && !frame.is_empty() {
            eprintln!(
                "[{corrupt_id}/{corrupt_role}] LOCAL FAULT: flipping bit in reply frame to Gate!"
            );
            let mut mutated = frame.to_vec();
            let idx = mutated.len() - 1;
            mutated[idx] ^= 0x01;
            frame = Bytes::from(mutated);
        }
        sender.send(frame).map_err(send_error)
    });
    let nodes = NODES.iter().map(|id| (*id).to_owned()).collect();
    let proc = Proc::new(role, &args.id, nodes, local_send, proc_options())?;

    let id = args.id.clone();
    let role_name = args.role.clone();
    proc.diagnostics.on_error(move |err| {
        eprintln!("[{id}/{role_name}] {err}");
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let draining = Rc::new(Cell::new(false));
    let log_prefix = format!("{}/{}", args.id, args.role);
    let owner_role = args.role.clone();
    let owner_draining = draining.clone();
    let owner = async move {
        let res = proc.run(receiver).await;
        let exit_err = finish_worker_owner(
            &log_prefix,
            &owner_draining,
            WORKER_DRAIN_DELAY,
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
    if node_runtime::is_fd_closed_nonblock(args.parent_fd) {
        return Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"));
    }

    node_runtime::install_sigusr1(true);

    let mut ipc = child_endpoint(&args, "apply")?;
    let sender = ipc.sender();
    let local_send: SendFrame = Box::new(move |_, frame| sender.send(frame).map_err(send_error));

    let wasm = std::fs::read(&args.wasm_path)?;
    let program =
        Program::compile(&wasm).map_err(|e| Error::new(Code::ApplyError, e.to_string()))?;
    let module_hash = program.module_hash();
    let guest = FaultableGuest {
        inner: WasmGuest::new(program),
        id: args.id.clone(),
    };
    let apply = Apply::new(&args.id, module_hash, guest)?;

    let id = args.id.clone();
    apply.diagnostics().on_error(move |err| {
        eprintln!("[{id}/apply] {err}");
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let draining = Rc::new(Cell::new(false));
    let log_prefix = format!("{}/apply", args.id);
    let owner_draining = draining.clone();
    let owner = async move {
        let res = apply.run(receiver, local_send).await;
        let exit_err = finish_worker_owner(
            &log_prefix,
            &owner_draining,
            WORKER_DRAIN_DELAY,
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
    active_listeners: Rc<RefCell<Vec<monsterxt::gate::ListenerId>>>,
    fault_ctrl: WorkerFaultController,
    in_flight_sensor: Rc<RefCell<Option<InFlightSensor>>>,
    last_stop_at: Rc<Cell<Option<Instant>>>,
    attempt_starts: Rc<RefCell<VecDeque<Instant>>>,
    crash_loop: Rc<Cell<bool>>,
    health_notify: Rc<Notify>,
}

fn cleanup_xt_namespace_dir(dir: &Path, prefix: &str) {
    let ns = IpcNamespace {
        directory: dir.to_owned(),
        prefix: prefix.to_owned(),
    };
    let _ = cleanup_namespace(&ns);
    let _ = std::fs::remove_dir_all(dir);
}

async fn setup_attempt(
    id: String,
    wasm_path: PathBuf,
    super_link: SuperLink,
    handles: AttemptHandles,
) -> Result<Setup> {
    let AttemptHandles {
        active_ipc,
        active_gate,
        active_listeners,
        fault_ctrl,
        in_flight_sensor,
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
        eprintln!("[{id}/supervisor] {detail}");
        super_link.send_out_priority(&NodeToSim::Fault {
            from: id,
            kind: "supervisor_fatal".into(),
            detail,
        });
        crash_loop.set(true);
        health_notify.notify_one();
        return Err(error("hot crash-restart loop"));
    }
    let prev_ipc = active_ipc.borrow().clone();
    if let Some(prev) = prev_ipc
        && !prev
            .cleanup_in_flight
            .load(std::sync::atomic::Ordering::Acquire)
    {
        let guard = CleanupInFlightGuard::enter(prev.cleanup_in_flight);
        let _ = tokio::task::spawn_blocking(move || {
            let _guard = guard;
            cleanup_xt_namespace_dir(&prev.dir, &prev.prefix);
        })
        .await;
        *active_ipc.borrow_mut() = None;
    }

    let (dir_path, shm_prefix) = create_attempt_ipc_dir("mxt-demo", "mxtd", &id)?;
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
                wasm_path.as_os_str().to_owned(),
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
        let children: [ChildSpec; 3] = children
            .try_into()
            .map_err(|_| error("expected 3 child specs"))?;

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
        gate.on_error(move |err| eprintln!("[{diag_id}/gate] {err}"));

        Ok((endpoints_list, senders, lifetime, children, gate, driver))
    })();

    let (endpoints_list, senders, lifetime, children, gate, driver) = match construction {
        Ok(res) => res,
        Err(failure) => {
            let guard = CleanupInFlightGuard::enter(attempt_cleanup_flag);
            let _ = tokio::task::spawn_blocking(move || {
                let _guard = guard;
                cleanup_xt_namespace_dir(&dir_path, &shm_prefix);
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
                    eprintln!("[{id}/{role}/ipc] {err}");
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
            eprintln!("[{driver_id}/gate] {err}");
            let _ = driver_failed.send(err);
        }
    });

    drop(failed);

    let stop_link = super_link.clone();
    let stop_mark = last_stop_at.clone();
    let stop_gate = active_gate.clone();
    let stop_listeners = active_listeners.clone();
    let stop_faults = fault_ctrl.clone();
    let stop_meta = in_flight_sensor;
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
            *stop_meta.borrow_mut() = None;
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
                let ns_res = cleanup_namespace(&ns_for_cleanup);
                let dir_res = remove_dir_all_ignore_not_found(&dir_for_cleanup);
                ns_res?;
                dir_res?;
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
                eprintln!("[{cleanup_id}/timing] {detail}");
                cleanup_link.send_out(&NodeToSim::Fault {
                    from: cleanup_id,
                    kind: "slow_restart".into(),
                    detail,
                });
            }
            fail.map_or(Ok(()), Err)
        });

    let setup_ms = setup_t0.elapsed().as_millis();
    if setup_ms >= 500 {
        let detail = format!("setup_attempt={setup_ms}ms");
        eprintln!("[{id}/timing] {detail}");
        super_link.send_out(&NodeToSim::Fault {
            from: id,
            kind: "slow_restart".into(),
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
    open_lid: monsterxt::supervisor::ListenerId,
    err_lid: monsterxt::supervisor::ListenerId,
    active_gate: &Rc<RefCell<Option<Gate>>>,
    active_listeners: &Rc<RefCell<Vec<monsterxt::gate::ListenerId>>>,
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
            super_link.send_out_priority(&NodeToSim::Fault {
                from: id.to_owned(),
                kind: "supervisor_fatal".into(),
                detail,
            });
        }
    }
    let (close_outcome, shutdown_driver_err) = finish_parent_shutdown(
        id,
        supervisor.close(false),
        driver_done,
        driver_task,
        super_link,
        super_tasks,
        |detail| {
            super_link.send_out_priority(&NodeToSim::Fault {
                from: id.to_owned(),
                kind: "supervisor_fatal".into(),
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
    let wasm_path = args.extra_path;

    let (super_link, super_tasks) = match SuperLink::from_fd(args.super_fd) {
        Ok(pair) => pair,
        Err(err) => return (Err(io_error(err)), 1, EmergencyCleanup::default()),
    };
    let mut super_tasks = Some(super_tasks);

    let active_ipc: ActiveIpcSlot = Rc::new(RefCell::new(None));
    let active_gate: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
    let active_listeners: Rc<RefCell<Vec<monsterxt::gate::ListenerId>>> =
        Rc::new(RefCell::new(Vec::new()));
    let fault_ctrl = WorkerFaultController::default();
    let in_flight_sensor: Rc<RefCell<Option<InFlightSensor>>> = Rc::new(RefCell::new(None));
    let last_stop_at: Rc<Cell<Option<Instant>>> = Rc::new(Cell::new(None));
    let attempt_starts: Rc<RefCell<VecDeque<Instant>>> = Rc::new(RefCell::new(VecDeque::new()));
    let crash_loop: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let health_notify = Rc::new(Notify::new());

    let fault_handler_ctrl = fault_ctrl.clone();
    super_link.set_fault_handler(move |payload| {
        if let Ok(fault) = serde_json::from_slice::<FaultInject>(&payload) {
            fault_handler_ctrl.inject(fault, true);
        }
    });

    let handles = AttemptHandles {
        active_ipc: active_ipc.clone(),
        active_gate: active_gate.clone(),
        active_listeners: active_listeners.clone(),
        fault_ctrl: fault_ctrl.clone(),
        in_flight_sensor: in_flight_sensor.clone(),
        last_stop_at: last_stop_at.clone(),
        attempt_starts: attempt_starts.clone(),
        crash_loop: crash_loop.clone(),
        health_notify: health_notify.clone(),
    };
    let factory_id = id.clone();
    let factory_wasm = wasm_path.clone();
    let factory_link = super_link.clone();
    let factory_handles = handles.clone();

    let (supervisor, driver) = match Supervisor::new(
        move || {
            setup_attempt(
                factory_id.clone(),
                factory_wasm.clone(),
                factory_link.clone(),
                factory_handles.clone(),
            )
        },
        supervisor_options(),
    ) {
        Ok(pair) => pair,
        Err(err) => {
            super_link.send_out_priority(&NodeToSim::Fault {
                from: id.clone(),
                kind: "supervisor_fatal".into(),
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
        eprintln!("[{diag_id}/supervisor] {err}");
        let is_fatal = diag_sup.is_stopped()
            || err.message.contains("panicked")
            || matches!(
                err.code,
                Some(
                    Code::RepairNoQuorum
                        | Code::RepairTimeout
                        | Code::RepairFailed
                        | Code::RepairOutcomeTimeout
                )
            );
        let detail = match err.code {
            Some(code) => format!("[{code:?}] {err}"),
            None => err.to_string(),
        };
        let msg = NodeToSim::Fault {
            from: diag_id.clone(),
            kind: if is_fatal {
                "supervisor_fatal".into()
            } else {
                "supervisor_error".into()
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
    let open_tick_meta = in_flight_sensor.clone();
    let open_stop_at = last_stop_at.clone();
    let open_fatal_sent = fatal_fault_sent.clone();
    let open_lid = match supervisor.on_open(move |gate| {
        open_fatal_sent.set(false);
        if let Some(stopped_at) = open_stop_at.take() {
            let restart_ms = stopped_at.elapsed().as_millis();
            if restart_ms >= 1000 {
                let detail = format!("stop_to_open={restart_ms}ms");
                eprintln!("[{open_id}/timing] {detail}");
                open_link.send_out(&NodeToSim::Fault {
                    from: open_id.clone(),
                    kind: "slow_restart".into(),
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
        let g_weak = Rc::downgrade(&open_gate_slot);
        if let Ok(lid) = gate.on(EventKind::Change, move |event| {
            if let GateEvent::Change(status) = event {
                let clock_ready = g_weak
                    .upgrade()
                    .and_then(|slot| {
                        slot.borrow()
                            .as_ref()
                            .and_then(|g| g.now().ok().flatten())
                    })
                    .is_some();
                s.send_out(&NodeToSim::Status {
                    from: node.clone(),
                    state: state_str(&status.state).into(),
                    leader: status.leader.clone(),
                    run: status.run.clone(),
                    term: status.term,
                    seq: status.seq,
                    followers: status.followers.clone(),
                    clock_ready,
                });
            }
        }) {
            lids.push(lid);
        }

        let s = open_link.clone();
        let node = open_id.clone();
        let g_weak = Rc::downgrade(&open_gate_slot);
        if let Ok(lid) = gate.on(EventKind::Clock, move |_| {
            let Some(slot) = g_weak.upgrade() else {
                return;
            };
            let Some(status) = slot.borrow().as_ref().map(Gate::status) else {
                return;
            };
            s.send_out(&NodeToSim::Status {
                from: node.clone(),
                state: state_str(&status.state).into(),
                leader: status.leader.clone(),
                run: status.run.clone(),
                term: status.term,
                seq: status.seq,
                followers: status.followers.clone(),
                clock_ready: true,
            });
        }) {
            lids.push(lid);
        }

        let s = open_link.clone();
        let node = open_id.clone();
        let g_weak = Rc::downgrade(&open_gate_slot);
        let meta = open_tick_meta.clone();
        if let Ok(lid) = gate.on(EventKind::Sync, move |event| {
            if let GateEvent::Sync {
                cmd_seq,
                quorum,
                agree,
                disagree,
                values,
                ..
            } = event
            {
                if !quorum || !disagree.is_empty() {
                    s.send_out(&NodeToSim::Sync {
                        from: node.clone(),
                        cmd_seq: *cmd_seq,
                        quorum: *quorum,
                        agree: agree.clone(),
                        disagree: disagree.clone(),
                    });
                }
                if *quorum
                    && let Some(vals) = values
                {
                    let run = g_weak
                        .upgrade()
                        .and_then(|slot| slot.borrow().as_ref().and_then(|g| g.status().run))
                        .unwrap_or_default();
                    let (latency_us, sample_count) = if run.is_empty() {
                        (0, 0)
                    } else {
                        let mut slot = meta.borrow_mut();
                        let matched = slot.as_ref().is_some_and(|in_flight| {
                            in_flight.run == run
                                && match in_flight.actual_seq {
                                    Some(actual) => actual == *cmd_seq,
                                    None => *cmd_seq > in_flight.seq_before,
                                }
                        });
                        if matched {
                            let in_flight = slot.take().unwrap();
                            (
                                in_flight.started_at.elapsed().as_micros() as u64,
                                in_flight.sample_count,
                            )
                        } else {
                            (0, 0)
                        }
                    };
                    for out_bytes in vals {
                        if let Ok(output) = decode_control_output(out_bytes) {
                            s.send_out(&NodeToSim::Control {
                                from: node.clone(),
                                run: run.clone(),
                                seq: *cmd_seq,
                                latency_us,
                                sample_count,
                                output,
                            });
                        }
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
    let health_id = id.clone();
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
    let mut open_driver_join_err: Option<Error> = None;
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
                    eprintln!("[{id}] {msg} during open — exiting");
                    open_driver_err = Some(error(msg));
                } else {
                    eprintln!("[{id}] SuperLink disconnected during open — shutting down cleanly");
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
                    open_driver_join_err = Some(join_error(err));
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
            open_driver_join_err,
            open_driver_err,
        )
        .await;
    }

    // TDMA phase-aligned peripheral polling via Gate::now().
    // All 3 nodes wake together at phase 0 ms (mod 33 ms) so their IMU samples land in the
    // same leader drain window. Every node also forwards RF commands via gate.sample().
    let poll_link = super_link.clone();
    let p_gate = active_gate.clone();
    let p_id = id.clone();
    let mut poll_task = tokio::task::spawn_local(async move {
        let mut last_tick: Option<u64> = None;
        let mut pending_rf_retry: VecDeque<([u8; COMMAND_INPUT_SIZE], Instant)> = VecDeque::new();
        loop {
            let delay = {
                let g = p_gate.borrow();
                next_tdma_delay(g.as_ref(), tdma_period_ns(), TDMA_POLL_PHASE_NS)
            };
            tokio::time::sleep(delay).await;
            let Some(gate) = p_gate.borrow().clone() else {
                continue;
            };
            if !gate.is_open() {
                continue;
            }
            let reply = match poll_link.poll::<PollXtReply>().await {
                Ok(reply) => reply,
                Err(err) if err.kind() == io::ErrorKind::InvalidData => {
                    eprintln!("[{p_id}/poll] ignoring malformed poll reply: {err}");
                    continue;
                }
                Err(err) => {
                    if !poll_link.is_closed() {
                        eprintln!("[{p_id}/poll] SuperLink poll exited: {err}");
                    }
                    break;
                }
            };
            let now = Instant::now();
            pending_rf_retry.retain(|(_, queued_at)| now.duration_since(*queued_at) <= RF_RETRY_TTL);
            if !reply.rf_cmds.is_empty() {
                for rf in reply.rf_cmds {
                    let cmd = encode_command_input_with_crc(
                        rf.mode,
                        rf.mission_seq,
                        rf.target_alt_ft,
                        rf.target_ias_kt,
                        rf.param_deg,
                        rf.crc32,
                    );
                    if !pending_rf_retry.iter().any(|(existing, _)| existing == &cmd) {
                        while pending_rf_retry.len() >= RF_RETRY_MAX {
                            pending_rf_retry.pop_front();
                        }
                        pending_rf_retry.push_back((cmd, now));
                    }
                }
            }
            while let Some((cmd, queued_at)) = pending_rf_retry.pop_front() {
                let wire = encode_rf_cmd_sample(&cmd);
                if !matches!(gate.sample(Bytes::copy_from_slice(&wire)), Ok(Some(_))) {
                    // Clock not synced or election in progress: keep at front and retry next tick.
                    pending_rf_retry.push_front((cmd, queued_at));
                    break;
                }
            }
            if let Some(imu) = reply.imu
                && last_tick != Some(imu.tick)
                && imu.dt_s.is_finite()
                && imu_sample_is_valid(&imu.sample)
            {
                let wire = encode_imu_sample(imu.tick, imu.dt_s, &imu.sample);
                if matches!(gate.sample(Bytes::copy_from_slice(&wire)), Ok(Some(_))) {
                    last_tick = Some(imu.tick);
                }
            }
        }
    });

    // Leader flight loop: wakes at phase +12 ms (mod 33 ms) on Gate::now() so followers'
    // phase-0 IMU samples have arrived, drains Gate::samples(), and submits batches to step.c.
    // Verified Control outputs are emitted by EVERY node (leader + followers) in EventKind::Sync.
    let loop_gate = active_gate.clone();
    let loop_tick_meta = in_flight_sensor;
    let loop_link = super_link.clone();
    let loop_id = id.clone();
    let mut flight_task = tokio::task::spawn_local(async move {
        let mut last_append_run: Option<String> = None;
        let mut last_leader_term: Option<i64> = None;
        let mut last_append_seq: u64 = 0;
        let mut last_stepped_tick: u64 = 0;
        let mut rf_pending: BTreeMap<u64, BTreeMap<String, [u8; COMMAND_INPUT_SIZE]>> =
            BTreeMap::new();
        let mut fresh_imu: BTreeMap<
            String,
            (
                Instant,
                u64,
                f32,
                monsterxt_demo_cluster::autopilot::ImuSample,
            ),
        > = BTreeMap::new();

        loop {
            let delay = {
                let g = loop_gate.borrow();
                next_tdma_delay(g.as_ref(), tdma_period_ns(), tdma_flight_phase_ns())
            };
            tokio::time::sleep(delay).await;
            let Some(gate) = loop_gate.borrow().clone() else {
                continue;
            };
            let status = gate.status();
            if status.state != State::Leader || !gate.is_open() {
                if last_leader_term.take().is_some() {
                    last_stepped_tick = 0;
                    rf_pending.clear();
                    fresh_imu.clear();
                    *loop_tick_meta.borrow_mut() = None;
                }
                continue;
            }
            let Some(active_run) = status.run.clone() else {
                continue;
            };

            if last_append_run.as_deref() != Some(active_run.as_str()) {
                last_append_run = Some(active_run.clone());
                last_leader_term = Some(status.term);
                last_append_seq = 0;
                last_stepped_tick = 0;
                rf_pending.clear();
                fresh_imu.clear();
                *loop_tick_meta.borrow_mut() = None;
            } else if last_leader_term != Some(status.term) {
                last_leader_term = Some(status.term);
                last_stepped_tick = 0;
                rf_pending.clear();
                fresh_imu.clear();
                *loop_tick_meta.borrow_mut() = None;
            }

            let Ok(Some((_sample_run, entries))) = gate.samples() else {
                continue;
            };
            if entries.is_empty() && rf_pending.is_empty() {
                continue;
            }

            let now = Instant::now();
            for (from, _ts_ns, data) in entries {
                match decode_sample_wire(&data) {
                    Some(SamplePayload::Imu(tick, dt, sample)) => {
                        if !dt.is_finite() || !imu_sample_is_valid(&sample) {
                            continue;
                        }
                        if sample.crc32 != imu_sample_crc32(&sample) {
                            loop_link.send_out(&NodeToSim::Fault {
                                from: loop_id.clone(),
                                kind: "imu_crc_bad".into(),
                                detail: format!("dropped corrupt IMU sample from xt-{from}"),
                            });
                            continue;
                        }
                        let should_update = match fresh_imu.get(&from) {
                            Some((_, prev_tick, _, _)) => {
                                tick >= *prev_tick || tick.saturating_add(5) < *prev_tick
                            }
                            None => true,
                        };
                        if should_update {
                            fresh_imu.insert(from, (now, tick, dt, sample));
                        }
                    }
                    Some(SamplePayload::RfCmd(cmd)) => {
                        if !verify_command_crc(&cmd) {
                            loop_link.send_out(&NodeToSim::Fault {
                                from: loop_id.clone(),
                                kind: "rf_crc_bad".into(),
                                detail: format!("dropped corrupt RF command relayed by xt-{from}"),
                            });
                            continue;
                        }
                        let mseq = command_mission_seq(&cmd);
                        if mseq > last_append_seq {
                            if !rf_pending.contains_key(&mseq) {
                                while rf_pending.len() >= 32 {
                                    if let Some(oldest) = rf_pending.keys().next().copied() {
                                        rf_pending.remove(&oldest);
                                    }
                                }
                            }
                            rf_pending.entry(mseq).or_default().insert(from, cmd);
                        }
                    }
                    None => {}
                }
            }

            let mseqs: Vec<u64> = rf_pending.keys().copied().collect();
            let mut rf_append_failed = false;
            for mseq in mseqs {
                if mseq <= last_append_seq {
                    rf_pending.remove(&mseq);
                    continue;
                }
                if let Some(per_node) = rf_pending.get(&mseq) {
                    let copies: Vec<[u8; COMMAND_INPUT_SIZE]> =
                        per_node.values().take(3).copied().collect();
                    if copies.is_empty() {
                        rf_pending.remove(&mseq);
                        continue;
                    }
                    let batch = encode_command_batch(&copies);
                    if gate.append(Bytes::copy_from_slice(&batch)).await.is_ok() {
                        last_append_seq = mseq;
                        rf_pending.remove(&mseq);
                    } else {
                        rf_append_failed = true;
                        break;
                    }
                }
            }
            if rf_append_failed {
                continue;
            }

            let Some((dt_s, samples)) =
                select_imu_batch(&mut fresh_imu, now, &mut last_stepped_tick)
            else {
                continue;
            };
            let sample_count = samples.len() as u32;
            let input = encode_sensor_input(dt_s, &samples);

            let seq_before = gate.status().seq;
            let started_at = Instant::now();
            *loop_tick_meta.borrow_mut() = Some(InFlightSensor {
                run: active_run.clone(),
                seq_before,
                actual_seq: None,
                started_at,
                sample_count,
            });
            match gate.append(Bytes::copy_from_slice(&input)).await {
                Ok((actual_run, actual_seq, _)) => {
                    if let Some(in_flight) = loop_tick_meta.borrow_mut().as_mut() {
                        in_flight.run = actual_run;
                        in_flight.actual_seq = Some(actual_seq);
                    }
                }
                Err(_) => {
                    *loop_tick_meta.borrow_mut() = None;
                }
            }
        }
    });

    // Periodic leader status heartbeat (2s) so Director recovers xt_leader cleanly after host stutters.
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
                let clock_ready = gate.now().ok().flatten().is_some();
                hb_link.send_out(&NodeToSim::Status {
                    from: hb_id.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader,
                    run: st.run,
                    term: st.term,
                    seq: st.seq,
                    followers: st.followers,
                    clock_ready,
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
                eprintln!("[{id}] {msg} — exiting");
                task_exited_err = Some(error(msg));
            } else {
                eprintln!("[{id}] SuperLink disconnected — shutting down cleanly");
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
            eprintln!("[{id}] Supervisor driver exited unexpectedly — exiting for super-node respawn");
            if let Err(err) = res {
                driver_join_err = Some(join_error(err));
            }
        }
        res = &mut poll_task => {
            if let Err(err) = res {
                eprintln!("[{id}] poll_task failed unexpectedly: {err}");
                task_exited_err = Some(join_error(err));
            } else if let Some(reason) = super_link.disconnect_reason() {
                if let Some(msg) = disconnect_error_message(reason) {
                    eprintln!("[{id}] {msg} — exiting");
                    task_exited_err = Some(error(msg));
                }
            } else {
                eprintln!("[{id}] SuperLink poll task exited unexpectedly");
                task_exited_err = Some(error("poll_task exited unexpectedly"));
            }
        }
        res = &mut flight_task => {
            eprintln!("[{id}] flight_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("flight_task exited unexpectedly"));
        }
        res = &mut heartbeat_task => {
            eprintln!("[{id}] heartbeat_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("heartbeat_task exited unexpectedly"));
        }
    }

    poll_task.abort();
    flight_task.abort();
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
        Some("procA" | "procB" | "apply")
    );
    if is_worker {
        let child = match ChildArgs::parse(&args) {
            Ok(c) => c,
            Err(err) => {
                eprintln!("Error: {err}");
                return ExitCode::FAILURE;
            }
        };
        node_runtime::enable_linux_pdeathsig(libc::SIGKILL, Some(child.parent_fd));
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
            LocalSet::new()
                .run_until(async move {
                    match child.role.as_str() {
                        "procA" => run_proc_child(child, ProcRole::A).await,
                        "procB" => run_proc_child(child, ProcRole::B).await,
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

    let parent_args = match parse_parent_args(&args, "--wasm").map_err(error) {
        Ok(a) => a,
        Err(err) => {
            eprintln!("Error: {err}");
            return ExitCode::FAILURE;
        }
    };
    if !parent_args.extra_path.is_file() {
        eprintln!("Error: valid --wasm <path> file is required");
        return ExitCode::FAILURE;
    }
    let lock_path = PathBuf::from(format!("/tmp/mxt-lock-xt-{}.lock", parent_args.id));
    // Hold the exclusive node flock in main() across rt.shutdown_timeout() and fallback IPC cleanup;
    // returning ExitCode normally drops `_node_lock` cleanly before process exit.
    let _node_lock = match prepare_parent_process(&lock_path, parent_args.parent_fd).map_err(io_error)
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
    let cleanup_in_flight = finish_parent_process(rt, cleanup, cleanup_xt_namespace_dir);
    let code = match res {
        Ok(()) => 0,
        Err(err) => {
            eprintln!("Error: {err}");
            exit_code.max(1)
        }
    };
    if cleanup_in_flight {
        // Keep `_node_lock` alive until process exit so the kernel terminates any wedged
        // `spawn_blocking` IPC cleanup thread atomically with releasing the flock.
        let _ = std::io::Write::flush(&mut std::io::stderr());
        std::process::exit(i32::from(code));
    }
    ExitCode::from(code)
}
