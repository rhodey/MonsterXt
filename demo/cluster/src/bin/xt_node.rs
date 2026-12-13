use bytes::Bytes;
use futures_util::FutureExt;
use monsterxt::{
    apply::{Apply, Guest, Program, WasmGuest},
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{COMPONENTS, Received, SendFrame},
    net::{
        ipc::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace},
        lifeline::{LifetimePipe, ParentLifetime},
        tcpcluster::{TcpCluster, TcpOptions, TcpPeer},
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
        verify_command_crc,
    },
    protocol::{
        NodeToSim, PollXtReply, SamplePayload, SimToNode, WorkerPids, decode_sample_wire,
        encode_imu_sample, encode_rf_cmd_sample,
    },
    superlink::SuperLink,
};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    env,
    ffi::OsString,
    io,
    net::{SocketAddr, UdpSocket as StdUdpSocket},
    os::fd::RawFd,
    panic::AssertUnwindSafe,
    path::PathBuf,
    rc::Rc,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    net::UdpSocket,
    signal::unix::{SignalKind, signal},
    sync::{Notify, mpsc, oneshot},
    task::LocalSet,
};

const NODES: [&str; 3] = ["1", "2", "3"];

// TDMA schedule on MonsterXt's synchronized RunClock (gate.now()):
//   - All 3 nodes poll their IMU/RF peripherals together at phase 0 ms (mod 33 ms).
//   - The leader drains Gate::samples() at phase +12 ms so followers' samples arrive first.
const TDMA_PERIOD_NS: u64 = 33_000_000;
const TDMA_POLL_PHASE_NS: u64 = 0;
const TDMA_FLIGHT_PHASE_NS: u64 = 12_000_000;
const IMU_FRESHNESS_WINDOW: Duration = Duration::from_millis(100);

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

static CORRUPT_NEXT: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigusr1(_sig: libc::c_int) {
    CORRUPT_NEXT.store(true, Ordering::SeqCst);
}

fn install_sigusr1(enabled: bool) {
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = if enabled {
            on_sigusr1 as *const () as libc::sighandler_t
        } else {
            libc::SIG_IGN
        };
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGUSR1, &sa, std::ptr::null_mut());
    }
}

fn install_sighup_ignore() {
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = libc::SIG_IGN;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }
}

fn setup_process_group() -> Result<()> {
    let rc = unsafe { libc::setpgid(0, 0) };
    if rc != 0 {
        let already_leader = unsafe { libc::getpgrp() == libc::getpid() };
        if !already_leader {
            return Err(error(format!(
                "setpgid(0, 0) failed: {}",
                io::Error::last_os_error()
            )));
        }
    }
    Ok(())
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

fn endpoints(role: &str) -> (String, String) {
    (format!("gate-{role}"), format!("{role}-gate"))
}

fn laptop_timeouts_enabled() -> bool {
    env::var_os("MONSTERXT_LAPTOP_TIMEOUTS").is_some()
}

fn proc_options() -> monsterxt::proc::Options {
    let mut opts = monsterxt::proc::Options::default();
    if laptop_timeouts_enabled() {
        opts.protocol.election_timeout = 450;
        opts.protocol.append_timeout = 600;
        opts.local_timeout = Duration::from_millis(800);
    }
    opts
}

fn gate_options() -> GateOptions {
    let mut opts = GateOptions::default();
    if laptop_timeouts_enabled() {
        opts.local_timeout = Duration::from_millis(800);
        opts.apply_timeout = Some(Duration::from_millis(800));
    } else {
        opts.apply_timeout = Some(Duration::from_millis(250));
    }
    opts
}

fn supervisor_options() -> SupervisorOptions {
    let mut opts = SupervisorOptions::default();
    if laptop_timeouts_enabled() {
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

const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(10);
const CRASH_LOOP_MAX_ATTEMPTS: usize = 6;

fn record_attempt_is_crash_loop(starts: &mut VecDeque<Instant>, now: Instant) -> bool {
    while let Some(&front) = starts.front() {
        if now.duration_since(front) > CRASH_LOOP_WINDOW {
            starts.pop_front();
        } else {
            break;
        }
    }
    starts.push_back(now);
    starts.len() >= CRASH_LOOP_MAX_ATTEMPTS
}

fn make_worker_pids(namespace: &IpcNamespace, workers: &BTreeMap<String, u32>) -> WorkerPids {
    WorkerPids {
        node_pid: std::process::id(),
        ipc_dir: namespace.directory.to_string_lossy().into_owned(),
        ipc_prefix: namespace.prefix.clone(),
        workers: workers.clone(),
    }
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
        if CORRUPT_NEXT.swap(false, Ordering::SeqCst) {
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

    // Install SIGUSR1 handler before signalling readiness so Chaos signals never race default termination.
    install_sigusr1(role == ProcRole::A);

    let mut ipc = child_endpoint(&args, &args.role)?;
    let sender = ipc.sender();
    let corrupt_id = args.id.clone();
    let corrupt_role = args.role.clone();
    let local_send: SendFrame = Box::new(move |_, mut frame| {
        if role == ProcRole::A && CORRUPT_NEXT.swap(false, Ordering::SeqCst) && !frame.is_empty() {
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

    let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel::<Error>();
    let id = args.id.clone();
    let role_name = args.role.clone();
    let mut repair_exit_scheduled = false;
    let mut fatal_exit_scheduled = false;
    proc.diagnostics.on_error(move |err| {
        eprintln!("[{id}/{role_name}] {err}");
        if matches!(
            err.code,
            Some(
                Code::RepairNoQuorum
                    | Code::RepairOutside
                    | Code::RepairNoRepl
                    | Code::RepairOutcomeTimeout
            )
        ) {
            if !repair_exit_scheduled {
                repair_exit_scheduled = true;
                let tx = fatal_tx.clone();
                let e = err.clone();
                tokio::task::spawn_local(async move {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    let _ = tx.send(e);
                });
            }
        } else if !fatal_exit_scheduled {
            fatal_exit_scheduled = true;
            let tx = fatal_tx.clone();
            let e = err.clone();
            tokio::task::spawn_local(async move {
                // Allow LocalReply::Err frames to enqueue/flush over IPC before exiting.
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = tx.send(e);
            });
        }
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let owner = async {
        proc.run(receiver).await?;
        std::future::pending::<Result<()>>().await
    };
    let network = async {
        loop {
            let frame = ipc.recv().await?;
            incoming
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))?;
        }
        #[allow(unreachable_code)]
        Ok::<(), Error>(())
    };
    tokio::select! {
        res = owner => res,
        res = network => res,
        Some(err) = fatal_rx.recv() => Err(err),
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

async fn run_apply_child(args: ChildArgs) -> Result<()> {
    let parent = parent_lifetime(&args)?;

    install_sigusr1(true);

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

    let (fatal_tx, mut fatal_rx) = mpsc::unbounded_channel::<Error>();
    let id = args.id.clone();
    let mut fatal_exit_scheduled = false;
    apply.diagnostics().on_error(move |err| {
        eprintln!("[{id}/apply] {err}");
        if !fatal_exit_scheduled {
            fatal_exit_scheduled = true;
            let tx = fatal_tx.clone();
            let e = err.clone();
            tokio::task::spawn_local(async move {
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = tx.send(e);
            });
        }
    });

    wait_ipc_ready(&mut ipc, &parent).await?;
    let (incoming, receiver) = mpsc::channel(1024);
    let owner = async {
        apply.run(receiver, local_send).await?;
        std::future::pending::<Result<()>>().await
    };
    let network = async {
        loop {
            let frame = ipc.recv().await?;
            incoming
                .try_send(Received {
                    from: "gate".into(),
                    frame,
                })
                .map_err(|e| Error::new(Code::SendError, e.to_string()))?;
        }
        #[allow(unreachable_code)]
        Ok::<(), Error>(())
    };
    tokio::select! {
        res = owner => res,
        res = network => res,
        Some(err) = fatal_rx.recv() => Err(err),
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

fn parse_peers(spec: &str) -> Result<BTreeMap<String, TcpPeer>> {
    let mut map = BTreeMap::new();
    for entry in spec.split(',') {
        let Some((id, addr)) = entry.split_once('=') else {
            return Err(error(format!("invalid peer entry: {entry}")));
        };
        let sock: SocketAddr = addr
            .parse()
            .map_err(|e| error(format!("invalid peer address {addr}: {e}")))?;
        map.insert(
            id.to_owned(),
            TcpPeer {
                host: sock.ip().to_string(),
                port: sock.port(),
            },
        );
    }
    if map.len() != 3 {
        return Err(error("expected 3 peers in --peers"));
    }
    Ok(map)
}

#[derive(Clone)]
enum ClusterMode {
    DirectTcp(BTreeMap<String, TcpPeer>),
    SuperProxy(SuperLink),
}

#[derive(Clone)]
struct AttemptHandles {
    active_ipc: Rc<RefCell<Option<IpcNamespace>>>,
    active_gate: Rc<RefCell<Option<Gate>>>,
    active_listeners: Rc<RefCell<Vec<monsterxt::gate::ListenerId>>>,
    active_workers: Rc<RefCell<BTreeMap<String, u32>>>,
    pending_append_meta: Rc<RefCell<BTreeMap<(String, i64), (Instant, u32)>>>,
    last_stop_at: Rc<Cell<Option<Instant>>>,
    attempt_starts: Rc<RefCell<VecDeque<Instant>>>,
    crash_loop: Rc<Cell<bool>>,
    health_notify: Rc<Notify>,
}

async fn setup_attempt(
    id: String,
    wasm_path: PathBuf,
    cluster: ClusterMode,
    handles: AttemptHandles,
    sink: EventSink,
) -> Result<Setup> {
    let AttemptHandles {
        active_ipc,
        active_gate,
        active_listeners,
        active_workers,
        pending_append_meta,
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
        sink.emit_priority(&NodeToSim::Fault {
            from: id,
            kind: "supervisor_fatal".into(),
            detail,
        });
        crash_loop.set(true);
        health_notify.notify_one();
        return Err(error("hot crash-restart loop"));
    }
    if let Some(prev) = active_ipc.borrow_mut().take() {
        let _ = cleanup_namespace(&prev);
        let _ = std::fs::remove_dir_all(&prev.directory);
    }
    let prefix = format!("mxt-demo-{id}-");
    let directory = tempfile::Builder::new()
        .prefix(&prefix)
        .tempdir_in("/tmp")?;

    let mut entropy = [0u8; 8];
    getrandom::fill(&mut entropy).map_err(|e| error(e.to_string()))?;
    let suffix: String = entropy.iter().map(|b| format!("{b:02x}")).collect();
    let namespace = IpcNamespace {
        directory: directory.path().to_owned(),
        prefix: format!("mxtd{id}_{suffix}_"),
    };
    *active_ipc.borrow_mut() = Some(namespace.clone());
    active_workers.borrow_mut().clear();
    if let ClusterMode::SuperProxy(ref link) = cluster {
        link.publish_worker_pids(&make_worker_pids(&namespace, &BTreeMap::new()));
    }

    let mut tcp = match &cluster {
        ClusterMode::DirectTcp(peers) => match TcpCluster::open(&id, peers.clone(), TcpOptions::default()).await {
            Ok(t) => {
                let diag_id = id.clone();
                t.on_error(move |err| eprintln!("[{diag_id}/tcp] {err}"));
                Some(t)
            }
            Err(err) => {
                *active_ipc.borrow_mut() = None;
                let _ = cleanup_namespace(&namespace);
                let _ = directory.close();
                return Err(err.into());
            }
        },
        ClusterMode::SuperProxy(_) => None,
    };
    let tcp_sender = tcp.as_ref().map(|t| t.sender());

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

        let send: SendFrame = match (&cluster, &tcp_sender) {
            (ClusterMode::SuperProxy(link), _) => {
                let link = link.clone();
                Box::new(move |to, frame| link.send_peer(to, frame).map_err(send_error))
            }
            (_, Some(remote)) => {
                let remote = remote.clone();
                Box::new(move |to, frame| remote.send(to, frame).map(|_| ()).map_err(send_error))
            }
            _ => unreachable!(),
        };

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
            *active_ipc.borrow_mut() = None;
            if let Some(mut t) = tcp {
                let _ = t.close().await;
            }
            let _ = cleanup_namespace(&namespace);
            let _ = directory.close();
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

    // Wire incoming cluster frames from either direct TcpCluster or Zig super-node proxy.
    let proxy_link = match &cluster {
        ClusterMode::SuperProxy(link) => {
            let net_gate = gate.clone();
            let net_stopping = stopping.clone();
            link.set_peer_handler(move |frame| {
                if !net_stopping.get() {
                    let _ = net_gate.on_receive(frame, None);
                }
            });
            Some(link.clone())
        }
        ClusterMode::DirectTcp(_) => None,
    };

    let network = tcp.take().map(|mut tcp| {
        let net_gate = gate.clone();
        let net_failed = failed.clone();
        let net_stopping = stopping.clone();
        tokio::task::spawn_local(async move {
            loop {
                match tcp.recv().await {
                    Ok(Some(frame)) => {
                        if let Err(err) = net_gate.on_receive(frame, None) {
                            if !net_stopping.get() {
                                let _ = net_failed.send(err);
                            }
                            break;
                        }
                    }
                    Ok(None) => {
                        if !net_stopping.get() {
                            let _ = net_failed.send(error("tcp cluster stream closed unexpectedly"));
                        }
                        break;
                    }
                    Err(err) => {
                        if !net_stopping.get() {
                            let _ = net_failed.send(send_error(err));
                        }
                        break;
                    }
                }
            }
            tcp
        })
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

    let stop_proxy = proxy_link.clone();
    let stop_mark = last_stop_at.clone();
    let stop_gate = active_gate.clone();
    let stop_listeners = active_listeners.clone();
    let stop_workers = active_workers.clone();
    let stop_meta = pending_append_meta.clone();
    let stop_dir = namespace.directory.to_string_lossy().into_owned();
    let stop_prefix = namespace.prefix.clone();
    let ready_proxy = proxy_link.clone();
    let ready_workers = active_workers.clone();
    let ready_ns = namespace.clone();
    let cleanup_ipc = active_ipc.clone();
    let cleanup_id = id.clone();
    let cleanup_sink = sink.clone();
    let setup = Setup::new(gate, children)
        .ready(move |children: Children| async move {
            for wait in readiness {
                wait.await
                    .map_err(|_| error("ipc readiness channel closed"))??;
            }
            let workers: BTreeMap<String, u32> = children
                .iter()
                .map(|(role, child)| (role.as_str().to_owned(), child.id()))
                .collect();
            *ready_workers.borrow_mut() = workers.clone();
            if let Some(ref link) = ready_proxy {
                link.publish_worker_pids(&make_worker_pids(&ready_ns, &workers));
            }
            Ok(())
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
            stop_meta.borrow_mut().clear();
            stop_workers.borrow_mut().clear();
            if let Some(g) = stop_gate.borrow_mut().take() {
                for lid in stop_listeners.borrow_mut().drain(..) {
                    let _ = g.off(lid);
                }
            } else {
                stop_listeners.borrow_mut().clear();
            }
            if let Some(ref link) = stop_proxy {
                link.clear_peer_handler();
                link.publish_worker_pids(&WorkerPids {
                    node_pid: std::process::id(),
                    ipc_dir: stop_dir,
                    ipc_prefix: stop_prefix,
                    workers: BTreeMap::new(),
                });
            }
            if let Some(ref ts) = tcp_sender {
                ts.stop();
            }
            for sender in senders.values() {
                sender.stop();
            }
            Ok(())
        })
        .cleanup(move || async move {
            *cleanup_ipc.borrow_mut() = None;
            let cleanup_t0 = Instant::now();
            let mut fail = None;
            for p in pumps {
                if let Err(err) = p.await {
                    fail.get_or_insert_with(|| join_error(err));
                }
            }
            if let Some(net) = network {
                match net.await {
                    Ok(mut tcp) => {
                        if let Err(err) = tcp.close().await {
                            fail.get_or_insert_with(|| Error::from(err));
                        }
                    }
                    Err(err) => {
                        fail.get_or_insert_with(|| join_error(err));
                    }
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
            let ns_res = match tokio::task::spawn_blocking(move || {
                cleanup_namespace(&ns_for_cleanup)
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
                let _ = directory.keep();
            } else if let Err(err) = directory.close() {
                fail.get_or_insert_with(|| Error::from(err));
            }
            let ns_ms = ns_t0.elapsed().as_millis();
            let total_ms = cleanup_t0.elapsed().as_millis();
            if total_ms >= 500 || ns_ms >= 250 {
                let detail = format!("cleanup={total_ms}ms (drain={drain_ms}ms ns={ns_ms}ms)");
                eprintln!("[{cleanup_id}/timing] {detail}");
                cleanup_sink.emit(&NodeToSim::Fault {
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
        sink.emit(&NodeToSim::Fault {
            from: id,
            kind: "slow_restart".into(),
            detail,
        });
    }

    Ok(setup)
}

#[derive(Clone)]
enum EventSink {
    Udp(Rc<StdUdpSocket>, SocketAddr),
    Super(SuperLink),
}

impl EventSink {
    fn emit(&self, msg: &NodeToSim) {
        match self {
            EventSink::Udp(sock, addr) => {
                if let Ok(bytes) = serde_json::to_vec(msg) {
                    let _ = sock.send_to(&bytes, addr);
                }
            }
            EventSink::Super(link) => link.send_out(msg),
        }
    }

    fn emit_priority(&self, msg: &NodeToSim) {
        match self {
            EventSink::Udp(sock, addr) => {
                if let Ok(bytes) = serde_json::to_vec(msg) {
                    let _ = sock.send_to(&bytes, addr);
                }
            }
            EventSink::Super(link) => link.send_out_priority(msg),
        }
    }
}

fn select_imu_batch(
    fresh_imu: &mut BTreeMap<
        String,
        (
            Instant,
            u64,
            f32,
            monsterxt_demo_cluster::autopilot::ImuSample,
        ),
    >,
    now: Instant,
    last_stepped_tick: &mut u64,
) -> Option<(f32, Vec<monsterxt_demo_cluster::autopilot::ImuSample>)> {
    fresh_imu.retain(|_, (at, _, _, _)| now.duration_since(*at) <= IMU_FRESHNESS_WINDOW);
    if fresh_imu.is_empty() {
        return None;
    }

    // Use the most recently arrived sample's tick as the active epoch anchor so a bridge
    // respawn rewind immediately sheds older pre-respawn ticks from slower peers.
    let anchor_tick = fresh_imu
        .values()
        .max_by_key(|(at, tick, _, _)| (*at, *tick))
        .map(|(_, tick, _, _)| *tick)?;
    fresh_imu.retain(|_, (_, tick, _, _)| *tick <= anchor_tick.saturating_add(5));

    let mut newest_tick: u64 = 0;
    let mut dt_s = 0.033f32;
    for (_, tick, dt, _) in fresh_imu.values() {
        if *tick >= newest_tick {
            newest_tick = *tick;
            dt_s = *dt;
        }
    }
    if newest_tick == 0 {
        return None;
    }
    if newest_tick.saturating_add(5) < *last_stepped_tick {
        *last_stepped_tick = 0;
    }
    if newest_tick <= *last_stepped_tick {
        return None;
    }

    let samples: Vec<_> = fresh_imu
        .values()
        .filter(|(_, tick, _, _)| tick.saturating_add(1) >= newest_tick)
        .take(3)
        .map(|(_, _, _, s)| *s)
        .collect();
    if samples.is_empty() {
        return None;
    }
    *last_stepped_tick = newest_tick;
    Some((dt_s, samples))
}

fn state_str(s: &State) -> &'static str {
    match s {
        State::Follower => "follower",
        State::Candidate => "candidate",
        State::Leader => "leader",
    }
}

async fn run_parent(args: &[String]) -> Result<()> {
    let mut id = String::new();
    let mut wasm_path = PathBuf::new();
    let mut super_addr: Option<String> = None;
    let mut super_fd: Option<RawFd> = None;
    let mut peers_spec = String::new();
    let mut sim_bind = String::new();
    let mut sim_addr_str = String::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--id" => {
                i += 1;
                id = args.get(i).cloned().unwrap_or_default();
            }
            "--wasm" => {
                i += 1;
                wasm_path = PathBuf::from(args.get(i).cloned().unwrap_or_default());
            }
            "--super-addr" => {
                i += 1;
                super_addr = Some(args.get(i).cloned().unwrap_or_default());
            }
            "--super-fd" => {
                i += 1;
                let raw = args
                    .get(i)
                    .ok_or_else(|| error("missing --super-fd value"))?;
                let fd: RawFd = raw
                    .parse()
                    .map_err(|_| error(format!("invalid --super-fd: {raw}")))?;
                super_fd = Some(fd);
            }
            "--peers" => {
                i += 1;
                peers_spec = args.get(i).cloned().unwrap_or_default();
            }
            "--sim-bind" => {
                i += 1;
                sim_bind = args.get(i).cloned().unwrap_or_default();
            }
            "--sim-addr" => {
                i += 1;
                sim_addr_str = args.get(i).cloned().unwrap_or_default();
            }
            other => return Err(error(format!("unknown argument: {other}"))),
        }
        i += 1;
    }

    if !NODES.contains(&id.as_str()) || !wasm_path.is_file() {
        return Err(error("valid --id (1|2|3) and --wasm <path> are required"));
    }

    let (cluster_mode, sink, super_link_opt, mut super_tasks, udp_rx_opt) =
        if let Some(fd) = super_fd {
            #[cfg(target_os = "linux")]
            unsafe {
                libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGTERM);
            }
            let (link, tasks) = SuperLink::from_fd(fd)?;
            (
                ClusterMode::SuperProxy(link.clone()),
                EventSink::Super(link.clone()),
                Some(link),
                Some(tasks),
                None,
            )
        } else if let Some(ref addr) = super_addr {
            let (link, tasks) = SuperLink::connect(addr).await?;
            (
                ClusterMode::SuperProxy(link.clone()),
                EventSink::Super(link.clone()),
                Some(link),
                Some(tasks),
                None,
            )
        } else {
            let peers = parse_peers(&peers_spec)?;
            let sim_addr: SocketAddr = sim_addr_str
                .parse()
                .map_err(|e| error(format!("invalid --sim-addr: {e}")))?;
            let tx_sock = Rc::new(StdUdpSocket::bind("0.0.0.0:0")?);
            tx_sock.set_nonblocking(true)?;
            let rx_sock = UdpSocket::bind(&sim_bind).await?;
            (
                ClusterMode::DirectTcp(peers),
                EventSink::Udp(tx_sock, sim_addr),
                None,
                None,
                Some(rx_sock),
            )
        };

    let active_ipc: Rc<RefCell<Option<IpcNamespace>>> = Rc::new(RefCell::new(None));
    let active_gate: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
    let active_listeners: Rc<RefCell<Vec<monsterxt::gate::ListenerId>>> =
        Rc::new(RefCell::new(Vec::new()));
    let active_workers: Rc<RefCell<BTreeMap<String, u32>>> = Rc::new(RefCell::new(BTreeMap::new()));
    // Pending append metadata captured *before* gate.append() so synchronous EventKind::Sync sees it.
    let pending_append_meta: Rc<RefCell<BTreeMap<(String, i64), (Instant, u32)>>> =
        Rc::new(RefCell::new(BTreeMap::new()));
    let last_stop_at: Rc<Cell<Option<Instant>>> = Rc::new(Cell::new(None));
    let attempt_starts: Rc<RefCell<VecDeque<Instant>>> = Rc::new(RefCell::new(VecDeque::new()));
    let crash_loop: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let health_notify = Rc::new(Notify::new());

    let handles = AttemptHandles {
        active_ipc: active_ipc.clone(),
        active_gate: active_gate.clone(),
        active_listeners: active_listeners.clone(),
        active_workers: active_workers.clone(),
        pending_append_meta: pending_append_meta.clone(),
        last_stop_at: last_stop_at.clone(),
        attempt_starts: attempt_starts.clone(),
        crash_loop: crash_loop.clone(),
        health_notify: health_notify.clone(),
    };
    let factory_id = id.clone();
    let factory_wasm = wasm_path.clone();
    let factory_cluster = cluster_mode.clone();
    let factory_handles = handles.clone();
    let factory_sink = sink.clone();

    let (supervisor, driver) = Supervisor::new(
        move || {
            setup_attempt(
                factory_id.clone(),
                factory_wasm.clone(),
                factory_cluster.clone(),
                factory_handles.clone(),
                factory_sink.clone(),
            )
        },
        supervisor_options(),
    )?;

    let diag_id = id.clone();
    let diag_sink = sink.clone();
    let diag_sup = supervisor.clone();
    let diag_notify = health_notify.clone();
    supervisor.on_error(move |err| {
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
            diag_sink.emit_priority(&msg);
        } else {
            diag_sink.emit(&msg);
        }
        if diag_sup.is_stopped() {
            diag_notify.notify_one();
        }
    });

    let open_gate_slot = active_gate.clone();
    let open_listeners = active_listeners.clone();
    let open_workers = active_workers.clone();
    let open_id = id.clone();
    let open_sink = sink.clone();
    let open_ipc = active_ipc.clone();
    let open_super = super_link_opt.clone();
    let open_tick_meta = pending_append_meta.clone();
    let open_stop_at = last_stop_at.clone();
    supervisor.on_open(move |gate| {
        if let Some(stopped_at) = open_stop_at.take() {
            let restart_ms = stopped_at.elapsed().as_millis();
            if restart_ms >= 1000 {
                let detail = format!("stop_to_open={restart_ms}ms");
                eprintln!("[{open_id}/timing] {detail}");
                open_sink.emit(&NodeToSim::Fault {
                    from: open_id.clone(),
                    kind: "slow_restart".into(),
                    detail,
                });
            }
        }
        *open_gate_slot.borrow_mut() = Some(gate.clone());

        if let (Some(link), Some(ns)) = (&open_super, open_ipc.borrow().as_ref()) {
            link.publish_worker_pids(&make_worker_pids(ns, &open_workers.borrow()));
        }

        let mut lids = open_listeners.borrow_mut();
        lids.clear();

        let s = open_sink.clone();
        let node = open_id.clone();
        let g_slot = open_gate_slot.clone();
        if let Ok(lid) = gate.on(EventKind::Change, move |event| {
            if let GateEvent::Change(status) = event {
                let clock_ready = g_slot
                    .borrow()
                    .as_ref()
                    .and_then(|g| g.now().ok().flatten())
                    .is_some();
                s.emit(&NodeToSim::Status {
                    from: node.clone(),
                    state: state_str(&status.state).into(),
                    leader: status.leader.clone(),
                    run: status.run.clone(),
                    seq: status.seq,
                    followers: status.followers.clone(),
                    clock_ready,
                });
            }
        }) {
            lids.push(lid);
        }

        let s = open_sink.clone();
        let node = open_id.clone();
        let g_slot = open_gate_slot.clone();
        if let Ok(lid) = gate.on(EventKind::Clock, move |_| {
            let Some(status) = g_slot.borrow().as_ref().map(Gate::status) else {
                return;
            };
            s.emit(&NodeToSim::Status {
                from: node.clone(),
                state: state_str(&status.state).into(),
                leader: status.leader.clone(),
                run: status.run.clone(),
                seq: status.seq,
                followers: status.followers.clone(),
                clock_ready: true,
            });
        }) {
            lids.push(lid);
        }

        let s = open_sink.clone();
        let node = open_id.clone();
        let g_slot = open_gate_slot.clone();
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
                    s.emit(&NodeToSim::Sync {
                        from: node.clone(),
                        cmd_seq: *cmd_seq,
                        quorum: *quorum,
                        agree: agree.clone(),
                        disagree: disagree.clone(),
                    });
                }
                if let Some(vals) = values {
                    let run = g_slot
                        .borrow()
                        .as_ref()
                        .and_then(|g| g.status().run)
                        .unwrap_or_default();
                    let (latency_us, sample_count) = if run.is_empty() {
                        (0, 0)
                    } else {
                        let mut map = meta.borrow_mut();
                        let entry = map
                            .remove(&(run.clone(), *cmd_seq))
                            .or_else(|| map.remove(&(run.clone(), *cmd_seq - 1)));
                        if let Some((started_at, cnt)) = entry {
                            map.retain(|(r, k), _| r == &run && *k > *cmd_seq);
                            (started_at.elapsed().as_micros() as u64, cnt)
                        } else {
                            (0, 0)
                        }
                    };
                    for out_bytes in vals {
                        if let Ok(output) = decode_control_output(out_bytes) {
                            s.emit(&NodeToSim::Control {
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
    })?;

    let mut sigint = signal(SignalKind::interrupt())?;
    let mut sigterm = signal(SignalKind::terminate())?;
    let mut driver_task = tokio::task::spawn_local(driver.run());
    let health_sup = supervisor.clone();
    let health_gate = active_gate.clone();
    let health_link = super_link_opt.clone();
    let health_id = id.clone();
    let health_crash_loop = crash_loop.clone();
    let mut health_task = tokio::task::spawn_local(async move {
        let mut ticker = tokio::time::interval(Duration::from_millis(250));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut tick_count: u8 = 0;
        let mut link_failed_logged = false;
        loop {
            let send_now = tokio::select! {
                _ = ticker.tick() => {
                    let due = tick_count == 0;
                    tick_count = (tick_count + 1) % 4;
                    due
                }
                _ = health_notify.notified() => false,
            };
            if health_crash_loop.get() {
                eprintln!("[{health_id}] hot crash-restart loop detected — exiting for respawn");
                break;
            }
            if health_sup.is_stopped() {
                eprintln!("[{health_id}] supervisor entered stopped state — exiting for respawn");
                break;
            }
            if send_now && let Some(ref link) = health_link {
                let gate_open = health_gate.borrow().as_ref().is_some_and(|g| g.is_open());
                if !link.send_health(gate_open) && !link_failed_logged {
                    link_failed_logged = true;
                    eprintln!("[{health_id}] SuperLink health check failed — closing link");
                }
            }
        }
    });
    let mut open_done = false;
    let mut open_driver_done = false;
    let mut health_done = false;
    let mut open_driver_err: Option<Error> = None;
    {
        let open_fut = supervisor.open();
        tokio::pin!(open_fut);
        let super_closed_open = async {
            if let Some(tasks) = super_tasks.as_mut() {
                tasks.wait_disconnected().await;
            } else {
                std::future::pending::<()>().await;
            }
        };
        tokio::select! {
            res = &mut open_fut => {
                match res {
                    Ok(()) => open_done = true,
                    Err(err) => open_driver_err = Some(err),
                }
            }
            _ = sigint.recv() => {}
            _ = sigterm.recv() => {}
            _ = super_closed_open => {
                eprintln!("[{id}] SuperLink disconnected during open — shutting down cleanly");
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
        let _ = tokio::time::timeout(Duration::from_millis(1000), supervisor.close(false)).await;
        if !open_driver_done
            && tokio::time::timeout(Duration::from_millis(300), &mut driver_task)
                .await
                .is_err()
        {
            driver_task.abort();
        }
        if let (Some(link), Some(tasks)) = (super_link_opt.as_ref(), super_tasks.take()) {
            link.shutdown_graceful(tasks, Duration::from_millis(100)).await;
        }
        return open_driver_err.map_or(Ok(()), Err);
    }

    // Mode A (Direct UDP): receive IMU/RF/fault commands directly over UDP.
    let mut udp_rx_task = udp_rx_opt.map(|rx_sock| {
        let rx_gate = active_gate.clone();
        let rx_workers = active_workers.clone();
        let rx_sink = sink.clone();
        let rx_id = id.clone();
        tokio::task::spawn_local(async move {
            let mut buf = [0u8; 4096];
            loop {
                let n = match rx_sock.recv_from(&mut buf).await {
                    Ok((n, _)) => n,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        continue;
                    }
                };
                let Ok(msg) = serde_json::from_slice::<SimToNode>(&buf[..n]) else {
                    continue;
                };
                match msg {
                    SimToNode::Imu { tick, dt_s, sample } => {
                        if dt_s.is_finite()
                            && imu_sample_is_valid(&sample)
                            && let Some(gate) = rx_gate.borrow().as_ref()
                        {
                            let wire = encode_imu_sample(tick, dt_s, &sample);
                            let _ = gate.sample(Bytes::copy_from_slice(&wire));
                        }
                    }
                    SimToNode::Command {
                        mode,
                        mission_seq,
                        target_alt_ft,
                        target_ias_kt,
                        param_deg,
                        crc32,
                    } => {
                        if let Some(gate) = rx_gate.borrow().as_ref() {
                            let cmd = encode_command_input_with_crc(
                                mode,
                                mission_seq,
                                target_alt_ft,
                                target_ias_kt,
                                param_deg,
                                crc32,
                            );
                            let wire = encode_rf_cmd_sample(&cmd);
                            let _ = gate.sample(Bytes::copy_from_slice(&wire));
                        }
                    }
                    SimToNode::InjectBitflip => {
                        if let Some(pid) = rx_workers.borrow().get("apply").copied() {
                            unsafe {
                                libc::kill(pid as libc::pid_t, libc::SIGUSR1);
                            }
                            rx_sink.emit(&NodeToSim::Fault {
                                from: rx_id.clone(),
                                kind: "cosmic_ray_injected".into(),
                                detail: format!("SIGUSR1 -> apply pid {pid}"),
                            });
                        }
                    }
                }
            }
        })
    });

    // Mode B (Super-node polling): TDMA phase-aligned peripheral polling via Gate::now().
    // All 3 nodes wake together at phase 0 ms (mod 33 ms) so their IMU samples land in the
    // same leader drain window. Every node also forwards RF commands via gate.sample().
    let mut poll_task = super_link_opt.clone().map(|link| {
        let p_gate = active_gate.clone();
        let p_id = id.clone();
        tokio::task::spawn_local(async move {
            let mut last_tick: Option<u64> = None;
            loop {
                let delay = {
                    let g = p_gate.borrow();
                    next_tdma_delay(g.as_ref(), TDMA_PERIOD_NS, TDMA_POLL_PHASE_NS)
                };
                tokio::time::sleep(delay).await;
                let Some(gate) = p_gate.borrow().clone() else {
                    continue;
                };
                if !gate.is_open() {
                    continue;
                }
                let reply = match link.poll::<PollXtReply>().await {
                    Ok(reply) => reply,
                    Err(err) if err.kind() == io::ErrorKind::InvalidData => {
                        eprintln!("[{p_id}/poll] ignoring malformed poll reply: {err}");
                        continue;
                    }
                    Err(err) => {
                        eprintln!("[{p_id}/poll] SuperLink poll exited: {err}");
                        break;
                    }
                };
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
                        let wire = encode_rf_cmd_sample(&cmd);
                        let _ = gate.sample(Bytes::copy_from_slice(&wire));
                    }
                }
                if let Some(imu) = reply.imu
                    && last_tick != Some(imu.tick)
                    && imu.dt_s.is_finite()
                    && imu_sample_is_valid(&imu.sample)
                {
                    last_tick = Some(imu.tick);
                    let wire = encode_imu_sample(imu.tick, imu.dt_s, &imu.sample);
                    let _ = gate.sample(Bytes::copy_from_slice(&wire));
                }
            }
        })
    });

    // Leader flight loop: wakes at phase +12 ms (mod 33 ms) on Gate::now() so followers'
    // phase-0 IMU samples have arrived, drains Gate::samples(), and submits batches to step.c.
    // Verified Control outputs are emitted by EVERY node (leader + followers) in EventKind::Sync.
    let loop_gate = active_gate.clone();
    let loop_tick_meta = pending_append_meta.clone();
    let loop_sink = sink.clone();
    let loop_id = id.clone();
    let mut flight_task = tokio::task::spawn_local(async move {
        let mut last_append_run: Option<String> = None;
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
                next_tdma_delay(g.as_ref(), TDMA_PERIOD_NS, TDMA_FLIGHT_PHASE_NS)
            };
            tokio::time::sleep(delay).await;
            let Some(gate) = loop_gate.borrow().clone() else {
                continue;
            };
            let status = gate.status();
            if status.state != State::Leader || !gate.is_open() {
                continue;
            }
            let Some(active_run) = status.run.clone() else {
                continue;
            };

            if last_append_run.as_deref() != Some(active_run.as_str()) {
                last_append_run = Some(active_run.clone());
                last_append_seq = 0;
                last_stepped_tick = 0;
                rf_pending.clear();
                fresh_imu.clear();
                loop_tick_meta.borrow_mut().clear();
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
                            loop_sink.emit(&NodeToSim::Fault {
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
                            loop_sink.emit(&NodeToSim::Fault {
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

            // Submit up to 3 CRC-verified RF command copies per mission_seq into step.c,
            // retaining unacknowledged batches if an append transiently fails.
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

            let Some((dt_s, samples)) = select_imu_batch(&mut fresh_imu, now, &mut last_stepped_tick)
            else {
                continue;
            };
            let sample_count = samples.len() as u32;
            let input = encode_sensor_input(dt_s, &samples);

            let exp_seq = gate.status().seq + 1;
            let meta_key = (active_run.clone(), exp_seq);
            let started_at = Instant::now();
            {
                let mut map = loop_tick_meta.borrow_mut();
                while map.len() >= 16 {
                    if let Some(oldest) = map.keys().next().cloned() {
                        map.remove(&oldest);
                    }
                }
                map.insert(meta_key.clone(), (started_at, sample_count));
            }
            match gate.append(Bytes::copy_from_slice(&input)).await {
                Ok((_run, actual_seq, _)) => {
                    if actual_seq != exp_seq {
                        let mut map = loop_tick_meta.borrow_mut();
                        if let Some(entry) = map.remove(&meta_key) {
                            map.entry((active_run.clone(), actual_seq)).or_insert(entry);
                        }
                    }
                }
                Err(_) => {
                    loop_tick_meta.borrow_mut().remove(&meta_key);
                }
            }
        }
    });

    // Periodic leader status heartbeat (2s) so Director recovers xt_leader cleanly after host stutters.
    let hb_gate = active_gate.clone();
    let hb_sink = sink.clone();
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
                hb_sink.emit(&NodeToSim::Status {
                    from: hb_id.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader,
                    run: st.run,
                    seq: st.seq,
                    followers: st.followers,
                    clock_ready,
                });
            }
        }
    });

    let super_closed = async {
        if let Some(tasks) = super_tasks.as_mut() {
            tasks.wait_disconnected().await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let udp_done = async {
        if let Some(task) = udp_rx_task.as_mut() {
            let _ = task.await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let poll_done = async {
        if let Some(task) = poll_task.as_mut() {
            let _ = task.await;
        } else {
            std::future::pending::<()>().await;
        }
    };
    let mut driver_done = false;
    let mut driver_join_err: Option<Error> = None;
    let mut task_exited_err: Option<Error> = None;
    tokio::select! {
        _ = sigint.recv() => {}
        _ = sigterm.recv() => {}
        _ = super_closed => {
            eprintln!("[{id}] SuperLink disconnected — shutting down cleanly");
        }
        _ = udp_done => {
            eprintln!("[{id}] UDP rx task exited unexpectedly");
            task_exited_err = Some(error("udp_rx_task exited unexpectedly"));
        }
        _ = poll_done => {
            eprintln!("[{id}] SuperLink poll task exited unexpectedly");
            task_exited_err = Some(error("poll_task exited unexpectedly"));
        }
        res = &mut flight_task => {
            eprintln!("[{id}] flight_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("flight_task exited unexpectedly"));
        }
        res = &mut heartbeat_task => {
            eprintln!("[{id}] heartbeat_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("heartbeat_task exited unexpectedly"));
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
    }

    if let Some(t) = udp_rx_task {
        t.abort();
    }
    if let Some(t) = poll_task {
        t.abort();
    }
    flight_task.abort();
    heartbeat_task.abort();
    if !health_done {
        health_task.abort();
    }
    let closed = match tokio::time::timeout(Duration::from_millis(1000), supervisor.close(false)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => {
            eprintln!("[{id}] supervisor.close(false) failed: {err}");
            Err(err)
        }
        Err(_) => {
            eprintln!("[{id}] supervisor.close(false) timed out after 1000ms");
            Err(error("supervisor.close(false) timed out"))
        }
    };
    if !driver_done {
        match tokio::time::timeout(Duration::from_millis(300), &mut driver_task).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                driver_join_err.get_or_insert_with(|| join_error(err));
            }
            Err(_) => {
                eprintln!("[{id}] driver_task did not exit within 300ms — aborting");
                driver_task.abort();
            }
        }
    }
    if let (Some(link), Some(tasks)) = (super_link_opt.as_ref(), super_tasks.take()) {
        link.shutdown_graceful(tasks, Duration::from_millis(100)).await;
    }
    if let Some(err) = driver_join_err.or(task_exited_err) {
        return Err(err);
    }
    if driver_done && closed.is_ok() {
        return Err(error("supervisor exited unexpectedly"));
    }
    closed
}

fn main() -> Result<()> {
    install_sigusr1(false);
    install_sighup_ignore();
    let args: Vec<String> = env::args().skip(1).collect();
    let is_worker = matches!(
        args.first().map(String::as_str),
        Some("procA" | "procB" | "apply")
    );
    if !is_worker {
        setup_process_group()?;
    }

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let res = rt.block_on(async move {
        if is_worker {
            let child = ChildArgs::parse(&args)?;
            return LocalSet::new()
                .run_until(async move {
                    match child.role.as_str() {
                        "procA" => run_proc_child(child, ProcRole::A).await,
                        "procB" => run_proc_child(child, ProcRole::B).await,
                        "apply" => run_apply_child(child).await,
                        other => Err(error(format!("unknown child role: {other}"))),
                    }
                })
                .await;
        }

        LocalSet::new().run_until(run_parent(&args)).await
    });
    rt.shutdown_timeout(Duration::from_millis(150));
    res
}

#[cfg(test)]
mod tests {
    use super::*;
    use monsterxt_demo_cluster::autopilot::ImuSample;

    #[test]
    fn select_imu_batch_tolerates_1tick_skew_drops_stale_and_handles_rewind() {
        let now = Instant::now();
        let make_sample = |roll: f32| ImuSample {
            roll_deg: roll,
            alt_ft: 9000.0,
            ias_kt: 350.0,
            ..Default::default()
        };

        // 1. Tolerates 1-tick TDMA skew across all 3 nodes.
        let mut map = BTreeMap::new();
        map.insert("1".to_string(), (now, 100, 0.033, make_sample(1.0)));
        map.insert("2".to_string(), (now, 101, 0.033, make_sample(2.0)));
        map.insert("3".to_string(), (now, 101, 0.033, make_sample(3.0)));
        let mut last_tick = 99;
        let (dt, batch) = select_imu_batch(&mut map, now, &mut last_tick).expect("3-node batch");
        assert!((dt - 0.033).abs() < 1e-6);
        assert_eq!(batch.len(), 3);
        assert_eq!(last_tick, 101);

        // 2. Excludes lagging/faulted node >= 2 ticks behind.
        let mut map_stale = BTreeMap::new();
        map_stale.insert("1".to_string(), (now, 98, 0.033, make_sample(10.0)));
        map_stale.insert("2".to_string(), (now, 100, 0.033, make_sample(20.0)));
        map_stale.insert("3".to_string(), (now, 100, 0.033, make_sample(30.0)));
        let mut last_tick2 = 99;
        let (_dt, batch2) = select_imu_batch(&mut map_stale, now, &mut last_tick2).expect("2-node batch");
        assert_eq!(batch2.len(), 2);
        assert!(batch2.iter().all(|s| s.roll_deg >= 20.0));
        assert_eq!(last_tick2, 100);

        // 3. Bridge respawn rewind: newer arrivals at tick=1 shed stale tick=5000 entry.
        let old = now - Duration::from_millis(30);
        let mut map_rewind = BTreeMap::new();
        map_rewind.insert("1".to_string(), (now, 1, 0.033, make_sample(5.0)));
        map_rewind.insert("2".to_string(), (now, 1, 0.033, make_sample(6.0)));
        map_rewind.insert("3".to_string(), (old, 5000, 0.033, make_sample(99.0)));
        let mut last_tick3 = 5000;
        let (_dt, batch3) =
            select_imu_batch(&mut map_rewind, now, &mut last_tick3).expect("post-rewind batch");
        assert_eq!(batch3.len(), 2);
        assert!(batch3.iter().all(|s| s.roll_deg < 10.0));
        assert_eq!(last_tick3, 1);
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
        // Sixth attempt inside 10s window trips the circuit breaker.
        assert!(record_attempt_is_crash_loop(
            &mut starts,
            t0 + Duration::from_secs(5)
        ));

        // Once the window advances past old attempts, count resets below threshold.
        assert!(!record_attempt_is_crash_loop(
            &mut starts,
            t0 + Duration::from_secs(16)
        ));
    }
}
