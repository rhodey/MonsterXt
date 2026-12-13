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
        tcpcluster::{TcpCluster, TcpOptions, TcpPeer},
    },
    proc::{Options as ProcOptions, Proc},
    protocol::{Outcome, State},
    rusqlite::{Connection, params},
    storage::ProcRole,
    supervisor::{ChildSpec, Children, Setup, Supervisor, SupervisorOptions},
};
use monsterxt_demo_cluster::{
    autopilot::command_crc32,
    protocol::{FtToSim, PollFtReply, SimToFt, WorkerPids},
    superlink::SuperLink,
};
use serde::{Deserialize, Serialize};
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    env,
    ffi::OsString,
    fs::{File, OpenOptions},
    io,
    net::{SocketAddr, UdpSocket as StdUdpSocket},
    os::fd::{AsRawFd, RawFd},
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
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

fn acquire_data_dir_lock(data_dir: &Path) -> Result<File> {
    let mut os = data_dir.as_os_str().to_os_string();
    os.push(".lock");
    let lock_path = PathBuf::from(os);
    if let Some(parent) = lock_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(&lock_path)?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        return Err(error(format!(
            "failed to acquire exclusive lock on {}: {}",
            lock_path.display(),
            io::Error::last_os_error()
        )));
    }
    Ok(file)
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
             INSERT OR IGNORE INTO mission_state VALUES (1, 0, 1, 9000.0, 350.0, 25.0);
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
        } => {
            db.execute(
                "UPDATE mission_state
                 SET mission_seq = mission_seq + 1,
                     mode = ?1,
                     target_alt_ft = ?2,
                     target_ias_kt = ?3,
                     param_deg = ?4
                 WHERE id = 1",
                params![
                    mode as i64,
                    target_alt_ft as f64,
                    target_ias_kt as f64,
                    param_deg as f64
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
    install_sigusr1(role == ProcRole::A);

    let mut ipc = child_endpoint(&args, &args.role)?;
    let sender = ipc.sender();
    let corrupt_id = args.id.clone();
    let corrupt_role = args.role.clone();
    let local_send: SendFrame = Box::new(move |_, mut frame| {
        if role == ProcRole::A && CORRUPT_NEXT.swap(false, Ordering::SeqCst) && !frame.is_empty() {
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
    let owner_id = args.id.clone();
    let owner_role = args.role.clone();
    let owner = async {
        let exit_err = match proc.run(receiver).await {
            Ok(()) => error(format!("{owner_role} stopped unexpectedly")),
            Err(err) => {
                eprintln!("[ft-{owner_id}/{owner_role}] stopped: {err}");
                err
            }
        };
        // Briefly allow Gate to read any final RepairStartup / error reply over IPC before exit.
        tokio::time::sleep(Duration::from_millis(200)).await;
        Err(exit_err)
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
        res = parent.closed() => {
            res?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

async fn run_apply_child(args: ChildArgs) -> Result<()> {
    let parent = parent_lifetime(&args)?;
    install_sigusr1(false);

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
    let owner_id = args.id.clone();
    let owner = async {
        let exit_err = match apply.run(receiver, local_send).await {
            Ok(()) => error("apply stopped unexpectedly"),
            Err(err) => {
                eprintln!("[ft-{owner_id}/apply] stopped: {err}");
                err
            }
        };
        // Briefly allow Gate to read any final error/repair reply over IPC before exit.
        tokio::time::sleep(Duration::from_millis(200)).await;
        Err(exit_err)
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
    active_listeners: Rc<RefCell<Vec<monsterft::gate::ListenerId>>>,
    active_workers: Rc<RefCell<BTreeMap<String, u32>>>,
    last_stop_at: Rc<Cell<Option<std::time::Instant>>>,
    attempt_starts: Rc<RefCell<VecDeque<Instant>>>,
    crash_loop: Rc<Cell<bool>>,
    health_notify: Rc<Notify>,
}

async fn setup_attempt(
    id: String,
    data_dir: PathBuf,
    cluster: ClusterMode,
    handles: AttemptHandles,
    sink: EventSink,
) -> Result<Setup> {
    let AttemptHandles {
        active_ipc,
        active_gate,
        active_listeners,
        active_workers,
        last_stop_at,
        attempt_starts,
        crash_loop,
        health_notify,
    } = handles;
    let setup_t0 = std::time::Instant::now();
    if record_attempt_is_crash_loop(&mut attempt_starts.borrow_mut(), setup_t0) {
        let detail =
            "hot crash-restart loop (>=6 attempts in 10s) — exiting for super-node backoff"
                .to_string();
        eprintln!("[ft-{id}/supervisor] {detail}");
        sink.emit_priority(&FtToSim::Fault {
            from: id,
            kind: "ft_supervisor_fatal".into(),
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
    let prefix = format!("mft-demo-{id}-");
    let directory = tempfile::Builder::new()
        .prefix(&prefix)
        .tempdir_in("/tmp")?;

    let mut entropy = [0u8; 8];
    getrandom::fill(&mut entropy).map_err(|e| error(e.to_string()))?;
    let suffix: String = entropy.iter().map(|b| format!("{b:02x}")).collect();
    let namespace = IpcNamespace {
        directory: directory.path().to_owned(),
        prefix: format!("mftd{id}_{suffix}_"),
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
                t.on_error(move |err| eprintln!("[ft-{diag_id}/tcp] {err}"));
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
        gate.on_error(move |err| eprintln!("[ft-{diag_id}/gate] {err}"));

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
            eprintln!("[ft-{driver_id}/gate] {err}");
            let _ = driver_failed.send(err);
        }
    });

    drop(failed);

    let stop_proxy = proxy_link.clone();
    let stop_mark = last_stop_at.clone();
    let stop_gate = active_gate.clone();
    let stop_listeners = active_listeners.clone();
    let stop_workers = active_workers.clone();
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
            stop_mark.set(Some(std::time::Instant::now()));
            stopping.set(true);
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
            let cleanup_t0 = std::time::Instant::now();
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
            let ns_t0 = std::time::Instant::now();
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
                eprintln!("[ft-{cleanup_id}/timing] {detail}");
                cleanup_sink.emit(&FtToSim::Fault {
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
        sink.emit(&FtToSim::Fault {
            from: id,
            kind: "ft_slow_restart".into(),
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
    fn emit(&self, msg: &FtToSim) {
        match self {
            EventSink::Udp(sock, addr) => {
                if let Ok(bytes) = serde_json::to_vec(msg) {
                    let _ = sock.send_to(&bytes, addr);
                }
            }
            EventSink::Super(link) => link.send_out(msg),
        }
    }

    fn emit_priority(&self, msg: &FtToSim) {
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

fn state_str(s: &State) -> &'static str {
    match s {
        State::Follower => "follower",
        State::Candidate => "candidate",
        State::Leader => "leader",
    }
}

async fn run_parent(args: &[String]) -> Result<()> {
    let mut id = String::new();
    let mut data_dir = PathBuf::new();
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
            "--data-dir" => {
                i += 1;
                data_dir = PathBuf::from(args.get(i).cloned().unwrap_or_default());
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

    if !NODES.contains(&id.as_str()) || data_dir.as_os_str().is_empty() {
        return Err(error("valid --id (1|2|3) and --data-dir are required"));
    }
    let _data_lock = acquire_data_dir_lock(&data_dir)?;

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
    let active_listeners: Rc<RefCell<Vec<monsterft::gate::ListenerId>>> =
        Rc::new(RefCell::new(Vec::new()));
    let active_workers: Rc<RefCell<BTreeMap<String, u32>>> = Rc::new(RefCell::new(BTreeMap::new()));
    let last_stop_at: Rc<Cell<Option<std::time::Instant>>> = Rc::new(Cell::new(None));
    let attempt_starts: Rc<RefCell<VecDeque<Instant>>> = Rc::new(RefCell::new(VecDeque::new()));
    let crash_loop: Rc<Cell<bool>> = Rc::new(Cell::new(false));
    let health_notify = Rc::new(Notify::new());

    let handles = AttemptHandles {
        active_ipc: active_ipc.clone(),
        active_gate: active_gate.clone(),
        active_listeners: active_listeners.clone(),
        active_workers: active_workers.clone(),
        last_stop_at: last_stop_at.clone(),
        attempt_starts: attempt_starts.clone(),
        crash_loop: crash_loop.clone(),
        health_notify: health_notify.clone(),
    };
    let factory_id = id.clone();
    let factory_dir = data_dir.clone();
    let factory_cluster = cluster_mode.clone();
    let factory_handles = handles.clone();
    let factory_sink = sink.clone();

    let (supervisor, driver) = Supervisor::new(
        move || {
            setup_attempt(
                factory_id.clone(),
                factory_dir.clone(),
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
    let open_stop_at = last_stop_at.clone();
    supervisor.on_open(move |gate| {
        if let Some(stopped_at) = open_stop_at.take() {
            let restart_ms = stopped_at.elapsed().as_millis();
            if restart_ms >= 1000 {
                let detail = format!("stop_to_open={restart_ms}ms");
                eprintln!("[ft-{open_id}/timing] {detail}");
                open_sink.emit(&FtToSim::Fault {
                    from: open_id.clone(),
                    kind: "ft_slow_restart".into(),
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
        if let Ok(lid) = gate.on(EventKind::Change, move |event| {
            if let GateEvent::Change(st) = event {
                s.emit(&FtToSim::FtChange {
                    from: node.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader.clone(),
                    seq: st.seq,
                    followers: st.followers.clone(),
                });
            }
        }) {
            lids.push(lid);
        }

        let s_sync = open_sink.clone();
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
                        s_sync.emit(&FtToSim::ManeuverCommitted {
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
                eprintln!("[ft-{health_id}] hot crash-restart loop detected — exiting for respawn");
                break;
            }
            if health_sup.is_stopped() {
                eprintln!("[ft-{health_id}] supervisor entered stopped state — exiting for respawn");
                break;
            }
            if send_now && let Some(ref link) = health_link {
                let gate_open = health_gate.borrow().as_ref().is_some_and(|g| g.is_open());
                if !link.send_health(gate_open) && !link_failed_logged {
                    link_failed_logged = true;
                    eprintln!("[ft-{health_id}] SuperLink health check failed — closing link");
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
                eprintln!("[ft-{id}] SuperLink disconnected during open — shutting down cleanly");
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

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<Bytes>(64);
    let app_gate = active_gate.clone();
    let app_sink = sink.clone();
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
                        app_sink.emit(&FtToSim::BlackBoxStats {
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

    let mut udp_task = udp_rx_opt.map(|rx_sock| {
        let rx_gate = active_gate.clone();
        let rx_tx = cmd_tx.clone();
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
                let Ok(cmd) = serde_json::from_slice::<SimToFt>(&buf[..n]) else {
                    continue;
                };
                if let Some(gate) = rx_gate.borrow().as_ref()
                    && gate.is_open()
                    && gate.status().state == State::Leader
                    && let Ok(bytes) = serde_json::to_vec(&cmd)
                {
                    let _ = rx_tx.try_send(Bytes::from(bytes));
                }
            }
        })
    });

    let mut poll_task = super_link_opt.clone().map(|link| {
        let p_gate = active_gate.clone();
        let p_tx = cmd_tx.clone();
        let p_id = id.clone();
        tokio::task::spawn_local(async move {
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
                let reply = match link.poll::<PollFtReply>().await {
                    Ok(reply) => reply,
                    Err(err) if err.kind() == io::ErrorKind::InvalidData => {
                        eprintln!("[ft-{p_id}/poll] ignoring malformed poll reply: {err}");
                        continue;
                    }
                    Err(err) => {
                        eprintln!("[ft-{p_id}/poll] SuperLink poll exited: {err}");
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
        })
    });
    drop(cmd_tx);

    // Periodic leader status heartbeat (2s) so Director knows Ft cluster is healthy during pauses.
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
                hb_sink.emit(&FtToSim::FtChange {
                    from: hb_id.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader,
                    seq: st.seq,
                    followers: st.followers,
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
        if let Some(task) = udp_task.as_mut() {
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
            eprintln!("[ft-{id}] SuperLink disconnected — shutting down cleanly");
        }
        _ = udp_done => {
            eprintln!("[ft-{id}] UDP task exited unexpectedly");
            task_exited_err = Some(error("udp_task exited unexpectedly"));
        }
        _ = poll_done => {
            eprintln!("[ft-{id}] SuperLink poll task exited unexpectedly");
            task_exited_err = Some(error("poll_task exited unexpectedly"));
        }
        res = &mut heartbeat_task => {
            eprintln!("[ft-{id}] heartbeat_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("heartbeat_task exited unexpectedly"));
        }
        res = &mut append_task => {
            eprintln!("[ft-{id}] append_task exited unexpectedly: {res:?}");
            task_exited_err = Some(error("append_task exited unexpectedly"));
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
    }

    if let Some(t) = udp_task {
        t.abort();
    }
    if let Some(t) = poll_task {
        t.abort();
    }
    append_task.abort();
    heartbeat_task.abort();
    if !health_done {
        health_task.abort();
    }
    let closed = match tokio::time::timeout(Duration::from_millis(1000), supervisor.close(false)).await {
        Ok(Ok(())) => Ok(()),
        Ok(Err(err)) => {
            eprintln!("[ft-{id}] supervisor.close(false) failed: {err}");
            Err(err)
        }
        Err(_) => {
            eprintln!("[ft-{id}] supervisor.close(false) timed out after 1000ms");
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
                eprintln!("[ft-{id}] driver_task did not exit within 300ms — aborting");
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
        Some("procA" | "procB" | "procC" | "apply")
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
                        "procC" => run_proc_child(child, ProcRole::C).await,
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

    #[test]
    fn data_dir_flock_rejects_concurrent_owner_and_releases_on_drop() {
        let dir = tempfile::tempdir().unwrap();
        let data_prefix = dir.path().join("1");
        let guard = acquire_data_dir_lock(&data_prefix).expect("first lock should succeed");
        assert!(acquire_data_dir_lock(&data_prefix).is_err());
        drop(guard);
        let guard2 = acquire_data_dir_lock(&data_prefix).expect("lock should succeed after drop");
        drop(guard2);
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
}
