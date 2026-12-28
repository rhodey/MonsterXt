//! Single-binary MonsterXt online repair benchmark harness (`write-wasm`, `member`, `procA`, `procB`, `apply`).

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

mod guest;

use bytes::Bytes;
use futures_util::{FutureExt, StreamExt, stream::FuturesUnordered};
use monsterxt::{
    apply::{Apply, Program},
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{COMPONENTS, Received, SendFrame},
    net::{
        ipc::{IpcEndpoint, IpcNamespace, IpcOptions, cleanup_namespace},
        lifeline::{LifetimePipe, ParentLifetime},
        tcpcluster::{TcpCluster, TcpOptions, TcpPeer},
    },
    peer,
    proc::Proc,
    protocol::State,
    rpc::{RepairSource, Rpc},
    storage::ProcRole,
    supervisor::{ChildSpec, Setup, Supervisor, SupervisorOptions},
    wire,
};
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, HashMap},
    env,
    ffi::OsString,
    os::fd::RawFd,
    panic::AssertUnwindSafe,
    path::{Path, PathBuf},
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    signal::unix::{SignalKind, signal},
    sync::{Notify, mpsc, oneshot},
    task::{JoinHandle, LocalSet},
};

const NODES: [&str; 3] = ["1", "2", "3"];

fn err(msg: impl Into<String>) -> Error {
    Error::new(Code::SupervisorError, msg)
}

fn send_err(error: std::io::Error) -> Error {
    Error::new(Code::SendError, error.to_string())
}

fn endpoints(role: &str) -> (String, String) {
    (format!("gate-{role}"), format!("{role}-gate"))
}

fn env_u64(name: &str) -> Result<Option<u64>> {
    match env::var(name) {
        Err(env::VarError::NotPresent) => Ok(None),
        Ok(v) => v
            .parse::<u64>()
            .map(Some)
            .map_err(|_| Error::new(Code::ArgumentIllegal, format!("invalid {name}"))),
        Err(_) => Err(Error::new(Code::ArgumentIllegal, format!("invalid {name}"))),
    }
}

fn proc_options() -> Result<monsterxt::proc::Options> {
    let mut opts = monsterxt::proc::Options::default();
    if let Some(v) = env_u64("MONSTERXT_ELECTION_TIMEOUT")? {
        opts.protocol.election_timeout = std::time::Duration::from_millis(v);
    }
    if let Some(v) = env_u64("MONSTERXT_APPEND_TIMEOUT")? {
        opts.protocol.append_timeout = std::time::Duration::from_millis(v);
    }
    if let Some(v) = env_u64("MONSTERXT_REPAIR_TIMEOUT")? {
        opts.protocol.repair.timeout = std::time::Duration::from_millis(v);
    }
    if let Some(v) = env_u64("MONSTERXT_REPAIR_PAGES")? {
        opts.protocol.repair.pages = v as u32;
    }
    if let Some(v) = env_u64("MONSTERXT_KEEP_TARGET")?
        && let Some(keep) = opts.protocol.keep.as_mut()
    {
        keep.target = v as i64;
    }
    if let Some(v) = env_u64("MONSTERXT_KEEP_TRIGGER")?
        && let Some(keep) = opts.protocol.keep.as_mut()
    {
        keep.trigger = v as i64;
    }
    Ok(opts)
}

fn gate_options() -> Result<GateOptions> {
    let mut opts = GateOptions::default();
    if env::var("MONSTERXT_CLOCK").as_deref() == Ok("0") {
        opts.max_samples = 0;
        opts.clock_sync_interval = Duration::ZERO;
    }
    if let Some(v) = env_u64("MONSTERXT_LOCAL_TIMEOUT")? {
        opts.local_timeout = Duration::from_millis(v);
    }
    if let Some(v) = env_u64("MONSTERXT_APPLY_TIMEOUT")? {
        opts.apply_timeout = Some(Duration::from_millis(v));
    }
    Ok(opts)
}

fn peers(default_port: u16) -> Result<BTreeMap<String, TcpPeer>> {
    let base: u16 = env::var("MONSTERXT_BASE_PORT")
        .unwrap_or_else(|_| default_port.to_string())
        .parse()
        .map_err(|_| err("MONSTERXT_BASE_PORT must be a TCP port"))?;
    NODES
        .iter()
        .enumerate()
        .map(|(index, id)| {
            let port = base
                .checked_add(index as u16)
                .ok_or_else(|| err("TCP port overflow"))?;
            Ok((
                (*id).to_owned(),
                TcpPeer {
                    host: "127.0.0.1".into(),
                    port,
                },
            ))
        })
        .collect()
}

// --- Zero-copy repair frame spy ---

fn decode_rpc(frame: &[u8]) -> Option<Rpc> {
    let width = wire::frame_bytes();
    if frame.len() <= width {
        return None;
    }
    let payload = &frame[width..];
    if peer::is_gate_peer(payload) {
        return None;
    }
    peer::decode(payload).ok().map(|env| env.message.rpc)
}

#[derive(Default, Clone, Serialize)]
struct RttSummary {
    count: usize,
    mean_ms: f64,
    p50_ms: f64,
    p95_ms: f64,
    p99_ms: f64,
    max_ms: f64,
    total_ms: f64,
}

fn summarize_rtts(samples: &[f64]) -> RttSummary {
    if samples.is_empty() {
        return RttSummary::default();
    }
    let mut s = samples.to_vec();
    s.sort_by(|a, b| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal));
    let n = s.len();
    let total: f64 = s.iter().sum();
    let pct = |p: usize| s[(n * p).div_ceil(100).saturating_sub(1)];
    RttSummary {
        count: n,
        mean_ms: total / n as f64,
        p50_ms: pct(50),
        p95_ms: pct(95),
        p99_ms: pct(99),
        max_ms: s[n - 1],
        total_ms: total,
    }
}

#[derive(Clone, Copy)]
enum PendingKind {
    Status,
    Db1,
    Ram,
    Installed,
}

struct TelemetryInner {
    origin: Instant,
    attempt: usize,
    kill_ms: Option<f64>,
    setup_ms: Option<f64>,
    open_ms: Option<f64>,
    first_repair_req_ms: Option<f64>,
    first_status_req_ms: Option<f64>,
    status_ready_ms: Option<f64>,
    db1_pages: u32,
    ram_size: usize,
    db1_first_req_ms: Option<f64>,
    db1_last_reply_ms: Option<f64>,
    db1_bytes: usize,
    db1_rtts: Vec<f64>,
    ram_first_req_ms: Option<f64>,
    ram_last_reply_ms: Option<f64>,
    ram_bytes: usize,
    ram_rtts: Vec<f64>,
    installed_req_ms: Option<f64>,
    installed_ack_ms: Option<f64>,
    first_post_repair_sync_ms: Option<f64>,
    caught_up_sync_ms: Option<f64>,
    pending: HashMap<u64, (PendingKind, Instant)>,
    errors: Vec<String>,
    warnings: Vec<String>,
    peak_tree_rss_bytes: u64,
}

impl TelemetryInner {
    fn new() -> Self {
        Self {
            origin: Instant::now(),
            attempt: 0,
            kill_ms: None,
            setup_ms: None,
            open_ms: None,
            first_repair_req_ms: None,
            first_status_req_ms: None,
            status_ready_ms: None,
            db1_pages: 0,
            ram_size: 0,
            db1_first_req_ms: None,
            db1_last_reply_ms: None,
            db1_bytes: 0,
            db1_rtts: Vec::new(),
            ram_first_req_ms: None,
            ram_last_reply_ms: None,
            ram_bytes: 0,
            ram_rtts: Vec::new(),
            installed_req_ms: None,
            installed_ack_ms: None,
            first_post_repair_sync_ms: None,
            caught_up_sync_ms: None,
            pending: HashMap::new(),
            errors: Vec::new(),
            warnings: Vec::new(),
            peak_tree_rss_bytes: 0,
        }
    }

    fn now_ms(&self) -> f64 {
        self.origin.elapsed().as_secs_f64() * 1000.0
    }

    fn reset_repair_window(&mut self, kill_ms: f64) {
        self.kill_ms = Some(kill_ms);
        self.setup_ms = None;
        self.open_ms = None;
        self.first_repair_req_ms = None;
        self.first_status_req_ms = None;
        self.status_ready_ms = None;
        self.db1_pages = 0;
        self.ram_size = 0;
        self.db1_first_req_ms = None;
        self.db1_last_reply_ms = None;
        self.db1_bytes = 0;
        self.db1_rtts.clear();
        self.ram_first_req_ms = None;
        self.ram_last_reply_ms = None;
        self.ram_bytes = 0;
        self.ram_rtts.clear();
        self.installed_req_ms = None;
        self.installed_ack_ms = None;
        self.first_post_repair_sync_ms = None;
        self.caught_up_sync_ms = None;
        self.pending.clear();
    }

    fn on_outgoing(&mut self, frame: &[u8]) {
        if self.kill_ms.is_none() {
            return;
        }
        let Some(rpc) = decode_rpc(frame) else {
            return;
        };
        let now = Instant::now();
        let now_ms = self.now_ms();
        match rpc {
            Rpc::RepairRequest { .. } => {
                self.first_repair_req_ms.get_or_insert(now_ms);
            }
            Rpc::RepairStatus { cid, .. } => {
                self.first_status_req_ms.get_or_insert(now_ms);
                self.pending.insert(cid, (PendingKind::Status, now));
            }
            Rpc::RepairRead { cid, source, .. } => match source {
                RepairSource::Db1 => {
                    self.db1_first_req_ms.get_or_insert(now_ms);
                    self.pending.insert(cid, (PendingKind::Db1, now));
                }
                RepairSource::Ram => {
                    self.ram_first_req_ms.get_or_insert(now_ms);
                    self.pending.insert(cid, (PendingKind::Ram, now));
                }
            },
            Rpc::RepairInstalled { cid, .. } => {
                self.installed_req_ms.get_or_insert(now_ms);
                self.pending.insert(cid, (PendingKind::Installed, now));
            }
            _ => {}
        }
    }

    fn on_incoming(&mut self, frame: &[u8]) -> bool {
        if self.kill_ms.is_none() || self.pending.is_empty() {
            return false;
        }
        let Some(Rpc::Ack { cid, fields, .. }) = decode_rpc(frame) else {
            return false;
        };
        let Some((kind, started)) = self.pending.remove(&cid) else {
            return false;
        };
        let now_ms = self.now_ms();
        let rtt_ms = started.elapsed().as_secs_f64() * 1000.0;
        match kind {
            PendingKind::Status => {
                if fields.ready == Some(true) {
                    self.status_ready_ms.get_or_insert(now_ms);
                    if let Some(p) = fields.db1_pages {
                        self.db1_pages = p;
                    }
                    if let Some(r) = fields.ram_size {
                        self.ram_size = r;
                    }
                }
                false
            }
            PendingKind::Db1 => {
                self.db1_last_reply_ms = Some(now_ms);
                self.db1_bytes += frame.len();
                self.db1_rtts.push(rtt_ms);
                false
            }
            PendingKind::Ram => {
                self.ram_last_reply_ms = Some(now_ms);
                self.ram_bytes += frame.len();
                self.ram_rtts.push(rtt_ms);
                false
            }
            PendingKind::Installed => {
                self.installed_ack_ms.get_or_insert(now_ms);
                true
            }
        }
    }

    fn snapshot(&self) -> serde_json::Value {
        let diff = |a: Option<f64>, b: Option<f64>| match (a, b) {
            (Some(s), Some(e)) => Some(e - s),
            _ => None,
        };
        let db1_dur = diff(self.db1_first_req_ms, self.db1_last_reply_ms);
        let ram_dur = diff(self.ram_first_req_ms, self.ram_last_reply_ms);
        json!({
            "attempt": self.attempt,
            "kill_to_setup_ms": diff(self.kill_ms, self.setup_ms),
            "setup_to_open_ms": diff(self.setup_ms, self.open_ms),
            "open_to_repair_req_ms": diff(self.open_ms, self.first_repair_req_ms),
            "req_to_status_ready_ms": diff(self.first_repair_req_ms, self.status_ready_ms),
            "db1_pages": self.db1_pages,
            "db1_bytes": self.db1_bytes,
            "db1_dur_ms": db1_dur,
            "db1_rtt": summarize_rtts(&self.db1_rtts),
            "ram_size": self.ram_size,
            "ram_bytes": self.ram_bytes,
            "ram_dur_ms": ram_dur,
            "ram_rtt": summarize_rtts(&self.ram_rtts),
            "ram_end_to_installed_req_ms": diff(self.ram_last_reply_ms, self.installed_req_ms),
            "installed_rtt_ms": diff(self.installed_req_ms, self.installed_ack_ms),
            "installed_to_caught_up_ms": diff(self.installed_ack_ms, self.caught_up_sync_ms),
            "kill_to_installed_ack_ms": diff(self.kill_ms, self.installed_ack_ms),
            "total_vuln_ms": diff(self.kill_ms, self.caught_up_sync_ms),
            "peak_tree_rss_bytes": self.peak_tree_rss_bytes,
            "errors": self.errors,
            "warnings": self.warnings,
        })
    }
}

// --- Process tree RSS + apply child PID lookup (Linux /proc) ---

#[cfg(target_os = "linux")]
fn list_direct_children(pid: u32) -> Vec<u32> {
    let mut out = Vec::new();
    let path = format!("/proc/{pid}/task/{pid}/children");
    if let Ok(text) = std::fs::read_to_string(&path) {
        for tok in text.split_whitespace() {
            if let Ok(cpid) = tok.parse::<u32>() {
                out.push(cpid);
            }
        }
    }
    out
}

#[cfg(not(target_os = "linux"))]
fn list_direct_children(_pid: u32) -> Vec<u32> {
    Vec::new()
}

#[cfg(target_os = "linux")]
fn read_proc_status_kb(pid: u32, key: &str) -> u64 {
    let Ok(text) = std::fs::read_to_string(format!("/proc/{pid}/status")) else {
        return 0;
    };
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix(key)
            && let Some(num) = rest.split_whitespace().next()
            && let Ok(kb) = num.parse::<u64>()
        {
            return kb * 1024;
        }
    }
    0
}

#[cfg(not(target_os = "linux"))]
fn read_proc_status_kb(_pid: u32, _key: &str) -> u64 {
    0
}

fn current_tree_rss_bytes() -> (u64, u64) {
    let me = std::process::id();
    let mut pids = vec![me];
    pids.extend(list_direct_children(me));
    let rss: u64 = pids.iter().map(|&p| read_proc_status_kb(p, "VmRSS:")).sum();
    let hwm: u64 = pids.iter().map(|&p| read_proc_status_kb(p, "VmHWM:")).sum();
    (rss, hwm)
}

#[cfg(target_os = "linux")]
fn find_child_by_role(role: &str) -> Option<u32> {
    let me = std::process::id();
    for cpid in list_direct_children(me) {
        if let Ok(raw) = std::fs::read(format!("/proc/{cpid}/cmdline")) {
            let parts: Vec<&[u8]> = raw.split(|&b| b == 0).collect();
            if parts.get(1) == Some(&role.as_bytes()) {
                return Some(cpid);
            }
        }
    }
    None
}

#[cfg(not(target_os = "linux"))]
fn find_child_by_role(_role: &str) -> Option<u32> {
    None
}

// --- Child roles (`procA`, `procB`, `apply`) ---

struct ChildArgs {
    id: String,
    wasm_path: PathBuf,
    namespace: IpcNamespace,
    parent_fd: RawFd,
}

impl ChildArgs {
    fn parse() -> Result<Self> {
        let args: Vec<_> = env::args().skip(2).collect();
        if args.len() != 5 || !NODES.contains(&args[0].as_str()) {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "expected role nodeId wasmPath ipcDirectory ipcPrefix parentFd",
            ));
        }
        Ok(Self {
            id: args[0].clone(),
            wasm_path: args[1].clone().into(),
            namespace: IpcNamespace {
                directory: args[2].clone().into(),
                prefix: args[3].clone(),
            },
            parent_fd: args[4]
                .parse()
                .map_err(|_| Error::new(Code::ArgumentIllegal, "invalid parent descriptor"))?,
        })
    }
}

fn child_endpoint(args: &ChildArgs, role: &str) -> Result<IpcEndpoint> {
    let (to_child, to_gate) = endpoints(role);
    unsafe {
        IpcEndpoint::from_inherited(
            &to_child,
            &to_gate,
            IpcOptions {
                namespace: Some(args.namespace.clone()),
                ..IpcOptions::default()
            },
            4,
        )
    }
    .map_err(Error::from)
}

async fn run_proc(role: ProcRole) -> Result<()> {
    let args = ChildArgs::parse()?;
    let parent = unsafe { ParentLifetime::from_inherited(args.parent_fd)? };
    let mut ipc = child_endpoint(&args, role.as_str())?;
    let sender = ipc.sender();
    let local_send: SendFrame = Box::new(move |_, frame| sender.send(frame).map_err(send_err));
    let nodes = NODES.iter().map(|id| (*id).into()).collect();
    let proc = Proc::new(role, &args.id, nodes, local_send, proc_options()?)?;
    let id = args.id.clone();
    let role_name = role.as_str();
    let mut repair_exit_scheduled = false;
    proc.diagnostics.on_error(move |error| {
        eprintln!("{id}/{role_name}: {error}");
        if matches!(
            error.code,
            Some(
                Code::RepairNoQuorum
                    | Code::RepairOutside
                    | Code::RepairNoRepl
                    | Code::RepairOutcomeTimeout
            )
        ) {
            if !repair_exit_scheduled {
                repair_exit_scheduled = true;
                tokio::task::spawn_local(async {
                    tokio::time::sleep(Duration::from_secs(5)).await;
                    std::process::exit(1);
                });
            }
        } else {
            std::process::exit(1);
        }
    });
    ipc.ready().await?;
    let (incoming, receiver) = mpsc::channel(64);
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
        result = owner => result,
        result = network => result,
        result = parent.closed() => {
            result?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

async fn run_apply() -> Result<()> {
    let args = ChildArgs::parse()?;
    let parent = unsafe { ParentLifetime::from_inherited(args.parent_fd)? };
    let mut ipc = child_endpoint(&args, "apply")?;
    let sender = ipc.sender();
    let local_send: SendFrame = Box::new(move |_, frame| sender.send(frame).map_err(send_err));
    let wasm = std::fs::read(&args.wasm_path)?;
    let apply = Apply::wasm(&args.id, &wasm)?;
    let id = args.id.clone();
    apply.diagnostics().on_error(move |error| {
        eprintln!("{id}/apply: {error}");
        std::process::exit(1);
    });
    ipc.ready().await?;
    let (incoming, receiver) = mpsc::channel(64);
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
        result = owner => result,
        result = network => result,
        result = parent.closed() => {
            result?;
            Err(Error::new(Code::NodeNotOpen, "supervisor parent exited"))
        }
    }
}

// --- Supervisor Setup with Telemetry Spy ---

async fn build_setup(
    id: String,
    wasm_path: PathBuf,
    default_port: u16,
    gate_opts: GateOptions,
    telemetry: Rc<RefCell<TelemetryInner>>,
    sync_notify: Rc<Notify>,
) -> Result<Setup> {
    {
        let mut t = telemetry.borrow_mut();
        t.attempt += 1;
        if t.kill_ms.is_some() && t.setup_ms.is_none() {
            t.setup_ms = Some(t.now_ms());
        }
    }
    let directory = tempfile::Builder::new()
        .prefix("mxt-rep-")
        .tempdir_in("/tmp")?;
    let mut entropy = [0u8; 8];
    getrandom::fill(&mut entropy).map_err(|e| err(e.to_string()))?;
    let suffix: String = entropy.iter().map(|b| format!("{b:02x}")).collect();
    let namespace = IpcNamespace {
        directory: directory.path().to_owned(),
        prefix: format!("mxtr{suffix}_"),
    };
    let mut tcp = TcpCluster::open(&id, peers(default_port)?, TcpOptions::default()).await?;
    let tcp_sender = tcp.sender();
    let diag_id = id.clone();
    let t_tcp_err = telemetry.clone();
    tcp.on_error(move |error| {
        eprintln!("{diag_id}/tcp: {error}");
        t_tcp_err.borrow_mut().errors.push(format!("tcp: {error}"));
    });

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
        let executable = env::current_exe()?;
        let mut children = Vec::new();
        for role in COMPONENTS {
            let args = vec![
                OsString::from(&id),
                wasm_path.as_os_str().to_owned(),
                namespace.directory.as_os_str().to_owned(),
                OsString::from(&namespace.prefix),
                OsString::from("3"),
            ];
            let mut child = ChildSpec::new(&executable)
                .args(args)
                .fd_mapping(lifetime.child_reader()?, 3);
            let descriptors = child_descriptors.remove(role).unwrap();
            for (index, fd) in descriptors.into_iter().enumerate() {
                child = child.fd_mapping(fd, 4 + index as i32);
            }
            children.push(child);
        }
        let children: [ChildSpec; 3] = children
            .try_into()
            .map_err(|_| err("expected three child roles"))?;
        let remote = tcp_sender.clone();
        let t_out = telemetry.clone();
        let send: SendFrame = Box::new(move |to, frame| {
            t_out.borrow_mut().on_outgoing(&frame);
            remote.send(to, frame).map(|_| ()).map_err(send_err)
        });
        let local = senders.clone();
        let local_send: SendFrame = Box::new(move |to, frame| {
            let sender = local
                .get(to)
                .ok_or_else(|| Error::new(Code::SendError, "unknown local destination"))?;
            sender.send(frame).map_err(send_err)
        });
        let nodes = NODES.iter().map(|s| (*s).to_owned()).collect();
        let (gate, driver) = Gate::new(&id, nodes, send, local_send, gate_opts)?;
        let diag_id2 = id.clone();
        let t_gate_err = telemetry.clone();
        gate.on_error(move |error| {
            eprintln!("{diag_id2}/gate: {error}");
            t_gate_err
                .borrow_mut()
                .errors
                .push(format!("gate: {error}"));
        });
        let t_gate_warn = telemetry.clone();
        gate.on_warn(move |warning| {
            t_gate_warn.borrow_mut().warnings.push(format!("{warning}"));
        });
        Ok((endpoints_list, senders, lifetime, children, gate, driver))
    })();

    let (endpoints_list, senders, lifetime, children, gate, driver) = match construction {
        Ok(res) => res,
        Err(failure) => {
            let _ = tcp.close().await;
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
            if let Err(error) = endpoint.ready().await {
                let error = send_err(error);
                let _ = ready.send(Err(error.clone()));
                if !stopping.get() {
                    eprintln!("{id}/{role}/ipc: {error}");
                    let _ = failed.send(error);
                }
                return;
            }
            let _ = ready.send(Ok(()));
            let result = async {
                loop {
                    let frame = endpoint.recv().await.map_err(send_err)?;
                    gate.on_receive(frame, Some(role))?;
                }
                #[allow(unreachable_code)]
                Ok::<(), Error>(())
            }
            .await;
            if let Err(error) = result
                && !stopping.get()
            {
                eprintln!("{id}/{role}/ipc: {error}");
                let _ = failed.send(error);
            }
        }));
    }

    let net_gate = gate.clone();
    let net_failed = failed.clone();
    let net_stopping = stopping.clone();
    let net_id = id.clone();
    let t_in = telemetry.clone();
    let notify_in = sync_notify.clone();
    let network = tokio::task::spawn_local(async move {
        loop {
            match tcp.recv().await {
                Ok(Some(frame)) => {
                    if t_in.borrow_mut().on_incoming(&frame) {
                        notify_in.notify_waiters();
                    }
                    if let Err(error) = net_gate.on_receive(frame, None) {
                        if !net_stopping.get() {
                            eprintln!("{net_id}/tcp: {error}");
                            let _ = net_failed.send(error);
                        }
                        break;
                    }
                }
                Ok(None) => break,
                Err(error) => {
                    if !net_stopping.get() {
                        let _ = net_failed.send(send_err(error));
                    }
                    break;
                }
            }
        }
        tcp
    });

    let drv_failed = failed.clone();
    let drv_id = id.clone();
    let driver = tokio::task::spawn_local(async move {
        if let Err(panic) = AssertUnwindSafe(driver.run()).catch_unwind().await {
            let msg = if let Some(m) = panic.downcast_ref::<&str>() {
                (*m).to_owned()
            } else if let Some(m) = panic.downcast_ref::<String>() {
                m.clone()
            } else {
                "Gate driver panicked".into()
            };
            eprintln!("{drv_id}/gate: {msg}");
            let _ = drv_failed.send(Error::new(Code::MonsterIllegal, msg));
        }
    });

    drop(failed);
    let setup = Setup::new(gate, children)
        .ready(move |_| async move {
            for wait in readiness {
                wait.await.map_err(|_| err("IPC readiness task ended"))??;
            }
            Ok(())
        })
        .failed(async move {
            let error = failure
                .recv()
                .await
                .unwrap_or_else(|| err("transport tasks ended"));
            Err(error)
        })
        .stop(move || {
            stopping.set(true);
            tcp_sender.stop();
            for sender in senders.values() {
                sender.stop();
            }
            Ok(())
        })
        .cleanup(move || async move {
            let mut cleanup_err = None;
            for pump in pumps {
                if let Err(e) = pump.await {
                    cleanup_err.get_or_insert_with(|| err(e.to_string()));
                }
            }
            match network.await {
                Ok(mut tcp) => {
                    if let Err(e) = tcp.close().await {
                        cleanup_err.get_or_insert_with(|| Error::from(e));
                    }
                }
                Err(e) => {
                    cleanup_err.get_or_insert_with(|| err(e.to_string()));
                }
            }
            driver.abort();
            if let Err(e) = driver.await
                && !e.is_cancelled()
            {
                cleanup_err.get_or_insert_with(|| err(e.to_string()));
            }
            drop(lifetime);
            if let Err(e) = cleanup_namespace(&namespace) {
                cleanup_err.get_or_insert_with(|| Error::from(e));
                let _ = directory.keep();
            } else if let Err(e) = directory.close() {
                cleanup_err.get_or_insert_with(|| Error::from(e));
            }
            cleanup_err.map_or(Ok(()), Err)
        });

    Ok(setup)
}

// --- Workload helpers ---

fn make_command(sample: u64, cmd_bytes: usize) -> Bytes {
    let mut buf = vec![0u8; cmd_bytes.max(8)];
    buf[..8].copy_from_slice(&sample.to_le_bytes());
    Bytes::from(buf)
}

fn check_batch(
    run: &str,
    expected_run: &str,
    first_sample: u64,
    values: &[Bytes],
    batch_size: usize,
) -> Result<()> {
    if run != expected_run || values.len() != batch_size {
        return Err(err(format!(
            "unexpected run or batch length: run={run} expected={expected_run} len={}",
            values.len()
        )));
    }
    for (sample, val) in (first_sample..).zip(values.iter()) {
        let expected_sum = sample * (sample + 1) / 2;
        if val.as_ref() != expected_sum.to_le_bytes() {
            return Err(err(format!(
                "wrong guest sum at sample {sample}: expected {expected_sum}"
            )));
        }
    }
    Ok(())
}

struct ActiveWorkload {
    stop: Rc<Cell<bool>>,
    handle: JoinHandle<Result<serde_json::Value>>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum ControlRequest {
    Prefill {
        batches: usize,
        batch_size: usize,
        cmd_bytes: usize,
    },
    StartWorkload {
        hz: u64,
        batch_size: usize,
        cmd_bytes: usize,
    },
    StopWorkload,
    CrashApply,
    WaitRepaired {
        min_seq: i64,
        expected_run: String,
        timeout_ms: u64,
    },
    Verify {
        cmd_seq: i64,
        expected_run: String,
    },
    Status,
}

async fn run_member(id: String, wasm_path: PathBuf) -> Result<()> {
    if !wasm_path.is_file() {
        return Err(err(format!("missing wasm file: {}", wasm_path.display())));
    }
    let gate_opts = gate_options()?;
    let telemetry = Rc::new(RefCell::new(TelemetryInner::new()));
    let current_gate: Rc<RefCell<Option<Gate>>> = Rc::new(RefCell::new(None));
    let last_sync_seq = Rc::new(Cell::new(0i64));
    let last_sync_run: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    let disagreed = Rc::new(Cell::new(false));
    let sync_notify = Rc::new(Notify::new());

    let t_setup = telemetry.clone();
    let snot_setup = sync_notify.clone();
    let id_setup = id.clone();
    let wasm_setup = wasm_path.clone();
    let gate_opts_setup = gate_opts.clone();
    let (supervisor, driver) = Supervisor::new(
        move || {
            build_setup(
                id_setup.clone(),
                wasm_setup.clone(),
                31500,
                gate_opts_setup.clone(),
                t_setup.clone(),
                snot_setup.clone(),
            )
        },
        SupervisorOptions {
            startup_timeout: Duration::from_secs(15),
            ..SupervisorOptions::default()
        },
    )?;

    let t_sup_err = telemetry.clone();
    supervisor.on_error(move |error| {
        eprintln!("supervisor: {error}");
        t_sup_err
            .borrow_mut()
            .errors
            .push(format!("supervisor: {error}"));
    });

    let cg = current_gate.clone();
    let t_open = telemetry.clone();
    let lseq = last_sync_seq.clone();
    let lrun = last_sync_run.clone();
    let dis = disagreed.clone();
    let snot = sync_notify.clone();
    supervisor.on_open(move |gate| {
        *cg.borrow_mut() = Some(gate.clone());
        {
            let mut t = t_open.borrow_mut();
            if t.kill_ms.is_some() && t.open_ms.is_none() {
                t.open_ms = Some(t.now_ms());
            }
        }
        let g2 = gate.clone();
        let lseq2 = lseq.clone();
        let lrun2 = lrun.clone();
        let dis2 = dis.clone();
        let snot2 = snot.clone();
        let t_sync = t_open.clone();
        let _ = gate.on(EventKind::Sync, move |event| {
            if let GateEvent::Sync {
                cmd_seq,
                quorum,
                disagree,
                ..
            } = event
            {
                lseq2.set(*cmd_seq);
                *lrun2.borrow_mut() = g2.status().run;
                if !quorum || !disagree.is_empty() {
                    dis2.set(true);
                }
                {
                    let mut t = t_sync.borrow_mut();
                    if t.kill_ms.is_some() && t.installed_ack_ms.is_some() {
                        let now = t.now_ms();
                        t.first_post_repair_sync_ms.get_or_insert(now);
                    }
                }
                snot2.notify_waiters();
            }
        });
    })?;

    // Background RSS sampler (every 50 ms) so peak RSS during donor snapshot pinning is captured accurately.
    let t_rss = telemetry.clone();
    let rss_sampler = tokio::task::spawn_local(async move {
        let mut tick = tokio::time::interval(Duration::from_millis(50));
        loop {
            tick.tick().await;
            let (rss, hwm) = current_tree_rss_bytes();
            let peak = rss.max(hwm);
            let mut t = t_rss.borrow_mut();
            if peak > t.peak_tree_rss_bytes {
                t.peak_tree_rss_bytes = peak;
            }
        }
    });

    let mut terminate = signal(SignalKind::terminate())?;
    let driver = tokio::task::spawn_local(driver.run());

    let serve = async {
        supervisor.open().await?;
        let gate0 = supervisor
            .gate()
            .ok_or_else(|| err("missing initial Gate"))?;
        gate0.await_leader().await?;
        let st = gate0.status();
        let initial_run = st.run.ok_or_else(|| err("missing run after election"))?;
        println!("{}", json!({"leader": st.leader, "run": initial_run}));

        let mut next_sample: u64 = 1;
        let mut active: Option<ActiveWorkload> = None;
        let mut lines = BufReader::new(tokio::io::stdin()).lines();

        while let Some(line) = lines.next_line().await? {
            if line.trim().is_empty() {
                continue;
            }
            let req: ControlRequest =
                serde_json::from_str(&line).map_err(|e| err(e.to_string()))?;
            match req {
                ControlRequest::Prefill {
                    batches,
                    batch_size,
                    cmd_bytes,
                } => {
                    let gate = current_gate
                        .borrow()
                        .clone()
                        .ok_or_else(|| err("missing gate"))?;
                    if gate.status().state != State::Leader {
                        return Err(err("prefill must run on leader"));
                    }
                    let expected_run = gate.status().run.ok_or_else(|| err("missing run"))?;
                    let started = Instant::now();
                    let mut last_seq = 0i64;
                    let mut pending = FuturesUnordered::new();
                    let mut submitted = 0usize;
                    while submitted < batches || !pending.is_empty() {
                        while submitted < batches && pending.len() < 8 {
                            let first = next_sample;
                            next_sample += batch_size as u64;
                            submitted += 1;
                            let inputs: Vec<Bytes> = (first..first + batch_size as u64)
                                .map(|s| make_command(s, cmd_bytes))
                                .collect();
                            let op = gate.append_batch(inputs);
                            pending.push(async move {
                                let (run, seq, vals) = op.await?;
                                Ok::<_, Error>((first, run, seq, vals))
                            });
                        }
                        if let Some(res) = pending.next().await {
                            let (first, run, seq, vals) = res?;
                            check_batch(&run, &expected_run, first, &vals, batch_size)?;
                            last_seq = last_seq.max(seq);
                        }
                    }
                    println!(
                        "{}",
                        json!({
                            "prefilled_batches": batches,
                            "last_cmd_seq": last_seq,
                            "elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
                        })
                    );
                }
                ControlRequest::StartWorkload {
                    hz,
                    batch_size,
                    cmd_bytes,
                } => {
                    if active.is_some() {
                        return Err(err("workload already running"));
                    }
                    let gate = current_gate
                        .borrow()
                        .clone()
                        .ok_or_else(|| err("missing gate"))?;
                    if gate.status().state != State::Leader {
                        return Err(err("workload must run on leader"));
                    }
                    let expected_run = gate.status().run.ok_or_else(|| err("missing run"))?;
                    let stop = Rc::new(Cell::new(false));
                    let stop_bg = stop.clone();
                    let start_sample = next_sample;
                    let handle = tokio::task::spawn_local(async move {
                        let period = Duration::from_micros((1_000_000u64 / hz.max(1)).max(100));
                        let mut ticker = tokio::time::interval(period);
                        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                        let started = Instant::now();
                        let mut sample = start_sample;
                        let mut pending = FuturesUnordered::new();
                        let mut latencies = Vec::new();
                        let mut failed_batches = 0usize;
                        let mut last_seq = 0i64;
                        let mut last_err: Option<String> = None;

                        loop {
                            if stop_bg.get() && pending.is_empty() {
                                break;
                            }
                            tokio::select! {
                                _ = ticker.tick(), if !stop_bg.get() && pending.len() < 4 => {
                                    let first = sample;
                                    sample += batch_size as u64;
                                    let inputs: Vec<Bytes> = (first..first + batch_size as u64)
                                        .map(|s| make_command(s, cmd_bytes))
                                        .collect();
                                    let t0 = Instant::now();
                                    let op = gate.append_batch(inputs);
                                    pending.push(async move {
                                        let res = op.await;
                                        (first, t0.elapsed().as_secs_f64() * 1000.0, res)
                                    });
                                }
                                Some((first, lat_ms, res)) = pending.next(), if !pending.is_empty() => {
                                    match res {
                                        Ok((run, seq, vals)) => {
                                            if let Err(e) = check_batch(&run, &expected_run, first, &vals, batch_size) {
                                                failed_batches += 1;
                                                last_err = Some(e.to_string());
                                            } else {
                                                latencies.push(lat_ms);
                                                last_seq = last_seq.max(seq);
                                            }
                                        }
                                        Err(e) => {
                                            failed_batches += 1;
                                            last_err = Some(e.to_string());
                                        }
                                    }
                                }
                                else => break,
                            }
                        }
                        let elapsed = started.elapsed().as_secs_f64();
                        let completed_batches = latencies.len();
                        let completed_commands = completed_batches * batch_size;
                        Ok(json!({
                            "next_sample": sample,
                            "elapsed_secs": elapsed,
                            "completed_batches": completed_batches,
                            "completed_commands": completed_commands,
                            "failed_batches": failed_batches,
                            "last_error": last_err,
                            "achieved_hz": completed_batches as f64 / elapsed.max(1e-6),
                            "commands_per_sec": completed_commands as f64 / elapsed.max(1e-6),
                            "latency": summarize_rtts(&latencies),
                            "last_cmd_seq": last_seq,
                        }))
                    });
                    active = Some(ActiveWorkload { stop, handle });
                    println!("{}", json!({"workload_started": true}));
                }
                ControlRequest::StopWorkload => {
                    let w = active
                        .take()
                        .ok_or_else(|| err("no active workload to stop"))?;
                    w.stop.set(true);
                    let stats = w.handle.await.map_err(|e| err(e.to_string()))??;
                    if let Some(ns) = stats.get("next_sample").and_then(|v| v.as_u64()) {
                        next_sample = ns;
                    }
                    println!("{}", stats);
                }
                ControlRequest::CrashApply => {
                    let pid = find_child_by_role("apply")
                        .ok_or_else(|| err("could not locate apply child PID"))?;
                    last_sync_seq.set(0);
                    *last_sync_run.borrow_mut() = None;
                    let kill_ms = {
                        let mut t = telemetry.borrow_mut();
                        let now = t.now_ms();
                        t.reset_repair_window(now);
                        now
                    };
                    let rc = unsafe { libc::kill(pid as libc::pid_t, libc::SIGKILL) };
                    if rc != 0 {
                        return Err(err(format!(
                            "SIGKILL({pid}) failed: {}",
                            std::io::Error::last_os_error()
                        )));
                    }
                    println!("{}", json!({"killed_pid": pid, "kill_ms": kill_ms}));
                }
                ControlRequest::WaitRepaired {
                    min_seq,
                    expected_run,
                    timeout_ms,
                } => {
                    let target_attempt = telemetry.borrow().attempt.max(1) + 1;
                    let res = tokio::time::timeout(Duration::from_millis(timeout_ms), async {
                        loop {
                            let cur_attempt = telemetry.borrow().attempt;
                            let cur_seq = last_sync_seq.get();
                            let cur_run = last_sync_run.borrow().clone();
                            let installed = telemetry.borrow().installed_ack_ms;
                            let post_sync = telemetry.borrow().first_post_repair_sync_ms;
                            let gate_run =
                                current_gate.borrow().as_ref().and_then(|g| g.status().run);
                            let done = if min_seq == 0 {
                                cur_attempt >= target_attempt
                                    && installed.is_some()
                                    && gate_run.as_deref() == Some(expected_run.as_str())
                            } else {
                                cur_attempt >= target_attempt
                                    && installed.is_some()
                                    && post_sync.is_some()
                                    && cur_seq >= min_seq
                                    && cur_run.as_deref() == Some(expected_run.as_str())
                            };
                            if done {
                                let mut t = telemetry.borrow_mut();
                                let now = t.now_ms();
                                t.caught_up_sync_ms.get_or_insert(if min_seq == 0 {
                                    installed.unwrap_or(now)
                                } else {
                                    now
                                });
                                break;
                            }
                            sync_notify.notified().await;
                        }
                    })
                    .await;
                    if res.is_err() {
                        let snap = telemetry.borrow().snapshot();
                        return Err(err(format!(
                            "wait_repaired timed out (attempt={} seq={} run={:?} snap={})",
                            telemetry.borrow().attempt,
                            last_sync_seq.get(),
                            last_sync_run.borrow().clone(),
                            snap
                        )));
                    }
                    let snap = telemetry.borrow().snapshot();
                    println!(
                        "{}",
                        json!({
                            "repaired": true,
                            "last_sync_seq": last_sync_seq.get(),
                            "run": last_sync_run.borrow().clone(),
                            "disagreed": disagreed.get(),
                            "telemetry": snap,
                        })
                    );
                }
                ControlRequest::Verify {
                    cmd_seq,
                    expected_run,
                } => {
                    tokio::time::timeout(Duration::from_secs(15), async {
                        loop {
                            if last_sync_seq.get() >= cmd_seq
                                && last_sync_run.borrow().as_deref() == Some(expected_run.as_str())
                            {
                                break;
                            }
                            sync_notify.notified().await;
                        }
                    })
                    .await
                    .map_err(|_| {
                        err(format!(
                            "verify timeout: got seq={} run={:?}, expected seq>={cmd_seq} run={expected_run}",
                            last_sync_seq.get(),
                            last_sync_run.borrow().clone()
                        ))
                    })?;
                    if disagreed.get() {
                        return Err(err("member observed SYNC disagreement"));
                    }
                    println!(
                        "{}",
                        json!({
                            "verified": last_sync_seq.get(),
                            "run": last_sync_run.borrow().clone(),
                            "peak_tree_rss_bytes": telemetry.borrow().peak_tree_rss_bytes,
                        })
                    );
                }
                ControlRequest::Status => {
                    let st = current_gate.borrow().as_ref().map(Gate::status);
                    println!(
                        "{}",
                        json!({
                            "leader": st.as_ref().and_then(|s| s.leader.clone()),
                            "run": st.as_ref().and_then(|s| s.run.clone()),
                            "last_sync_seq": last_sync_seq.get(),
                            "disagreed": disagreed.get(),
                            "telemetry": telemetry.borrow().snapshot(),
                        })
                    );
                }
            }
        }
        if let Some(w) = active.take() {
            w.stop.set(true);
            let _ = w.handle.await;
        }
        Ok::<(), Error>(())
    };

    let result = tokio::select! {
        r = serve => r,
        _ = terminate.recv() => Ok(()),
    };
    rss_sampler.abort();
    let closed = supervisor.close(true).await;
    let _ = driver.await;
    result.and(closed)
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    match args.get(1).map(String::as_str) {
        Some("write-wasm") => {
            let ram_mib: usize = args
                .get(2)
                .ok_or_else(|| err("usage: write-wasm <ram_mib> <out_path>"))?
                .parse()
                .map_err(|_| err("invalid ram_mib"))?;
            let out_path = Path::new(
                args.get(3)
                    .ok_or_else(|| err("usage: write-wasm <ram_mib> <out_path>"))?,
            );
            let bytes = guest::build_guest_wasm(ram_mib);
            // Validate with wasmtime immediately so any bytecode issue fails fast.
            let program = Program::compile(&bytes).map_err(|e| err(e.to_string()))?;
            let mut reactor = program.instantiate(None).map_err(|e| err(e.to_string()))?;
            assert_eq!(reactor.memory_size(), ram_mib * 1024 * 1024);
            let mut sample = vec![0u8; 128];
            sample[..8].copy_from_slice(&1u64.to_le_bytes());
            let out = reactor
                .step(&sample, 1, 0)
                .map_err(|e| err(e.to_string()))?;
            assert_eq!(out, 1u64.to_le_bytes());
            if let Some(parent) = out_path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            std::fs::write(out_path, &bytes)?;
            println!(
                "{}",
                json!({"wasm": out_path.display().to_string(), "ram_mib": ram_mib, "bytes": bytes.len()})
            );
            Ok(())
        }
        Some("procA") => LocalSet::new().run_until(run_proc(ProcRole::A)).await,
        Some("procB") => LocalSet::new().run_until(run_proc(ProcRole::B)).await,
        Some("apply") => LocalSet::new().run_until(run_apply()).await,
        Some("member") => {
            let id = args
                .get(2)
                .ok_or_else(|| err("usage: member <id> <wasm_path>"))?
                .clone();
            let wasm_path = PathBuf::from(
                args.get(3)
                    .ok_or_else(|| err("usage: member <id> <wasm_path>"))?,
            );
            LocalSet::new().run_until(run_member(id, wasm_path)).await
        }
        _ => Err(err(
            "expected subcommand: write-wasm | member | procA | procB | apply",
        )),
    }
}
