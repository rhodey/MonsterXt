use crate::{
    protocol::FaultInject,
    superlink::{DisconnectReason, SuperLink, SuperLinkTasks},
};
use bytes::Bytes;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    env,
    fs::{File, OpenOptions},
    future::Future,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    path::{Path, PathBuf},
    rc::Rc,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{
    runtime::Runtime,
    sync::Notify,
    task::{JoinError, JoinHandle},
};

pub const NODES: [&str; 3] = ["1", "2", "3"];
pub const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(10);
pub const CRASH_LOOP_MAX_ATTEMPTS: usize = 6;
pub const WORKER_DRAIN_DELAY: Duration = Duration::from_millis(150);

// Nested parent shutdown budget (sits inside super-node's 2000 ms SIGTERM wait & 2200 ms EOF grace):
// - On normal close: <= 1200 ms close + <= 150 ms driver join + 100 ms link drain
//   + <= 150 ms emergency worker reap + <= 150 ms runtime = <= 1750 ms (< 1800 ms hard fence).
// - On close timeout: 1200 ms close + immediate driver abort + 100 ms link drain
//   + <= 150 ms emergency worker reap + <= 150 ms runtime = <= 1600 ms.
// Backed by an 1800 ms OS-level hard self-fence.
pub const PARENT_CLOSE_TIMEOUT: Duration = Duration::from_millis(1200);
pub const PARENT_DRIVER_TIMEOUT: Duration = Duration::from_millis(150);
pub const PARENT_LINK_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
pub const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(150);
pub const PARENT_HARD_SHUTDOWN_DEADLINE: Duration = Duration::from_millis(1800);

// Distinct non-zero exit codes decoded by Zig `super-node` (`reportUnexpectedChildExit`) so
// root causes reach `error.txt` even when `SuperLink` itself is dead/wedged.
pub const EXIT_POLL_TIMEOUT: u8 = 70;
pub const EXIT_HEALTH_TIMEOUT: u8 = 71;
pub const EXIT_CRASH_LOOP: u8 = 72;
pub const EXIT_CLOSE_TIMEOUT: u8 = 73;
pub const EXIT_LINK_IO: u8 = 74;

pub fn fatal_exit_code<E>(
    crash_loop: bool,
    disconnect_reason: Option<DisconnectReason>,
    close_outcome: &CloseOutcome<E>,
) -> u8 {
    if crash_loop {
        return EXIT_CRASH_LOOP;
    }
    match disconnect_reason {
        Some(DisconnectReason::PollTimeout) => EXIT_POLL_TIMEOUT,
        Some(DisconnectReason::HealthTimeout) => EXIT_HEALTH_TIMEOUT,
        Some(DisconnectReason::IoError | DisconnectReason::ProtocolError) => EXIT_LINK_IO,
        Some(DisconnectReason::PeerClosed | DisconnectReason::LocalShutdown) | None => {
            if matches!(close_outcome, CloseOutcome::TimedOut) {
                EXIT_CLOSE_TIMEOUT
            } else {
                1
            }
        }
    }
}

pub static CORRUPT_NEXT: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigusr1(_sig: libc::c_int) {
    CORRUPT_NEXT.store(true, Ordering::SeqCst);
}

pub fn take_corrupt_next() -> bool {
    CORRUPT_NEXT.swap(false, Ordering::SeqCst)
}

pub fn install_sigusr1(enabled: bool) {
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

pub fn install_sighup_ignore() {
    unsafe {
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = libc::SIG_IGN;
        sa.sa_flags = libc::SA_RESTART;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }
}

pub fn setup_process_group() -> io::Result<()> {
    let rc = unsafe { libc::setpgid(0, 0) };
    if rc != 0 {
        let already_leader = unsafe { libc::getpgrp() == libc::getpid() };
        if !already_leader {
            return Err(io::Error::other(format!(
                "setpgid(0, 0) failed: {}",
                io::Error::last_os_error()
            )));
        }
    }
    Ok(())
}

pub fn enable_linux_pdeathsig(sig: libc::c_int) {
    #[cfg(target_os = "linux")]
    unsafe {
        let ppid_before = libc::getppid();
        if libc::prctl(libc::PR_SET_PDEATHSIG, sig) == 0 && libc::getppid() != ppid_before {
            libc::raise(sig);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = sig;
    }
}

fn kill_self_process_group_hard() -> ! {
    unsafe {
        if libc::getpgrp() == libc::getpid() {
            libc::kill(0, libc::SIGKILL);
        }
        libc::_exit(1);
    }
}

/// Adopt an inherited 1-way parent lifeline pipe read fd in a dedicated OS thread (outside Tokio).
/// Sets FD_CLOEXEC immediately so child workers never inherit it. When the supervising parent
/// (`super-node`) exits unexpectedly or is SIGKILLed, read() returns EOF: we immediately raise
/// SIGTERM to initiate graceful shutdown, then if this node has not exited within `grace`, the
/// thread atomically SIGKILLs our process group.
pub fn spawn_parent_lifeline_watcher(fd: RawFd, grace: Duration) -> io::Result<()> {
    if fd < 3 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "parent-fd must not be standard I/O",
        ));
    }
    // SAFETY: Caller transfers unique ownership of the inherited lifeline read fd.
    let owned = unsafe { OwnedFd::from_raw_fd(fd) };
    let raw = owned.as_raw_fd();
    unsafe {
        let fd_flags = libc::fcntl(raw, libc::F_GETFD);
        if fd_flags < 0 || libc::fcntl(raw, libc::F_SETFD, fd_flags | libc::FD_CLOEXEC) < 0 {
            return Err(io::Error::last_os_error());
        }
        let fl = libc::fcntl(raw, libc::F_GETFL);
        if fl < 0 || libc::fcntl(raw, libc::F_SETFL, fl & !libc::O_NONBLOCK) < 0 {
            return Err(io::Error::last_os_error());
        }
    }
    std::thread::Builder::new()
        .name("parent-lifeline".into())
        .spawn(move || {
            let raw = owned.as_raw_fd();
            let mut byte = 0u8;
            loop {
                let n = unsafe { libc::read(raw, (&mut byte as *mut u8).cast(), 1) };
                if n > 0 {
                    continue;
                }
                if n < 0 && io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                break;
            }
            drop(owned);
            unsafe {
                libc::raise(libc::SIGTERM);
            }
            std::thread::sleep(grace);
            kill_self_process_group_hard();
        })?;
    Ok(())
}

/// Arm a one-shot OS-level shutdown deadline so even a wedged Tokio runtime or blocking cleanup
/// cannot prevent this node and its worker process group from terminating promptly.
pub fn arm_shutdown_deadline(grace: Duration) {
    static ARMED: AtomicBool = AtomicBool::new(false);
    if ARMED.swap(true, Ordering::SeqCst) {
        return;
    }
    let _ = std::thread::Builder::new()
        .name("shutdown-guard".into())
        .spawn(move || {
            std::thread::sleep(grace);
            kill_self_process_group_hard();
        });
}

/// Emergency fallback run *after* the LocalSet (and all `tokio::process::Child` handles) have been
/// dropped: SIGKILLs any recorded worker still in our process group and reaps them within `max_wait`.
pub fn emergency_kill_and_reap_pids(raw_pids: &[u32], max_wait: Duration) {
    let self_pid = unsafe { libc::getpid() };
    let self_pgid = unsafe { libc::getpgrp() };
    let mut pids: Vec<libc::pid_t> = Vec::new();
    for &raw_pid in raw_pids {
        let Ok(pid) = libc::pid_t::try_from(raw_pid) else {
            continue;
        };
        if pid <= 0 || pid == self_pid {
            continue;
        }
        if unsafe { libc::getpgid(pid) } == self_pgid {
            unsafe {
                libc::kill(pid, libc::SIGKILL);
            }
            pids.push(pid);
        }
    }
    if pids.is_empty() {
        return;
    }
    let deadline = Instant::now() + max_wait;
    while !pids.is_empty() {
        pids.retain(|&pid| {
            let mut status: libc::c_int = 0;
            loop {
                let rc = unsafe { libc::waitpid(pid, &mut status, libc::WNOHANG) };
                if rc == 0 {
                    return true;
                }
                if rc == pid {
                    return false;
                }
                if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                    continue;
                }
                return false;
            }
        });
        if pids.is_empty() || Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

/// Bounded `waitpid(-1, WNOHANG)` sweep until `ECHILD` or `deadline`. Because `xt-node` and
/// `ft-node` have no child processes besides their workers, this unconditionally reaps any
/// partial-spawn or unpolled-ready workers without extending the shutdown deadline.
pub fn reap_remaining_children_until(deadline: Instant) {
    loop {
        let mut status: libc::c_int = 0;
        let rc = unsafe { libc::waitpid(-1, &mut status, libc::WNOHANG) };
        if rc > 0 {
            continue;
        }
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        if Instant::now() >= deadline {
            break;
        }
        std::thread::sleep(Duration::from_millis(5));
    }
}

pub fn acquire_exclusive_lock(lock_path: &Path) -> io::Result<File> {
    if let Some(parent) = lock_path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent)?;
    }
    let file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .open(lock_path)?;
    let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        return Err(io::Error::other(format!(
            "failed to acquire exclusive lock on {}: {}",
            lock_path.display(),
            io::Error::last_os_error()
        )));
    }
    Ok(file)
}

/// Set up process-group leadership, parent lifeline watcher, Linux PDEATHSIG, and exclusive flock.
/// Caller must keep the returned lock `File` alive in `main()` across `rt.shutdown_timeout()` and
/// any fallback IPC cleanup so `isFileFlocked` accurately reflects process lifetime.
pub fn prepare_parent_process(lock_path: &Path, parent_fd: Option<RawFd>) -> io::Result<File> {
    setup_process_group()?;
    if let Some(pfd) = parent_fd {
        spawn_parent_lifeline_watcher(pfd, PARENT_HARD_SHUTDOWN_DEADLINE)?;
    }
    enable_linux_pdeathsig(libc::SIGTERM);
    acquire_exclusive_lock(lock_path)
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ParentArgs {
    pub id: String,
    pub extra_path: PathBuf,
    pub super_fd: RawFd,
    pub parent_fd: Option<RawFd>,
}

pub fn parse_parent_args(args: &[String], extra_flag: &str) -> std::result::Result<ParentArgs, String> {
    let mut id = String::new();
    let mut extra_path = PathBuf::new();
    let mut super_fd: Option<RawFd> = None;
    let mut parent_fd: Option<RawFd> = None;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        if arg == "--id" {
            i += 1;
            id = args.get(i).cloned().unwrap_or_default();
        } else if arg == extra_flag {
            i += 1;
            extra_path = PathBuf::from(args.get(i).cloned().unwrap_or_default());
        } else if arg == "--super-fd" {
            i += 1;
            let raw = args
                .get(i)
                .ok_or_else(|| "missing --super-fd value".to_owned())?;
            let fd: RawFd = raw
                .parse()
                .map_err(|_| format!("invalid --super-fd: {raw}"))?;
            super_fd = Some(fd);
        } else if arg == "--parent-fd" {
            i += 1;
            let raw = args
                .get(i)
                .ok_or_else(|| "missing --parent-fd value".to_owned())?;
            let fd: RawFd = raw
                .parse()
                .map_err(|_| format!("invalid --parent-fd: {raw}"))?;
            parent_fd = Some(fd);
        } else {
            return Err(format!("unknown argument: {arg}"));
        }
        i += 1;
    }

    if !NODES.contains(&id.as_str()) {
        return Err("valid --id (1|2|3) is required".to_owned());
    }
    if extra_path.as_os_str().is_empty() {
        return Err(format!("{extra_flag} <path> is required"));
    }
    let Some(super_fd) = super_fd else {
        return Err("--super-fd <fd> is required".to_owned());
    };
    Ok(ParentArgs {
        id,
        extra_path,
        super_fd,
        parent_fd,
    })
}

/// Authoritative in-process worker PID registry and in-band fault injector owned by `xt-node` / `ft-node`.
///
/// Separates:
/// - `live_workers`: cleared in `Supervisor`'s `.stop()` hook so Chaos faults never target dying workers.
/// - `unreaped_pids`: populated at the top of `.ready()` (before IPC handshakes) and cleared ONLY at the
///   start of `.cleanup()` (after `Supervisor` has reaped every worker), so post-`LocalSet` emergency cleanup
///   always has the true spawned PIDs if `supervisor.close(false)` times out.
#[derive(Clone, Default)]
pub struct WorkerFaultController {
    live_workers: Rc<RefCell<BTreeMap<String, u32>>>,
    unreaped_pids: Rc<RefCell<Vec<u32>>>,
    frozen: Rc<RefCell<Option<(u32, JoinHandle<()>)>>>,
}

impl WorkerFaultController {
    pub fn set_attempt_workers(&self, workers: BTreeMap<String, u32>) {
        *self.unreaped_pids.borrow_mut() = workers.values().copied().collect();
        *self.live_workers.borrow_mut() = workers;
    }

    /// Called from `Supervisor` `.stop()` (before workers are killed): thaws any frozen worker and
    /// stops further fault injection, while preserving `unreaped_pids` until workers are actually reaped.
    pub fn on_stop(&self) {
        self.thaw_frozen();
        self.live_workers.borrow_mut().clear();
    }

    /// Called at the start of `Supervisor` `.cleanup()` (only entered after all workers exited and were reaped).
    pub fn on_workers_reaped(&self) {
        self.thaw_frozen();
        self.live_workers.borrow_mut().clear();
        self.unreaped_pids.borrow_mut().clear();
    }

    pub fn take_unreaped_pids(&self) -> Vec<u32> {
        self.thaw_frozen();
        self.live_workers.borrow_mut().clear();
        std::mem::take(&mut *self.unreaped_pids.borrow_mut())
    }

    fn verified_own_worker(raw_pid: u32) -> Option<libc::pid_t> {
        let pid = libc::pid_t::try_from(raw_pid).ok()?;
        let self_pid = unsafe { libc::getpid() };
        let self_pgid = unsafe { libc::getpgrp() };
        if pid <= 0 || pid == self_pid {
            return None;
        }
        if unsafe { libc::getpgid(pid) } != self_pgid {
            return None;
        }
        Some(pid)
    }

    pub fn thaw_frozen(&self) {
        if let Some((raw_pid, timer)) = self.frozen.borrow_mut().take() {
            timer.abort();
            if let Some(pid) = Self::verified_own_worker(raw_pid) {
                unsafe {
                    libc::kill(pid, libc::SIGCONT);
                }
            }
        }
    }

    pub fn inject(&self, fault: FaultInject, allow_apply_bitflip: bool) {
        match fault {
            FaultInject::InjectBitflip => {
                if !allow_apply_bitflip {
                    return;
                }
                if let Some(&raw_pid) = self.live_workers.borrow().get("apply")
                    && let Some(pid) = Self::verified_own_worker(raw_pid)
                {
                    unsafe {
                        libc::kill(pid, libc::SIGUSR1);
                    }
                }
            }
            FaultInject::CorruptProc { role } => {
                if let Some(&raw_pid) = self.live_workers.borrow().get(&role)
                    && let Some(pid) = Self::verified_own_worker(raw_pid)
                {
                    unsafe {
                        libc::kill(pid, libc::SIGUSR1);
                    }
                }
            }
            FaultInject::KillWorker { role } => {
                let raw_pid = self.live_workers.borrow_mut().remove(&role);
                if let Some(raw_pid) = raw_pid
                    && let Some(pid) = Self::verified_own_worker(raw_pid)
                {
                    let was_frozen = self
                        .frozen
                        .borrow()
                        .as_ref()
                        .is_some_and(|(fp, _)| *fp == raw_pid);
                    if was_frozen {
                        self.thaw_frozen();
                    }
                    unsafe {
                        libc::kill(pid, libc::SIGKILL);
                    }
                }
            }
            FaultInject::FreezeWorker { role, duration_ms } => {
                let Some(&raw_pid) = self.live_workers.borrow().get(&role) else {
                    return;
                };
                let Some(pid) = Self::verified_own_worker(raw_pid) else {
                    return;
                };
                self.thaw_frozen();
                unsafe {
                    libc::kill(pid, libc::SIGSTOP);
                }
                let dur = Duration::from_millis(duration_ms.clamp(50, 10_000));
                let frozen_slot = self.frozen.clone();
                let timer = tokio::task::spawn_local(async move {
                    tokio::time::sleep(dur).await;
                    let still_same = frozen_slot
                        .borrow()
                        .as_ref()
                        .is_some_and(|(fp, _)| *fp == raw_pid);
                    if still_same {
                        let _ = frozen_slot.borrow_mut().take();
                        if let Some(live_pid) = Self::verified_own_worker(raw_pid) {
                            unsafe {
                                libc::kill(live_pid, libc::SIGCONT);
                            }
                        }
                    }
                });
                *self.frozen.borrow_mut() = Some((raw_pid, timer));
            }
        }
    }
}

/// Crate-agnostic IPC directory + prefix tracked across an attempt and cleared ONLY after
/// namespace cleanup and directory removal succeed. `cleanup_in_flight` prevents
/// `finish_parent_process()` from racing a `spawn_blocking` cleanup task that outlived
/// `rt.shutdown_timeout()`.
#[derive(Clone, Debug)]
pub struct ActiveIpc {
    pub dir: PathBuf,
    pub prefix: String,
    pub cleanup_in_flight: Arc<AtomicBool>,
}

impl ActiveIpc {
    pub fn new(dir: PathBuf, prefix: String) -> Self {
        Self {
            dir,
            prefix,
            cleanup_in_flight: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// RAII guard marking a per-attempt `spawn_blocking` IPC cleanup as actively in flight.
/// Construct synchronously *before* `spawn_blocking` and move into the blocking closure so even a
/// queued blocking task cannot be raced by main-thread fallback cleanup.
pub struct CleanupInFlightGuard(Arc<AtomicBool>);

impl CleanupInFlightGuard {
    pub fn enter(flag: Arc<AtomicBool>) -> Self {
        flag.store(true, Ordering::Release);
        Self(flag)
    }
}

impl Drop for CleanupInFlightGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

pub type ActiveIpcSlot = Rc<RefCell<Option<ActiveIpc>>>;

/// Owned post-`LocalSet` fallback cleanup payload returned from `run_parent` into `main()`.
#[derive(Default)]
pub struct EmergencyCleanup {
    pub unreaped_pids: Vec<u32>,
    pub active_ipc: Option<ActiveIpc>,
}

/// Create a fresh per-attempt `/tmp/<dir_tag>-<id>-XXXXXX` directory and unique IPC prefix.
/// Calling `TempDir::keep()` transfers deletion responsibility to `.cleanup()` / `EmergencyCleanup`
/// so a cancelled cleanup task never deletes directory metadata before `cleanup_namespace` runs.
pub fn create_attempt_ipc_dir(
    dir_tag: &str,
    shm_tag: &str,
    id: &str,
) -> io::Result<(PathBuf, String)> {
    let dir_prefix = format!("{dir_tag}-{id}-");
    let tempdir = tempfile::Builder::new()
        .prefix(&dir_prefix)
        .tempdir_in("/tmp")?;
    let mut entropy = [0u8; 8];
    getrandom::fill(&mut entropy).map_err(|e| io::Error::other(e.to_string()))?;
    let suffix: String = entropy.iter().map(|b| format!("{b:02x}")).collect();
    let shm_prefix = format!("{shm_tag}{id}_{suffix}_");
    let directory = tempdir.keep();
    Ok((directory, shm_prefix))
}

/// Complete parent process teardown after `LocalSet::run_until` has dropped all Tokio tasks and
/// `tokio::process::Child` handles, while the exclusive node flock is still held in `main()`.
pub fn finish_parent_process<F>(rt: Runtime, mut cleanup: EmergencyCleanup, cleanup_ns: F)
where
    F: FnOnce(&Path, &str),
{
    let reap_deadline = Instant::now() + Duration::from_millis(150);
    if !cleanup.unreaped_pids.is_empty() {
        emergency_kill_and_reap_pids(&cleanup.unreaped_pids, Duration::from_millis(150));
    }
    reap_remaining_children_until(reap_deadline);
    rt.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    if let Some(ipc) = cleanup.active_ipc.take()
        && !ipc.cleanup_in_flight.load(Ordering::Acquire)
    {
        cleanup_ns(&ipc.dir, &ipc.prefix);
        let _ = std::fs::remove_dir_all(&ipc.dir);
    }
}

pub fn endpoints(role: &str) -> (String, String) {
    (format!("gate-{role}"), format!("{role}-gate"))
}

pub fn laptop_timeouts_enabled() -> bool {
    env::var_os("MONSTERXT_LAPTOP_TIMEOUTS").is_some()
}

pub fn record_attempt_is_crash_loop(starts: &mut VecDeque<Instant>, now: Instant) -> bool {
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

pub async fn run_health_loop<FStop, FOpen>(
    log_prefix: String,
    crash_loop: Rc<Cell<bool>>,
    is_stopped: FStop,
    is_gate_open: FOpen,
    super_link: SuperLink,
    health_notify: Rc<Notify>,
) where
    FStop: Fn() -> bool,
    FOpen: Fn() -> bool,
{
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
        if crash_loop.get() {
            eprintln!("[{log_prefix}] hot crash-restart loop detected — exiting for respawn");
            break;
        }
        if is_stopped() {
            eprintln!("[{log_prefix}] supervisor entered stopped state — exiting for respawn");
            break;
        }
        if send_now {
            let gate_open = is_gate_open();
            if !super_link.send_health(gate_open) && !link_failed_logged {
                link_failed_logged = true;
                eprintln!("[{log_prefix}] SuperLink health check failed — closing link");
            }
        }
    }
}

pub enum CloseOutcome<E> {
    Ok,
    Err(E),
    TimedOut,
}

pub async fn finish_parent_shutdown<CloseFut, CloseErr, FErr>(
    log_prefix: &str,
    close_fut: CloseFut,
    driver_done: bool,
    driver_task: &mut JoinHandle<()>,
    super_link: &SuperLink,
    super_tasks: Option<SuperLinkTasks>,
    mut on_shutdown_error: FErr,
) -> (CloseOutcome<CloseErr>, Option<JoinError>)
where
    CloseFut: Future<Output = std::result::Result<(), CloseErr>>,
    CloseErr: std::fmt::Display,
    FErr: FnMut(&str),
{
    super_link.clear_peer_handler();
    super_link.clear_fault_handler();
    let close_outcome = match tokio::time::timeout(PARENT_CLOSE_TIMEOUT, close_fut).await {
        Ok(Ok(())) => CloseOutcome::Ok,
        Ok(Err(err)) => {
            let detail = format!("supervisor.close(false) failed: {err}");
            eprintln!("[{log_prefix}] {detail}");
            on_shutdown_error(&detail);
            CloseOutcome::Err(err)
        }
        Err(_) => {
            let detail = format!(
                "supervisor.close(false) timed out after {}ms",
                PARENT_CLOSE_TIMEOUT.as_millis()
            );
            eprintln!("[{log_prefix}] {detail}");
            on_shutdown_error(&detail);
            CloseOutcome::TimedOut
        }
    };
    let mut driver_join_err = None;
    if !driver_done {
        if matches!(close_outcome, CloseOutcome::TimedOut) {
            // `driver_task` is already stuck inside `stop_attempt`; abort immediately.
            driver_task.abort();
        } else {
            match tokio::time::timeout(PARENT_DRIVER_TIMEOUT, &mut *driver_task).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => {
                    let detail = format!("driver_task failed during shutdown: {err}");
                    eprintln!("[{log_prefix}] {detail}");
                    on_shutdown_error(&detail);
                    driver_join_err = Some(err);
                }
                Err(_) => {
                    let detail = format!(
                        "driver_task did not exit within {}ms during shutdown",
                        PARENT_DRIVER_TIMEOUT.as_millis()
                    );
                    eprintln!("[{log_prefix}] {detail} — aborting");
                    on_shutdown_error(&detail);
                    driver_task.abort();
                }
            }
        }
    }
    if let Some(tasks) = super_tasks {
        super_link
            .shutdown_graceful(tasks, PARENT_LINK_DRAIN_TIMEOUT)
            .await;
    }
    (close_outcome, driver_join_err)
}

pub fn disconnect_error_message(reason: DisconnectReason) -> Option<&'static str> {
    match reason {
        DisconnectReason::PeerClosed | DisconnectReason::LocalShutdown => None,
        DisconnectReason::PollTimeout => Some("SuperLink poll timed out"),
        DisconnectReason::HealthTimeout => Some("SuperLink health check timed out"),
        DisconnectReason::ProtocolError => Some("SuperLink protocol framing error"),
        DisconnectReason::IoError => Some("SuperLink I/O error"),
    }
}

pub async fn finish_worker_owner<E, F>(
    log_prefix: &str,
    draining: &Rc<Cell<bool>>,
    drain_delay: Duration,
    result: std::result::Result<(), E>,
    unexpected_ok: F,
) -> E
where
    E: std::fmt::Display,
    F: FnOnce() -> E,
{
    let exit_err = match result {
        Ok(()) => unexpected_ok(),
        Err(err) => {
            eprintln!("[{log_prefix}] stopped: {err}");
            err
        }
    };
    draining.set(true);
    tokio::time::sleep(drain_delay).await;
    exit_err
}

pub async fn forward_ipc_to_worker<RecvFn, SendFn, E>(
    draining: &Rc<Cell<bool>>,
    mut recv_fn: RecvFn,
    mut send_fn: SendFn,
) -> std::result::Result<(), E>
where
    RecvFn: AsyncFnMut() -> std::result::Result<Bytes, E>,
    SendFn: FnMut(Bytes) -> std::result::Result<(), E>,
{
    loop {
        let frame = match recv_fn().await {
            Ok(frame) => frame,
            Err(err) => {
                if draining.get() {
                    std::future::pending::<()>().await;
                }
                return Err(err);
            }
        };
        if draining.get() {
            // Keep polling recv_fn() throughout the drain window so IpcEndpoint::recv()
            // continues pumping outbound publish(), discarding late inbound frames.
            continue;
        }
        if let Err(err) = send_fn(frame) {
            if draining.get() {
                continue;
            }
            return Err(err);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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

        assert!(parse_parent_args(&["--id".into(), "1".into(), "--super-addr".into(), "127.0.0.1:9".into()], "--wasm").is_err());
        assert!(parse_parent_args(&["--id".into(), "1".into(), "--wasm".into(), "a".into()], "--wasm").is_err());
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
            ipc_tx.send(Bytes::from_static(b"late-frame-1")).await.unwrap();
            tokio::time::sleep(Duration::from_millis(5)).await;
            ipc_tx.send(Bytes::from_static(b"late-frame-2")).await.unwrap();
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
            fatal_exit_code::<&str>(false, Some(DisconnectReason::PollTimeout), &CloseOutcome::Ok),
            EXIT_POLL_TIMEOUT
        );
        assert_eq!(
            fatal_exit_code::<&str>(false, Some(DisconnectReason::HealthTimeout), &CloseOutcome::Ok),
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
        assert_eq!(
            fatal_exit_code::<&str>(false, None, &CloseOutcome::Ok),
            1
        );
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
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ECHILD));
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
        finish_parent_process(
            rt1,
            EmergencyCleanup {
                unreaped_pids: Vec::new(),
                active_ipc: Some(ipc1),
            },
            |_, _| called1 = true,
        );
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
        finish_parent_process(
            rt2,
            EmergencyCleanup {
                unreaped_pids: Vec::new(),
                active_ipc: Some(ipc2),
            },
            |_, _| called2 = true,
        );
        assert!(called2);
        assert!(!dir2.exists());
    }

    #[test]
    fn parent_lifeline_rejects_stdio_fds() {
        for fd in [-1, 0, 1, 2] {
            let err = spawn_parent_lifeline_watcher(fd, Duration::from_millis(50)).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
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
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ECHILD));
        let _ = child.try_wait();
    }
}
