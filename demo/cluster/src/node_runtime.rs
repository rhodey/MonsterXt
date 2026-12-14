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

pub fn enable_linux_pdeathsig(sig: libc::c_int, parent_fd: Option<RawFd>) {
    #[cfg(target_os = "linux")]
    unsafe {
        let ppid_before = libc::getppid();
        if libc::prctl(libc::PR_SET_PDEATHSIG, sig) == 0
            && (libc::getppid() != ppid_before || parent_fd.is_some_and(is_fd_closed_nonblock))
        {
            libc::raise(sig);
        }
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = (sig, parent_fd);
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

/// Non-blocking check for whether an inherited pipe/socket fd has already reached EOF/HUP/error.
pub fn is_fd_closed_nonblock(fd: RawFd) -> bool {
    if fd < 0 {
        return true;
    }
    let mut pfd = libc::pollfd {
        fd,
        events: libc::POLLIN,
        revents: 0,
    };
    loop {
        let rc = unsafe { libc::poll(&mut pfd, 1, 0) };
        if rc < 0 {
            if io::Error::last_os_error().kind() == io::ErrorKind::Interrupted {
                continue;
            }
            return true;
        }
        if rc == 0 {
            return false;
        }
        if (pfd.revents & (libc::POLLHUP | libc::POLLERR | libc::POLLNVAL)) != 0 {
            return true;
        }
        if (pfd.revents & libc::POLLIN) != 0 {
            let mut buf = [0u8; 64];
            loop {
                let n = unsafe { libc::read(fd, buf.as_mut_ptr().cast(), buf.len()) };
                if n > 0 {
                    continue;
                }
                if n == 0 {
                    return true;
                }
                let err = io::Error::last_os_error().kind();
                if err == io::ErrorKind::Interrupted {
                    continue;
                }
                if err == io::ErrorKind::WouldBlock {
                    return false;
                }
                return true;
            }
        }
        return false;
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
    let deadline = Instant::now() + Duration::from_millis(100);
    loop {
        let rc = unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_EX | libc::LOCK_NB) };
        if rc == 0 {
            return Ok(file);
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        if err.kind() == io::ErrorKind::WouldBlock && Instant::now() < deadline {
            std::thread::sleep(Duration::from_millis(5));
            continue;
        }
        return Err(io::Error::other(format!(
            "failed to acquire exclusive lock on {}: {err}",
            lock_path.display(),
        )));
    }
}

/// Set up process-group leadership, parent lifeline watcher, Linux PDEATHSIG, and exclusive flock.
/// Caller must keep the returned lock `File` alive in `main()` across `rt.shutdown_timeout()` and
/// any fallback IPC cleanup so `isFileFlocked` accurately reflects process lifetime.
pub fn prepare_parent_process(lock_path: &Path, parent_fd: Option<RawFd>) -> io::Result<File> {
    setup_process_group()?;
    enable_linux_pdeathsig(libc::SIGTERM, parent_fd);
    if let Some(pfd) = parent_fd {
        spawn_parent_lifeline_watcher(pfd, PARENT_HARD_SHUTDOWN_DEADLINE)?;
    }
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

pub fn remove_dir_all_ignore_not_found(path: &Path) -> io::Result<()> {
    match std::fs::remove_dir_all(path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

pub async fn cleanup_prev_active_ipc<F>(
    active_ipc: &ActiveIpcSlot,
    cleanup_fn: F,
) -> io::Result<()>
where
    F: FnOnce(&Path, &str) -> io::Result<()> + Send + 'static,
{
    let Some(prev) = active_ipc.borrow().clone() else {
        return Ok(());
    };
    if prev.cleanup_in_flight.load(Ordering::Acquire) {
        return Err(io::Error::other(format!(
            "previous IPC cleanup still in flight for {}",
            prev.dir.display()
        )));
    }
    let guard = CleanupInFlightGuard::enter(prev.cleanup_in_flight.clone());
    let dir = prev.dir.clone();
    let prefix = prev.prefix.clone();
    let res = tokio::task::spawn_blocking(move || {
        let _guard = guard;
        cleanup_fn(&dir, &prefix)
    })
    .await;
    match res {
        Ok(Ok(())) => {
            *active_ipc.borrow_mut() = None;
            Ok(())
        }
        Ok(Err(err)) => Err(err),
        Err(join_err) => Err(io::Error::other(format!(
            "previous IPC cleanup task failed: {join_err}"
        ))),
    }
}

pub async fn cleanup_failed_attempt_ipc<F>(
    active_ipc: &ActiveIpcSlot,
    attempt_ipc: &ActiveIpc,
    cleanup_fn: F,
) -> io::Result<()>
where
    F: FnOnce(&Path, &str) -> io::Result<()> + Send + 'static,
{
    let guard = CleanupInFlightGuard::enter(attempt_ipc.cleanup_in_flight.clone());
    let dir = attempt_ipc.dir.clone();
    let prefix = attempt_ipc.prefix.clone();
    let res = tokio::task::spawn_blocking(move || {
        let _guard = guard;
        cleanup_fn(&dir, &prefix)
    })
    .await;
    match res {
        Ok(Ok(())) => {
            *active_ipc.borrow_mut() = None;
            Ok(())
        }
        Ok(Err(err)) => Err(err),
        Err(join_err) => Err(io::Error::other(format!(
            "failed-attempt IPC cleanup task failed: {join_err}"
        ))),
    }
}

/// Complete parent process teardown after `LocalSet::run_until` has dropped all Tokio tasks and
/// `tokio::process::Child` handles, while the exclusive node flock is still held in `main()`.
/// Returns `true` if a `spawn_blocking` IPC cleanup task is still in flight after `rt.shutdown_timeout()`.
pub fn finish_parent_process<F>(rt: Runtime, mut cleanup: EmergencyCleanup, cleanup_ns: F) -> bool
where
    F: FnOnce(&Path, &str) -> io::Result<()>,
{
    let reap_deadline = Instant::now() + Duration::from_millis(150);
    if !cleanup.unreaped_pids.is_empty() {
        emergency_kill_and_reap_pids(&cleanup.unreaped_pids, Duration::from_millis(150));
    }
    reap_remaining_children_until(reap_deadline);
    rt.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
    if let Some(ipc) = cleanup.active_ipc.take() {
        if ipc.cleanup_in_flight.load(Ordering::Acquire) {
            return true;
        }
        if let Err(err) = cleanup_ns(&ipc.dir, &ipc.prefix) {
            eprintln!(
                "[node_runtime] emergency IPC cleanup failed for {} ({}): {err}",
                ipc.dir.display(),
                ipc.prefix
            );
        }
    }
    false
}

pub fn endpoints(role: &str) -> (String, String) {
    (format!("gate-{role}"), format!("{role}-gate"))
}

pub fn pi_115200_enabled() -> bool {
    env::var_os("MONSTERXT_PI_115200").is_some()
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
    let close_outcome = if driver_done {
        CloseOutcome::Ok
    } else {
        match tokio::time::timeout(PARENT_CLOSE_TIMEOUT, close_fut).await {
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
