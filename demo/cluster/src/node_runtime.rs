use crate::{
    protocol::WorkerPids,
    superlink::{SuperLink, SuperLinkTasks},
};
use bytes::Bytes;
use std::{
    cell::Cell,
    collections::{BTreeMap, VecDeque},
    env,
    fs::{File, OpenOptions},
    future::Future,
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    path::Path,
    rc::Rc,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, Instant},
};
use tokio::{
    sync::Notify,
    task::{JoinError, JoinHandle},
};

pub const CRASH_LOOP_WINDOW: Duration = Duration::from_secs(10);
pub const CRASH_LOOP_MAX_ATTEMPTS: usize = 6;
pub const WORKER_DRAIN_DELAY: Duration = Duration::from_millis(150);

// Strictly nested parent shutdown budget:
// 1000 ms supervisor.close + 250 ms driver + 100 ms SuperLink drain + 150 ms runtime = 1500 ms,
// backed by a 1800 ms OS-level hard self-fence (which sits inside super-node's 2000 ms SIGTERM grace).
pub const PARENT_CLOSE_TIMEOUT: Duration = Duration::from_millis(1000);
pub const PARENT_DRIVER_TIMEOUT: Duration = Duration::from_millis(250);
pub const PARENT_LINK_DRAIN_TIMEOUT: Duration = Duration::from_millis(100);
pub const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(150);
pub const PARENT_HARD_SHUTDOWN_DEADLINE: Duration = Duration::from_millis(1800);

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
/// (`super-node`) exits or is SIGKILLed, read() immediately returns EOF; after `grace` elapses,
/// if this node has not exited cleanly, the thread atomically SIGKILLs our process group.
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

/// Emergency fallback when `supervisor.close(false)` times out or `driver_task` exited early:
/// SIGKILLs any recorded worker still in our process group and reaps them within `max_wait`.
pub fn emergency_kill_and_reap_workers(workers: &BTreeMap<String, u32>, max_wait: Duration) {
    let self_pid = unsafe { libc::getpid() };
    let self_pgid = unsafe { libc::getpgrp() };
    let mut pids: Vec<libc::pid_t> = Vec::new();
    for &raw_pid in workers.values() {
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

pub fn make_worker_pids(
    dir: &Path,
    prefix: &str,
    workers: &BTreeMap<String, u32>,
) -> WorkerPids {
    WorkerPids {
        node_pid: std::process::id(),
        ipc_dir: dir.to_string_lossy().into_owned(),
        ipc_prefix: prefix.to_owned(),
        workers: workers.clone(),
    }
}

pub async fn run_health_loop<FStop, FOpen>(
    log_prefix: String,
    crash_loop: Rc<Cell<bool>>,
    is_stopped: FStop,
    is_gate_open: FOpen,
    super_link: Option<SuperLink>,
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
        if send_now && let Some(ref link) = super_link {
            let gate_open = is_gate_open();
            if !link.send_health(gate_open) && !link_failed_logged {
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

pub async fn finish_parent_shutdown<CloseFut, CloseErr>(
    log_prefix: &str,
    close_fut: CloseFut,
    driver_done: bool,
    driver_task: &mut JoinHandle<()>,
    super_link: Option<&SuperLink>,
    super_tasks: Option<SuperLinkTasks>,
) -> (CloseOutcome<CloseErr>, Option<JoinError>)
where
    CloseFut: Future<Output = std::result::Result<(), CloseErr>>,
    CloseErr: std::fmt::Display,
{
    let close_outcome = match tokio::time::timeout(PARENT_CLOSE_TIMEOUT, close_fut).await {
        Ok(Ok(())) => CloseOutcome::Ok,
        Ok(Err(err)) => {
            eprintln!("[{log_prefix}] supervisor.close(false) failed: {err}");
            CloseOutcome::Err(err)
        }
        Err(_) => {
            eprintln!(
                "[{log_prefix}] supervisor.close(false) timed out after {}ms",
                PARENT_CLOSE_TIMEOUT.as_millis()
            );
            CloseOutcome::TimedOut
        }
    };
    let mut driver_join_err = None;
    if !driver_done {
        match tokio::time::timeout(PARENT_DRIVER_TIMEOUT, &mut *driver_task).await {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                driver_join_err = Some(err);
            }
            Err(_) => {
                eprintln!(
                    "[{log_prefix}] driver_task did not exit within {}ms — aborting",
                    PARENT_DRIVER_TIMEOUT.as_millis()
                );
                driver_task.abort();
            }
        }
    }
    if let (Some(link), Some(tasks)) = (super_link, super_tasks) {
        link.shutdown_graceful(tasks, PARENT_LINK_DRAIN_TIMEOUT)
            .await;
    }
    (close_outcome, driver_join_err)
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
        if draining.get() {
            std::future::pending::<()>().await;
        }
        let frame = match recv_fn().await {
            Ok(frame) => frame,
            Err(err) => {
                if draining.get() {
                    std::future::pending::<()>().await;
                }
                return Err(err);
            }
        };
        if let Err(err) = send_fn(frame) {
            if draining.get() {
                std::future::pending::<()>().await;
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

    #[tokio::test(flavor = "current_thread")]
    async fn worker_drain_exits_on_ok_and_survives_incoming_frames_during_drain() {
        let draining = Rc::new(Cell::new(false));
        let (incoming_tx, incoming_rx) = mpsc::channel::<Bytes>(4);
        let (ipc_tx, mut ipc_rx) = mpsc::channel::<Bytes>(4);

        // Simulate proc.run(incoming_rx) returning Ok(()) after receiving a frame and dropping incoming_rx.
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
        let network = forward_ipc_to_worker(
            &draining,
            async || ipc_rx.recv().await.ok_or("ipc closed"),
            |frame| incoming_tx.try_send(frame).map_err(|_| "incoming closed"),
        );

        let driver = async {
            let _ = done_tx.send(());
            tokio::time::sleep(Duration::from_millis(5)).await;
            ipc_tx.send(Bytes::from_static(b"late-frame")).await.unwrap();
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
    }

    #[test]
    fn parent_lifeline_rejects_stdio_fds() {
        for fd in [-1, 0, 1, 2] {
            let err = spawn_parent_lifeline_watcher(fd, Duration::from_millis(50)).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        }
    }

    #[test]
    fn emergency_kill_and_reap_workers_kills_and_reaps_own_pgroup_child() {
        let mut child = std::process::Command::new("/bin/sleep")
            .arg("30")
            .spawn()
            .expect("spawn sleep");
        let pid = child.id();
        let mut workers = BTreeMap::new();
        workers.insert("procA".to_string(), pid);
        workers.insert("self".to_string(), std::process::id());

        emergency_kill_and_reap_workers(&workers, Duration::from_secs(1));

        // Child must be completely gone and already reaped (waitpid returns ECHILD).
        let mut status: libc::c_int = 0;
        let rc = unsafe { libc::waitpid(pid as libc::pid_t, &mut status, libc::WNOHANG) };
        assert_eq!(rc, -1);
        assert_eq!(io::Error::last_os_error().raw_os_error(), Some(libc::ECHILD));
        // Satisfy std::process::Child drop without errors.
        let _ = child.try_wait();
    }
}
