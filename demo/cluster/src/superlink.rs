use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    cell::{Cell, RefCell},
    io,
    os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd},
    os::unix::net::UnixStream as StdUnixStream,
    rc::Rc,
    time::{Duration, Instant},
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpStream, UnixStream},
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

pub const TAG_PEER_SEND: u8 = 0x01;
pub const TAG_PEER_RECV: u8 = 0x02;
pub const TAG_POLL_REQ: u8 = 0x03;
pub const TAG_POLL_RES: u8 = 0x04;
pub const TAG_OUT_SEND: u8 = 0x05;
pub const TAG_WORKER_PIDS: u8 = 0x06;
pub const TAG_PING: u8 = 0x07;
pub const TAG_PONG: u8 = 0x08;

const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(8);
const DEFAULT_MAX_MISSED_PINGS: u32 = 8;

type PeerCallback = Rc<RefCell<Option<Box<dyn FnMut(Bytes)>>>>;

/// Localhost TCP or inherited Unix socketpair client connecting a Rust `xt-node` or `ft-node`
/// to its managing Zig `super-node`.
/// Carries cluster `send`/`recv` frames, peripheral `poll` requests, event pushes, and worker PIDs.
#[derive(Clone)]
pub struct SuperLink {
    tx: mpsc::Sender<Vec<u8>>,
    prio_tx: mpsc::Sender<Vec<u8>>,
    peer_cb: PeerCallback,
    pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>>,
    closed: Rc<Cell<bool>>,
    rx_seq: Rc<Cell<u64>>,
    last_ping_rx_seq: Rc<Cell<u64>>,
    missed_pings: Rc<Cell<u32>>,
    drain_tx: watch::Sender<bool>,
    shutdown_tx: watch::Sender<bool>,
}

pub struct SuperLinkTasks {
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
}

impl SuperLinkTasks {
    pub async fn wait_disconnected(&mut self) {
        tokio::select! {
            _ = &mut self.reader => {}
            _ = &mut self.writer => {}
        }
    }

    pub fn abort(self) {
        self.reader.abort();
        self.writer.abort();
    }
}

fn build_frame(tag: u8, payload: &[u8]) -> Vec<u8> {
    let total = (1 + payload.len()) as u32;
    let mut out = Vec::with_capacity(4 + 1 + payload.len());
    out.extend_from_slice(&total.to_be_bytes());
    out.push(tag);
    out.extend_from_slice(payload);
    out
}

fn set_fd_flag(fd: RawFd, get_cmd: libc::c_int, set_cmd: libc::c_int, flag: libc::c_int) -> io::Result<()> {
    // SAFETY: Caller keeps `fd` valid for this call.
    let flags = unsafe { libc::fcntl(fd, get_cmd) };
    if flags < 0 {
        return Err(io::Error::last_os_error());
    }
    if unsafe { libc::fcntl(fd, set_cmd, flags | flag) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

impl SuperLink {
    pub async fn connect(addr: &str) -> io::Result<(Self, SuperLinkTasks)> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (rd, wr) = stream.into_split();
        Ok(Self::spawn_io(rd, wr))
    }

    /// Adopt an inherited Unix `socketpair` descriptor passed by `super-node`.
    /// Immediately sets `FD_CLOEXEC` and `O_NONBLOCK` so child workers never inherit it.
    pub fn from_fd(fd: RawFd) -> io::Result<(Self, SuperLinkTasks)> {
        if fd < 3 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "super-fd must not be standard I/O",
            ));
        }
        // SAFETY: Caller transfers unique ownership of the inherited socketpair fd.
        let owned = unsafe { OwnedFd::from_raw_fd(fd) };
        let raw = owned.as_raw_fd();
        set_fd_flag(raw, libc::F_GETFD, libc::F_SETFD, libc::FD_CLOEXEC)?;
        set_fd_flag(raw, libc::F_GETFL, libc::F_SETFL, libc::O_NONBLOCK)?;
        let std_stream = StdUnixStream::from(owned);
        let stream = UnixStream::from_std(std_stream)?;
        let (rd, wr) = stream.into_split();
        Ok(Self::spawn_io(rd, wr))
    }

    fn spawn_io<R, W>(mut rd: R, mut wr: W) -> (Self, SuperLinkTasks)
    where
        R: AsyncRead + Unpin + 'static,
        W: AsyncWrite + Unpin + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(512);
        let (prio_tx, mut prio_rx) = mpsc::channel::<Vec<u8>>(64);
        let peer_cb: PeerCallback = Rc::new(RefCell::new(None));
        let pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>> =
            Rc::new(RefCell::new(None));
        let closed = Rc::new(Cell::new(false));
        let rx_seq = Rc::new(Cell::new(0u64));
        let last_ping_rx_seq = Rc::new(Cell::new(0u64));
        let missed_pings = Rc::new(Cell::new(0u32));
        let (drain_tx, mut drain_wr) = watch::channel(false);
        let (shutdown_tx, mut shutdown_wr) = watch::channel(false);
        let mut shutdown_rd = shutdown_tx.subscribe();

        let closed_wr = closed.clone();
        let shutdown_tx_wr = shutdown_tx.clone();
        let writer = tokio::task::spawn_local(async move {
            let mut write_failed = false;
            loop {
                if *shutdown_wr.borrow() || *drain_wr.borrow() {
                    break;
                }
                let buf = tokio::select! {
                    biased;
                    _ = shutdown_wr.wait_for(|&v| v) => break,
                    _ = drain_wr.wait_for(|&v| v) => break,
                    res = prio_rx.recv() => match res {
                        Some(b) => b,
                        None => break,
                    },
                    res = rx.recv() => match res {
                        Some(b) => b,
                        None => break,
                    },
                };
                let write_res = tokio::select! {
                    biased;
                    _ = shutdown_wr.wait_for(|&v| v) => {
                        write_failed = true;
                        break;
                    }
                    res = wr.write_all(&buf) => res,
                };
                if write_res.is_err() {
                    write_failed = true;
                    break;
                }
            }
            if *drain_wr.borrow() && !*shutdown_wr.borrow() && !write_failed {
                while let Ok(buf) = prio_rx.try_recv().or_else(|_| rx.try_recv()) {
                    let write_res = tokio::select! {
                        biased;
                        _ = shutdown_wr.wait_for(|&v| v) => {
                            write_failed = true;
                            break;
                        }
                        res = wr.write_all(&buf) => res,
                    };
                    if write_res.is_err() {
                        write_failed = true;
                        break;
                    }
                }
                if !write_failed && !*shutdown_wr.borrow() {
                    let _ = tokio::select! {
                        biased;
                        _ = shutdown_wr.wait_for(|&v| v) => Ok(()),
                        res = wr.shutdown() => res,
                    };
                }
            }
            closed_wr.set(true);
            let _ = shutdown_tx_wr.send(true);
        });

        let cb_slot = peer_cb.clone();
        let poll_slot = pending_poll.clone();
        let closed_rd = closed.clone();
        let rx_seq_rd = rx_seq.clone();
        let shutdown_tx_rd = shutdown_tx.clone();
        let reader = tokio::task::spawn_local(async move {
            let mut len_buf = [0u8; 4];
            loop {
                if *shutdown_rd.borrow() {
                    break;
                }
                let rd_res = tokio::select! {
                    biased;
                    _ = shutdown_rd.wait_for(|&v| v) => break,
                    res = rd.read_exact(&mut len_buf) => res,
                };
                if rd_res.is_err() {
                    break;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                if len == 0 || len > MAX_FRAME_LEN {
                    break;
                }
                let mut body = vec![0u8; len];
                let body_res = tokio::select! {
                    biased;
                    _ = shutdown_rd.wait_for(|&v| v) => break,
                    res = rd.read_exact(&mut body) => res,
                };
                if body_res.is_err() {
                    break;
                }
                let tag = body[0];
                let payload = &body[1..];
                match tag {
                    TAG_PEER_RECV => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                        if let Some(cb) = cb_slot.borrow_mut().as_mut() {
                            cb(Bytes::copy_from_slice(payload));
                        }
                    }
                    TAG_POLL_RES => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                        if let Some(reply) = poll_slot.borrow_mut().take() {
                            let _ = reply.send(payload.to_vec());
                        }
                    }
                    TAG_PONG => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                    }
                    _ => {}
                }
            }
            // Drop any waiter on disconnect and ensure writer closes too.
            closed_rd.set(true);
            let _ = poll_slot.borrow_mut().take();
            let _ = shutdown_tx_rd.send(true);
        });

        (
            Self {
                tx,
                prio_tx,
                peer_cb,
                pending_poll,
                closed,
                rx_seq,
                last_ping_rx_seq,
                missed_pings,
                drain_tx,
                shutdown_tx,
            },
            SuperLinkTasks { reader, writer },
        )
    }

    pub async fn shutdown_graceful(&self, mut tasks: SuperLinkTasks, timeout: Duration) {
        self.closed.set(true);
        let _ = self.pending_poll.borrow_mut().take();
        let _ = self.drain_tx.send(true);
        let _ = tokio::time::timeout(timeout, &mut tasks.writer).await;
        self.shutdown();
        tasks.abort();
    }

    pub fn shutdown(&self) {
        self.closed.set(true);
        let _ = self.pending_poll.borrow_mut().take();
        let _ = self.shutdown_tx.send(true);
    }

    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }

    pub fn set_peer_handler<F>(&self, handler: F)
    where
        F: FnMut(Bytes) + 'static,
    {
        *self.peer_cb.borrow_mut() = Some(Box::new(handler));
    }

    pub fn clear_peer_handler(&self) {
        *self.peer_cb.borrow_mut() = None;
    }

    /// Forward an opaque cluster RPC frame to `super-node` for delivery over UART or TCP.
    pub fn send_peer(&self, to: &str, frame: Bytes) -> io::Result<()> {
        if self.closed.get() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "super-node link closed",
            ));
        }
        let to_bytes = to.as_bytes();
        if to_bytes.len() > u8::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer id exceeds 255 bytes",
            ));
        }
        let body_len = 1 + 1 + to_bytes.len() + frame.len();
        if body_len > MAX_FRAME_LEN {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "frame exceeds MAX_FRAME_LEN",
            ));
        }
        let total = body_len as u32;
        let mut buf = Vec::with_capacity(4 + body_len);
        buf.extend_from_slice(&total.to_be_bytes());
        buf.push(TAG_PEER_SEND);
        buf.push(to_bytes.len() as u8);
        buf.extend_from_slice(to_bytes);
        buf.extend_from_slice(&frame);
        match self.tx.try_send(buf) {
            Ok(()) | Err(mpsc::error::TrySendError::Full(_)) => Ok(()),
            Err(mpsc::error::TrySendError::Closed(_)) => {
                self.closed.set(true);
                Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "super-node link closed",
                ))
            }
        }
    }

    pub fn send_out<T: Serialize>(&self, msg: &T) {
        if self.closed.get() {
            return;
        }
        if let Ok(json) = serde_json::to_vec(msg)
            && json.len() < MAX_FRAME_LEN
        {
            let _ = self.tx.try_send(build_frame(TAG_OUT_SEND, &json));
        }
    }

    pub fn send_out_priority<T: Serialize>(&self, msg: &T) {
        if self.closed.get() {
            return;
        }
        if let Ok(json) = serde_json::to_vec(msg)
            && json.len() < MAX_FRAME_LEN
        {
            let _ = self.prio_tx.try_send(build_frame(TAG_OUT_SEND, &json));
        }
    }

    pub fn publish_worker_pids<T: Serialize>(&self, pids: &T) {
        if self.closed.get() {
            return;
        }
        if let Ok(json) = serde_json::to_vec(pids)
            && json.len() < MAX_FRAME_LEN
        {
            let _ = self
                .prio_tx
                .try_send(build_frame(TAG_WORKER_PIDS, &json));
        }
    }

    pub fn send_health(&self, gate_open: bool) -> bool {
        self.send_health_with_limit(gate_open, DEFAULT_MAX_MISSED_PINGS)
    }

    pub fn send_health_with_limit(&self, gate_open: bool, max_missed_pings: u32) -> bool {
        if self.closed.get() {
            return false;
        }
        let cur = self.rx_seq.get();
        if cur != self.last_ping_rx_seq.get() {
            self.last_ping_rx_seq.set(cur);
            self.missed_pings.set(0);
        } else {
            let missed = self.missed_pings.get().saturating_add(1);
            self.missed_pings.set(missed);
            if missed >= max_missed_pings {
                self.shutdown();
                return false;
            }
        }
        if self
            .prio_tx
            .try_send(build_frame(TAG_PING, &[u8::from(gate_open)]))
            .is_err()
        {
            self.shutdown();
            return false;
        }
        true
    }

    pub async fn poll<T: DeserializeOwned>(&self) -> io::Result<T> {
        self.poll_with_timeout(DEFAULT_POLL_TIMEOUT).await
    }

    pub async fn poll_with_timeout<T: DeserializeOwned>(
        &self,
        timeout: Duration,
    ) -> io::Result<T> {
        if self.closed.get() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "super-node link closed",
            ));
        }
        let (tx, mut rx) = oneshot::channel();
        *self.pending_poll.borrow_mut() = Some(tx);
        match tokio::time::timeout(timeout, self.prio_tx.send(build_frame(TAG_POLL_REQ, &[]))).await
        {
            Ok(Ok(())) => {}
            Ok(Err(_)) => {
                let _ = self.pending_poll.borrow_mut().take();
                self.shutdown();
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "super-node disconnected",
                ));
            }
            Err(_) => {
                let _ = self.pending_poll.borrow_mut().take();
                self.shutdown();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "super-node poll request send timed out",
                ));
            }
        }
        if self.pending_poll.borrow().is_none() && self.closed.get() {
            return Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "super-node disconnected",
            ));
        }

        let slice = timeout.min(Duration::from_secs(1));
        let total_slices: u32 = ((timeout.as_millis() + 999) / 1000).max(1) as u32;
        let max_stall_skips: u32 = total_slices.max(2);
        let mut expired_slices: u32 = 0;
        let mut stall_skips: u32 = 0;
        let bytes = loop {
            if self.closed.get() {
                let _ = self.pending_poll.borrow_mut().take();
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "super-node link closed",
                ));
            }
            let slice_start = Instant::now();
            match tokio::time::timeout(slice, &mut rx).await {
                Ok(Ok(bytes)) => break bytes,
                Ok(Err(_)) => {
                    let _ = self.pending_poll.borrow_mut().take();
                    self.shutdown();
                    return Err(io::Error::new(
                        io::ErrorKind::BrokenPipe,
                        "super-node poll cancelled",
                    ));
                }
                Err(_) => {
                    // If a host CPU stall delayed wakeup well past `slice`, yield once and
                    // do not count this stalled slice toward timeout (up to a bounded cap)
                    // so reader can drain TAG_POLL_RES.
                    if slice_start.elapsed() > slice + Duration::from_millis(500)
                        && stall_skips < max_stall_skips
                    {
                        stall_skips += 1;
                        tokio::task::yield_now().await;
                        continue;
                    }
                    expired_slices += 1;
                    if expired_slices >= total_slices {
                        let _ = self.pending_poll.borrow_mut().take();
                        self.shutdown();
                        return Err(io::Error::new(
                            io::ErrorKind::TimedOut,
                            "super-node poll timed out",
                        ));
                    }
                }
            }
        };
        serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::net::TcpListener;

    #[tokio::test(flavor = "current_thread")]
    async fn poll_timeout_closes_link_and_send_peer_reports_broken_pipe() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
                let addr = listener.local_addr().unwrap();

                let server = tokio::task::spawn_local(async move {
                    let (mut sock, _) = listener.accept().await.unwrap();
                    let mut received = Vec::new();
                    let mut buf = [0u8; 256];
                    // Read queued priority frames (send_health + TAG_WORKER_PIDS + TAG_POLL_REQ) without replying to poll.
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
                    loop {
                        match tokio::time::timeout_at(deadline, sock.read(&mut buf)).await {
                            Ok(Ok(0)) | Err(_) => break,
                            Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
                            Ok(Err(_)) => break,
                        }
                    }
                    // Priority frames must appear ahead of the 512 saturated normal frames and include both health states.
                    assert!(received.windows(6).any(|w| w == [0, 0, 0, 2, TAG_PING, 0]));
                    assert!(received.windows(6).any(|w| w == [0, 0, 0, 2, TAG_PING, 1]));
                    tokio::time::sleep(Duration::from_millis(250)).await;
                });

                let (link, mut tasks) = SuperLink::connect(&addr.to_string()).await.unwrap();
                // Saturate normal queue first, then ensure priority health + worker pids + poll still send.
                for _ in 0..512 {
                    link.send_peer("2", Bytes::from_static(b"fill"))
                        .expect("queue accept");
                }
                link.send_health(false);
                link.send_health(true);
                link.publish_worker_pids(&serde_json::json!({"node_pid": 42}));

                // Oversized frame is rejected.
                let huge = Bytes::from(vec![0u8; MAX_FRAME_LEN + 1]);
                let err = link.send_peer("2", huge).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

                // Poll timeout tears down the link instead of reusing a desynced stream.
                let poll_err = link
                    .poll_with_timeout::<serde_json::Value>(Duration::from_millis(50))
                    .await
                    .unwrap_err();
                assert_eq!(poll_err.kind(), io::ErrorKind::TimedOut);
                assert!(link.is_closed());

                tasks.wait_disconnected().await;
                let after = link.send_peer("2", Bytes::from_static(b"x")).unwrap_err();
                assert_eq!(after.kind(), io::ErrorKind::BrokenPipe);

                let _ = server.await;
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unix_socketpair_from_fd_sets_cloexec_flushes_priority_fault_and_detects_parent_close() {
        use std::os::fd::IntoRawFd;

        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                let child_raw = child_std.into_raw_fd();
                // Ensure from_fd sets FD_CLOEXEC even if caller left it cleared.
                unsafe {
                    let fl = libc::fcntl(child_raw, libc::F_GETFD);
                    assert!(fl >= 0);
                    libc::fcntl(child_raw, libc::F_SETFD, fl & !libc::FD_CLOEXEC);
                }

                let (link, tasks) = SuperLink::from_fd(child_raw).unwrap();
                let fd_flags = unsafe { libc::fcntl(child_raw, libc::F_GETFD) };
                assert_ne!(fd_flags & libc::FD_CLOEXEC, 0);

                parent_std.set_nonblocking(true).unwrap();
                let mut parent = UnixStream::from_std(parent_std).unwrap();

                link.send_out_priority(&serde_json::json!({"kind": "supervisor_fatal"}));
                link.shutdown_graceful(tasks, Duration::from_millis(200)).await;

                let mut buf = Vec::new();
                parent.read_to_end(&mut buf).await.unwrap();
                assert!(buf.len() > 5);
                assert_eq!(buf[4], TAG_OUT_SEND);
                let payload = std::str::from_utf8(&buf[5..]).unwrap();
                assert!(payload.contains("supervisor_fatal"));
                drop(parent);

                // Second pair: closing parent end notifies SuperLinkTasks immediately.
                let (parent2_std, child2_std) = StdUnixStream::pair().unwrap();
                let (link2, mut tasks2) = SuperLink::from_fd(child2_std.into_raw_fd()).unwrap();
                drop(parent2_std);
                tokio::time::timeout(Duration::from_millis(200), tasks2.wait_disconnected())
                    .await
                    .expect("wait_disconnected after parent close");
                assert!(link2.is_closed());
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_health_detects_silent_or_backpressured_peer() {
        use std::os::fd::IntoRawFd;

        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                parent_std.set_nonblocking(true).unwrap();
                let mut parent = UnixStream::from_std(parent_std).unwrap();
                let (link, mut tasks) = SuperLink::from_fd(child_std.into_raw_fd()).unwrap();

                // Peer responds with TAG_PONG -> keeps link healthy across ticks.
                assert!(link.send_health_with_limit(true, 3));
                let mut hdr = [0u8; 4];
                parent.read_exact(&mut hdr).await.unwrap();
                let len = u32::from_be_bytes(hdr) as usize;
                let mut body = vec![0u8; len];
                parent.read_exact(&mut body).await.unwrap();
                assert_eq!(body, [TAG_PING, 1]);

                // One silent tick does not trip limit=3, and a PONG resets missed count to 0.
                assert!(link.send_health_with_limit(true, 3));
                parent.write_all(&build_frame(TAG_PONG, &[])).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert!(link.send_health_with_limit(true, 3));

                // 3 consecutive silent health ticks shut down the link.
                assert!(link.send_health_with_limit(true, 3));
                assert!(link.send_health_with_limit(true, 3));
                assert!(!link.send_health_with_limit(true, 3));
                assert!(link.is_closed());
                tasks.wait_disconnected().await;

                // Backpressured prio_tx (64 capacity) also shuts down on Full.
                let (parent2_std, child2_std) = StdUnixStream::pair().unwrap();
                parent2_std.set_nonblocking(true).unwrap();
                let _parent2 = UnixStream::from_std(parent2_std).unwrap();
                let (link2, tasks2) = SuperLink::from_fd(child2_std.into_raw_fd()).unwrap();
                let mut ok_count = 0usize;
                for _ in 0..80 {
                    if link2.send_health(false) {
                        ok_count += 1;
                    } else {
                        break;
                    }
                }
                assert!(ok_count < 80);
                assert!(link2.is_closed());
                tasks2.abort();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn poll_reports_broken_pipe_immediately_when_writer_closed() {
        use std::os::fd::IntoRawFd;

        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                let (link, tasks) = SuperLink::from_fd(child_std.into_raw_fd()).unwrap();
                // Drop parent and abort writer so prio_tx.send fails with Closed before poll waits.
                drop(parent_std);
                tasks.abort();
                tokio::task::yield_now().await;

                let err = link
                    .poll_with_timeout::<serde_json::Value>(Duration::from_secs(5))
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::BrokenPipe);
                assert!(link.is_closed());
            })
            .await;
    }
}
