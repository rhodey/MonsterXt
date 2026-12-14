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
    net::UnixStream,
    sync::{mpsc, oneshot, watch},
    task::JoinHandle,
};

pub const TAG_PEER_SEND: u8 = 0x01;
pub const TAG_PEER_RECV: u8 = 0x02;
pub const TAG_POLL_REQ: u8 = 0x03;
pub const TAG_POLL_RES: u8 = 0x04;
pub const TAG_OUT_SEND: u8 = 0x05;
pub const TAG_FAULT_INJECT: u8 = 0x06;
pub const TAG_PING: u8 = 0x07;
pub const TAG_PONG: u8 = 0x08;

const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
const DEFAULT_MAX_QUEUED_BYTES: usize = 64 * 1024 * 1024;
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(8);
const DEFAULT_MAX_MISSED_PINGS: u32 = 8;

type PeerCallback = Rc<RefCell<Option<Box<dyn FnMut(Bytes)>>>>;
type FaultCallback = Rc<RefCell<Option<Box<dyn FnMut(Bytes)>>>>;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum DisconnectReason {
    PeerClosed,
    PollTimeout,
    HealthTimeout,
    ProtocolError,
    IoError,
    LocalShutdown,
}

impl DisconnectReason {
    pub fn is_clean_peer_close(self) -> bool {
        matches!(self, Self::PeerClosed | Self::LocalShutdown)
    }
}

fn record_reason_once(slot: &Cell<Option<DisconnectReason>>, reason: DisconnectReason) {
    if slot.get().is_none() {
        slot.set(Some(reason));
    }
}

/// Inherited Unix socketpair client connecting a Rust `xt-node` or `ft-node`
/// to its managing Zig `super-node`.
/// Carries cluster `send`/`recv` frames, peripheral `poll` requests, event pushes,
/// in-band worker fault injection, and keepalive pings.
#[derive(Clone)]
pub struct SuperLink {
    tx: mpsc::Sender<Vec<u8>>,
    prio_tx: mpsc::Sender<Vec<u8>>,
    queued_bytes: Rc<Cell<usize>>,
    max_queued_bytes: usize,
    peer_cb: PeerCallback,
    fault_cb: FaultCallback,
    pending_poll: Rc<RefCell<Option<oneshot::Sender<Bytes>>>>,
    closed: Rc<Cell<bool>>,
    disconnect_reason: Rc<Cell<Option<DisconnectReason>>>,
    rx_seq: Rc<Cell<u64>>,
    last_ping_rx_seq: Rc<Cell<Option<u64>>>,
    missed_pings: Rc<Cell<u32>>,
    drain_tx: watch::Sender<bool>,
    shutdown_tx: watch::Sender<bool>,
}

pub struct SuperLinkTasks {
    reader: JoinHandle<()>,
    writer: JoinHandle<()>,
    disconnect_reason: Rc<Cell<Option<DisconnectReason>>>,
}

impl SuperLinkTasks {
    pub async fn wait_disconnected(&mut self) -> DisconnectReason {
        tokio::select! {
            _ = &mut self.reader => {}
            _ = &mut self.writer => {}
        }
        self.disconnect_reason
            .get()
            .unwrap_or(DisconnectReason::PeerClosed)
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

fn set_fd_flag(
    fd: RawFd,
    get_cmd: libc::c_int,
    set_cmd: libc::c_int,
    flag: libc::c_int,
) -> io::Result<()> {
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
        Ok(Self::spawn_io(rd, wr, DEFAULT_MAX_QUEUED_BYTES))
    }

    fn spawn_io<R, W>(mut rd: R, mut wr: W, max_queued_bytes: usize) -> (Self, SuperLinkTasks)
    where
        R: AsyncRead + Unpin + 'static,
        W: AsyncWrite + Unpin + 'static,
    {
        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(512);
        let (prio_tx, mut prio_rx) = mpsc::channel::<Vec<u8>>(64);
        let queued_bytes = Rc::new(Cell::new(0usize));
        let peer_cb: PeerCallback = Rc::new(RefCell::new(None));
        let fault_cb: FaultCallback = Rc::new(RefCell::new(None));
        let pending_poll: Rc<RefCell<Option<oneshot::Sender<Bytes>>>> =
            Rc::new(RefCell::new(None));
        let closed = Rc::new(Cell::new(false));
        let disconnect_reason = Rc::new(Cell::new(None));
        let rx_seq = Rc::new(Cell::new(0u64));
        let last_ping_rx_seq = Rc::new(Cell::new(None));
        let missed_pings = Rc::new(Cell::new(0u32));
        let (drain_tx, mut drain_wr) = watch::channel(false);
        let (shutdown_tx, mut shutdown_wr) = watch::channel(false);
        let mut shutdown_rd = shutdown_tx.subscribe();

        let closed_wr = closed.clone();
        let reason_wr = disconnect_reason.clone();
        let shutdown_tx_wr = shutdown_tx.clone();
        let queued_wr = queued_bytes.clone();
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
                        Some(b) => {
                            queued_wr.set(queued_wr.get().saturating_sub(b.len()));
                            b
                        }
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
                if let Err(err) = write_res {
                    write_failed = true;
                    let reason = match err.kind() {
                        io::ErrorKind::BrokenPipe | io::ErrorKind::ConnectionReset => {
                            DisconnectReason::PeerClosed
                        }
                        _ => DisconnectReason::IoError,
                    };
                    record_reason_once(&reason_wr, reason);
                    break;
                }
            }
            if *drain_wr.borrow() && !*shutdown_wr.borrow() && !write_failed {
                while let Ok(buf) = prio_rx.try_recv().or_else(|_| {
                    rx.try_recv().inspect(|b| {
                        queued_wr.set(queued_wr.get().saturating_sub(b.len()));
                    })
                }) {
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
            rx.close();
            while rx.try_recv().is_ok() {}
            prio_rx.close();
            while prio_rx.try_recv().is_ok() {}
            queued_wr.set(0);
            closed_wr.set(true);
            let _ = shutdown_tx_wr.send(true);
        });

        let cb_slot = peer_cb.clone();
        let fault_slot = fault_cb.clone();
        let poll_slot = pending_poll.clone();
        let closed_rd = closed.clone();
        let reason_rd = disconnect_reason.clone();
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
                if let Err(err) = rd_res {
                    let reason = match err.kind() {
                        io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe => DisconnectReason::PeerClosed,
                        _ => DisconnectReason::IoError,
                    };
                    record_reason_once(&reason_rd, reason);
                    break;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                if len == 0 || len > MAX_FRAME_LEN {
                    record_reason_once(&reason_rd, DisconnectReason::ProtocolError);
                    break;
                }
                let mut body = vec![0u8; len];
                let body_res = tokio::select! {
                    biased;
                    _ = shutdown_rd.wait_for(|&v| v) => break,
                    res = rd.read_exact(&mut body) => res,
                };
                if let Err(err) = body_res {
                    let reason = match err.kind() {
                        io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe => DisconnectReason::PeerClosed,
                        _ => DisconnectReason::IoError,
                    };
                    record_reason_once(&reason_rd, reason);
                    break;
                }
                let body = Bytes::from(body);
                let tag = body[0];
                let payload = body.slice(1..);
                match tag {
                    TAG_PEER_RECV => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                        if let Some(cb) = cb_slot.borrow_mut().as_mut() {
                            cb(payload);
                        }
                    }
                    TAG_POLL_RES => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                        if let Some(reply) = poll_slot.borrow_mut().take() {
                            let _ = reply.send(payload);
                        }
                    }
                    TAG_FAULT_INJECT => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                        if let Some(cb) = fault_slot.borrow_mut().as_mut() {
                            cb(payload);
                        }
                    }
                    TAG_PONG => {
                        rx_seq_rd.set(rx_seq_rd.get().wrapping_add(1));
                    }
                    _ => {}
                }
            }
            // Drop callbacks and any poll waiter on disconnect so Gate/controllers never stay pinned.
            closed_rd.set(true);
            let _ = poll_slot.borrow_mut().take();
            if let Ok(mut cb) = cb_slot.try_borrow_mut() {
                *cb = None;
            }
            if let Ok(mut cb) = fault_slot.try_borrow_mut() {
                *cb = None;
            }
            let _ = shutdown_tx_rd.send(true);
        });

        let tasks_reason = disconnect_reason.clone();
        (
            Self {
                tx,
                prio_tx,
                queued_bytes,
                max_queued_bytes,
                peer_cb,
                fault_cb,
                pending_poll,
                closed,
                disconnect_reason,
                rx_seq,
                last_ping_rx_seq,
                missed_pings,
                drain_tx,
                shutdown_tx,
            },
            SuperLinkTasks {
                reader,
                writer,
                disconnect_reason: tasks_reason,
            },
        )
    }

    pub async fn shutdown_graceful(&self, mut tasks: SuperLinkTasks, timeout: Duration) {
        self.closed.set(true);
        record_reason_once(&self.disconnect_reason, DisconnectReason::LocalShutdown);
        let _ = self.pending_poll.borrow_mut().take();
        let _ = self.drain_tx.send(true);
        let _ = tokio::time::timeout(timeout, &mut tasks.writer).await;
        self.shutdown_with_reason(DisconnectReason::LocalShutdown);
        tasks.abort();
    }

    pub fn shutdown(&self) {
        self.shutdown_with_reason(DisconnectReason::LocalShutdown);
    }

    fn shutdown_with_reason(&self, reason: DisconnectReason) {
        self.closed.set(true);
        record_reason_once(&self.disconnect_reason, reason);
        let _ = self.pending_poll.borrow_mut().take();
        if let Ok(mut cb) = self.peer_cb.try_borrow_mut() {
            *cb = None;
        }
        if let Ok(mut cb) = self.fault_cb.try_borrow_mut() {
            *cb = None;
        }
        let _ = self.shutdown_tx.send(true);
    }

    pub fn is_closed(&self) -> bool {
        self.closed.get()
    }

    pub fn disconnect_reason(&self) -> Option<DisconnectReason> {
        self.disconnect_reason.get()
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

    pub fn set_fault_handler<F>(&self, handler: F)
    where
        F: FnMut(Bytes) + 'static,
    {
        *self.fault_cb.borrow_mut() = Some(Box::new(handler));
    }

    pub fn clear_fault_handler(&self) {
        *self.fault_cb.borrow_mut() = None;
    }

    fn try_send_normal(&self, buf: Vec<u8>) -> Result<(), mpsc::error::TrySendError<Vec<u8>>> {
        let len = buf.len();
        let cur = self.queued_bytes.get();
        if cur > 0 && cur.saturating_add(len) > self.max_queued_bytes {
            return Err(mpsc::error::TrySendError::Full(buf));
        }
        self.tx.try_send(buf)?;
        self.queued_bytes.set(cur.saturating_add(len));
        Ok(())
    }

    pub fn queued_bytes(&self) -> usize {
        self.queued_bytes.get()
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
        match self.try_send_normal(buf) {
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
            let _ = self.try_send_normal(build_frame(TAG_OUT_SEND, &json));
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

    pub fn send_health(&self, gate_open: bool) -> bool {
        self.send_health_with_limit(gate_open, DEFAULT_MAX_MISSED_PINGS)
    }

    pub fn send_health_with_limit(&self, gate_open: bool, max_missed_pings: u32) -> bool {
        if self.closed.get() {
            return false;
        }
        let cur = self.rx_seq.get();
        match self.last_ping_rx_seq.get() {
            None => {
                // First ping establishes the baseline without burning a missed-ping slot.
                self.last_ping_rx_seq.set(Some(cur));
                self.missed_pings.set(0);
            }
            Some(prev) if cur != prev => {
                self.last_ping_rx_seq.set(Some(cur));
                self.missed_pings.set(0);
            }
            Some(_) => {
                let missed = self.missed_pings.get().saturating_add(1);
                self.missed_pings.set(missed);
                if missed >= max_missed_pings {
                    self.shutdown_with_reason(DisconnectReason::HealthTimeout);
                    return false;
                }
            }
        }
        if self
            .prio_tx
            .try_send(build_frame(TAG_PING, &[u8::from(gate_open)]))
            .is_err()
        {
            self.shutdown_with_reason(DisconnectReason::HealthTimeout);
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
                self.shutdown_with_reason(DisconnectReason::PeerClosed);
                return Err(io::Error::new(
                    io::ErrorKind::BrokenPipe,
                    "super-node disconnected",
                ));
            }
            Err(_) => {
                let _ = self.pending_poll.borrow_mut().take();
                self.shutdown_with_reason(DisconnectReason::PollTimeout);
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
                    self.shutdown_with_reason(DisconnectReason::PeerClosed);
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
                        self.shutdown_with_reason(DisconnectReason::PollTimeout);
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
    use std::os::fd::IntoRawFd;

    #[tokio::test(flavor = "current_thread")]
    async fn poll_timeout_records_reason_and_priority_frames_preempt_normal_queue() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                parent_std.set_nonblocking(true).unwrap();
                let mut parent = UnixStream::from_std(parent_std).unwrap();

                let server = tokio::task::spawn_local(async move {
                    let mut received = Vec::new();
                    let mut buf = [0u8; 256];
                    let deadline = tokio::time::Instant::now() + Duration::from_millis(60);
                    loop {
                        match tokio::time::timeout_at(deadline, parent.read(&mut buf)).await {
                            Ok(Ok(0)) | Err(_) => break,
                            Ok(Ok(n)) => received.extend_from_slice(&buf[..n]),
                            Ok(Err(_)) => break,
                        }
                    }
                    assert!(received.windows(6).any(|w| w == [0, 0, 0, 2, TAG_PING, 0]));
                    assert!(received.windows(6).any(|w| w == [0, 0, 0, 2, TAG_PING, 1]));
                    assert!(received.windows(5).any(|w| w == [0, 0, 0, 1, TAG_POLL_REQ]));
                    tokio::time::sleep(Duration::from_millis(250)).await;
                });

                let (link, mut tasks) = SuperLink::from_fd(child_std.into_raw_fd()).unwrap();
                for _ in 0..512 {
                    link.send_peer("2", Bytes::from_static(b"fill"))
                        .expect("queue accept");
                }
                link.send_health(false);
                link.send_health(true);

                let huge = Bytes::from(vec![0u8; MAX_FRAME_LEN + 1]);
                let err = link.send_peer("2", huge).unwrap_err();
                assert_eq!(err.kind(), io::ErrorKind::InvalidInput);

                let poll_err = link
                    .poll_with_timeout::<serde_json::Value>(Duration::from_millis(50))
                    .await
                    .unwrap_err();
                assert_eq!(poll_err.kind(), io::ErrorKind::TimedOut);
                assert!(link.is_closed());
                assert_eq!(
                    tasks.wait_disconnected().await,
                    DisconnectReason::PollTimeout
                );

                let after = link.send_peer("2", Bytes::from_static(b"x")).unwrap_err();
                assert_eq!(after.kind(), io::ErrorKind::BrokenPipe);

                let _ = server.await;
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn unix_socketpair_dispatches_fault_inject_flushes_priority_and_detects_peer_close() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                let child_raw = child_std.into_raw_fd();
                unsafe {
                    let fl = libc::fcntl(child_raw, libc::F_GETFD);
                    assert!(fl >= 0);
                    libc::fcntl(child_raw, libc::F_SETFD, fl & !libc::FD_CLOEXEC);
                }

                let (link, tasks) = SuperLink::from_fd(child_raw).unwrap();
                let fd_flags = unsafe { libc::fcntl(child_raw, libc::F_GETFD) };
                assert_ne!(fd_flags & libc::FD_CLOEXEC, 0);

                let seen_fault = Rc::new(RefCell::new(Bytes::new()));
                let seen_clone = seen_fault.clone();
                link.set_fault_handler(move |payload| {
                    *seen_clone.borrow_mut() = payload;
                });

                parent_std.set_nonblocking(true).unwrap();
                let mut parent = UnixStream::from_std(parent_std).unwrap();

                let fault_json = br#"{"type":"inject_bitflip"}"#;
                parent
                    .write_all(&build_frame(TAG_FAULT_INJECT, fault_json))
                    .await
                    .unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                assert_eq!(seen_fault.borrow().as_ref(), fault_json);

                link.send_out_priority(&serde_json::json!({"kind": "supervisor_fatal"}));
                link.shutdown_graceful(tasks, Duration::from_millis(200)).await;

                let mut buf = Vec::new();
                parent.read_to_end(&mut buf).await.unwrap();
                assert!(buf.len() > 5);
                assert_eq!(buf[4], TAG_OUT_SEND);
                let payload = std::str::from_utf8(&buf[5..]).unwrap();
                assert!(payload.contains("supervisor_fatal"));
                drop(parent);

                // Peer closing parent end delivers DisconnectReason::PeerClosed.
                let (parent2_std, child2_std) = StdUnixStream::pair().unwrap();
                let (link2, mut tasks2) = SuperLink::from_fd(child2_std.into_raw_fd()).unwrap();
                drop(parent2_std);
                let reason = tokio::time::timeout(
                    Duration::from_millis(200),
                    tasks2.wait_disconnected(),
                )
                .await
                .expect("wait_disconnected after parent close");
                assert_eq!(reason, DisconnectReason::PeerClosed);
                assert!(link2.is_closed());
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn send_health_detects_silent_or_backpressured_peer() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                parent_std.set_nonblocking(true).unwrap();
                let mut parent = UnixStream::from_std(parent_std).unwrap();
                let (link, mut tasks) = SuperLink::from_fd(child_std.into_raw_fd()).unwrap();

                // First ping establishes baseline and must never count as a miss even with limit=1.
                assert!(link.send_health_with_limit(true, 1));
                let mut hdr = [0u8; 4];
                parent.read_exact(&mut hdr).await.unwrap();
                let len = u32::from_be_bytes(hdr) as usize;
                let mut body = vec![0u8; len];
                parent.read_exact(&mut body).await.unwrap();
                assert_eq!(body, [TAG_PING, 1]);

                // Silent ping #1 (missed=1 < 3), then peer replies with PONG -> resets missed to 0.
                assert!(link.send_health_with_limit(true, 3));
                parent.write_all(&build_frame(TAG_PONG, &[])).await.unwrap();
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert!(link.send_health_with_limit(true, 3));

                // Three consecutive silent pings hit limit=3 and close with HealthTimeout.
                assert!(link.send_health_with_limit(true, 3));
                assert!(link.send_health_with_limit(true, 3));
                assert!(!link.send_health_with_limit(true, 3));
                assert!(link.is_closed());
                assert_eq!(
                    tasks.wait_disconnected().await,
                    DisconnectReason::HealthTimeout
                );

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
                assert_eq!(link2.disconnect_reason(), Some(DisconnectReason::HealthTimeout));
                tasks2.abort();
            })
            .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn poll_reports_broken_pipe_immediately_when_writer_closed() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (parent_std, child_std) = StdUnixStream::pair().unwrap();
                let (link, tasks) = SuperLink::from_fd(child_std.into_raw_fd()).unwrap();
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

    #[tokio::test(flavor = "current_thread")]
    async fn normal_tx_respects_byte_budget_and_disconnect_releases_callbacks() {
        let local = tokio::task::LocalSet::new();
        local
            .run_until(async {
                let (mut parent, child) = tokio::io::duplex(256);
                let (rd, wr) = tokio::io::split(child);
                let (link, mut tasks) = SuperLink::spawn_io(rd, wr, 4096);

                let dropped = Rc::new(Cell::new(false));
                struct DropFlag(Rc<Cell<bool>>);
                impl Drop for DropFlag {
                    fn drop(&mut self) {
                        self.0.set(true);
                    }
                }
                let flag = DropFlag(dropped.clone());
                link.set_peer_handler(move |_frame| {
                    let _ = &flag;
                });

                // Enqueue payloads larger than the 4 KiB budget while parent isn't reading.
                for _ in 0..16 {
                    link.send_peer("2", Bytes::from(vec![0xABu8; 1024]))
                        .expect("enqueue");
                }
                assert!(link.queued_bytes() <= 4096);

                // Drain from parent and verify queued_bytes returns to 0.
                let mut sink = [0u8; 512];
                let deadline = tokio::time::Instant::now() + Duration::from_millis(200);
                while link.queued_bytes() > 0 && tokio::time::Instant::now() < deadline {
                    let _ = tokio::time::timeout(Duration::from_millis(20), parent.read(&mut sink))
                        .await;
                }
                assert_eq!(link.queued_bytes(), 0);

                // Closing peer releases peer_cb without needing external clear_peer_handler().
                drop(parent);
                let _ = tokio::time::timeout(Duration::from_millis(200), tasks.wait_disconnected())
                    .await
                    .expect("disconnect");
                assert!(dropped.get());
            })
            .await;
    }
}
