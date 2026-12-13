use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    cell::{Cell, RefCell},
    io,
    rc::Rc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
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

const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(5);

type PeerCallback = Rc<RefCell<Option<Box<dyn FnMut(Bytes)>>>>;

/// Localhost TCP client connecting a Rust `xt-node` or `ft-node` to its managing Zig `super-node`.
/// Carries cluster `send`/`recv` frames, peripheral `poll` requests, event pushes, and worker PIDs.
#[derive(Clone)]
pub struct SuperLink {
    tx: mpsc::Sender<Vec<u8>>,
    prio_tx: mpsc::Sender<Vec<u8>>,
    peer_cb: PeerCallback,
    pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>>,
    closed: Rc<Cell<bool>>,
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

impl SuperLink {
    pub async fn connect(addr: &str) -> io::Result<(Self, SuperLinkTasks)> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        let (mut rd, mut wr) = stream.into_split();

        let (tx, mut rx) = mpsc::channel::<Vec<u8>>(512);
        let (prio_tx, mut prio_rx) = mpsc::channel::<Vec<u8>>(64);
        let peer_cb: PeerCallback = Rc::new(RefCell::new(None));
        let pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>> =
            Rc::new(RefCell::new(None));
        let closed = Rc::new(Cell::new(false));
        let (shutdown_tx, mut shutdown_wr) = watch::channel(false);
        let mut shutdown_rd = shutdown_tx.subscribe();

        let closed_wr = closed.clone();
        let shutdown_tx_wr = shutdown_tx.clone();
        let writer = tokio::task::spawn_local(async move {
            loop {
                if *shutdown_wr.borrow() || closed_wr.get() {
                    break;
                }
                let buf = tokio::select! {
                    biased;
                    _ = shutdown_wr.wait_for(|&v| v) => break,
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
                    _ = shutdown_wr.wait_for(|&v| v) => break,
                    res = wr.write_all(&buf) => res,
                };
                if write_res.is_err() {
                    break;
                }
            }
            closed_wr.set(true);
            let _ = shutdown_tx_wr.send(true);
        });

        let cb_slot = peer_cb.clone();
        let poll_slot = pending_poll.clone();
        let closed_rd = closed.clone();
        let shutdown_tx_rd = shutdown_tx.clone();
        let reader = tokio::task::spawn_local(async move {
            let mut len_buf = [0u8; 4];
            loop {
                if *shutdown_rd.borrow() || closed_rd.get() {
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
                        if let Some(cb) = cb_slot.borrow_mut().as_mut() {
                            cb(Bytes::copy_from_slice(payload));
                        }
                    }
                    TAG_POLL_RES => {
                        if let Some(reply) = poll_slot.borrow_mut().take() {
                            let _ = reply.send(payload.to_vec());
                        }
                    }
                    _ => {}
                }
            }
            // Drop any waiter on disconnect and ensure writer closes too.
            closed_rd.set(true);
            let _ = poll_slot.borrow_mut().take();
            let _ = shutdown_tx_rd.send(true);
        });

        Ok((
            Self {
                tx,
                prio_tx,
                peer_cb,
                pending_poll,
                closed,
                shutdown_tx,
            },
            SuperLinkTasks { reader, writer },
        ))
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

    pub fn send_health(&self, gate_open: bool) {
        if self.closed.get() {
            return;
        }
        let _ = self
            .prio_tx
            .try_send(build_frame(TAG_PING, &[u8::from(gate_open)]));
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
        let (tx, rx) = oneshot::channel();
        *self.pending_poll.borrow_mut() = Some(tx);
        let io_res = tokio::time::timeout(timeout, async {
            self.prio_tx
                .send(build_frame(TAG_POLL_REQ, &[]))
                .await
                .map_err(|_| {
                    io::Error::new(io::ErrorKind::BrokenPipe, "super-node disconnected")
                })?;
            rx.await.map_err(|_| {
                io::Error::new(io::ErrorKind::BrokenPipe, "super-node poll cancelled")
            })
        })
        .await;
        let bytes = match io_res {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(err)) => {
                let _ = self.pending_poll.borrow_mut().take();
                self.shutdown();
                return Err(err);
            }
            Err(_) => {
                self.shutdown();
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "super-node poll timed out",
                ));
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
}
