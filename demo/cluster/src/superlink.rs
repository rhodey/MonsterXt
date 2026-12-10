use bytes::Bytes;
use serde::{Serialize, de::DeserializeOwned};
use std::{
    cell::RefCell,
    io,
    rc::Rc,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::{mpsc, oneshot},
    task::JoinHandle,
};

pub const TAG_PEER_SEND: u8 = 0x01;
pub const TAG_PEER_RECV: u8 = 0x02;
pub const TAG_POLL_REQ: u8 = 0x03;
pub const TAG_POLL_RES: u8 = 0x04;
pub const TAG_OUT_SEND: u8 = 0x05;
pub const TAG_WORKER_PIDS: u8 = 0x06;

const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

type PeerCallback = Rc<RefCell<Option<Box<dyn FnMut(Bytes)>>>>;

/// Localhost TCP client connecting a Rust `xt-node` or `ft-node` to its managing Zig `super-node`.
/// Carries cluster `send`/`recv` frames, peripheral `poll` requests, event pushes, and worker PIDs.
#[derive(Clone)]
pub struct SuperLink {
    tx: mpsc::Sender<Vec<u8>>,
    peer_cb: PeerCallback,
    pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>>,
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
        let peer_cb: PeerCallback = Rc::new(RefCell::new(None));
        let pending_poll: Rc<RefCell<Option<oneshot::Sender<Vec<u8>>>>> =
            Rc::new(RefCell::new(None));

        let writer = tokio::task::spawn_local(async move {
            while let Some(buf) = rx.recv().await {
                if wr.write_all(&buf).await.is_err() {
                    break;
                }
            }
        });

        let cb_slot = peer_cb.clone();
        let poll_slot = pending_poll.clone();
        let reader = tokio::task::spawn_local(async move {
            let mut len_buf = [0u8; 4];
            loop {
                if rd.read_exact(&mut len_buf).await.is_err() {
                    break;
                }
                let len = u32::from_be_bytes(len_buf) as usize;
                if len == 0 || len > MAX_FRAME_LEN {
                    break;
                }
                let mut body = vec![0u8; len];
                if rd.read_exact(&mut body).await.is_err() {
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
            // Drop any waiter on disconnect.
            let _ = poll_slot.borrow_mut().take();
        });

        Ok((
            Self {
                tx,
                peer_cb,
                pending_poll,
            },
            SuperLinkTasks { reader, writer },
        ))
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
        let to_bytes = to.as_bytes();
        if to_bytes.len() > u8::MAX as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer id exceeds 255 bytes",
            ));
        }
        let total = (1 + 1 + to_bytes.len() + frame.len()) as u32;
        let mut buf = Vec::with_capacity(4 + total as usize);
        buf.extend_from_slice(&total.to_be_bytes());
        buf.push(TAG_PEER_SEND);
        buf.push(to_bytes.len() as u8);
        buf.extend_from_slice(to_bytes);
        buf.extend_from_slice(&frame);
        let _ = self.tx.try_send(buf);
        Ok(())
    }

    pub fn send_out<T: Serialize>(&self, msg: &T) {
        if let Ok(json) = serde_json::to_vec(msg) {
            let _ = self.tx.try_send(build_frame(TAG_OUT_SEND, &json));
        }
    }

    pub fn publish_worker_pids<T: Serialize>(&self, pids: &T) {
        if let Ok(json) = serde_json::to_vec(pids) {
            let _ = self.tx.try_send(build_frame(TAG_WORKER_PIDS, &json));
        }
    }

    pub async fn poll<T: DeserializeOwned>(&self) -> io::Result<T> {
        let (tx, rx) = oneshot::channel();
        *self.pending_poll.borrow_mut() = Some(tx);
        self.tx
            .send(build_frame(TAG_POLL_REQ, &[]))
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "super-node disconnected"))?;
        let bytes = rx
            .await
            .map_err(|_| io::Error::new(io::ErrorKind::BrokenPipe, "super-node poll cancelled"))?;
        serde_json::from_slice(&bytes)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))
    }
}
