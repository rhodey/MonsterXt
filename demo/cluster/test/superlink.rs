use bytes::Bytes;
use monsterxt_demo_cluster::superlink::{
    DisconnectReason, MAX_FRAME_LEN, SuperLink, TAG_FAULT_INJECT, TAG_OUT_SEND, TAG_PING,
    TAG_POLL_REQ, TAG_PONG, build_frame,
};
use std::{
    cell::RefCell, io, os::fd::IntoRawFd, os::unix::net::UnixStream as StdUnixStream, rc::Rc,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::UnixStream,
};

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
            link.shutdown_graceful(tasks, Duration::from_millis(200))
                .await;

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
            let reason =
                tokio::time::timeout(Duration::from_millis(200), tasks2.wait_disconnected())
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
            assert_eq!(
                link2.disconnect_reason(),
                Some(DisconnectReason::HealthTimeout)
            );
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

            let dropped = Rc::new(std::cell::Cell::new(false));
            struct DropFlag(Rc<std::cell::Cell<bool>>);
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
                let _ =
                    tokio::time::timeout(Duration::from_millis(20), parent.read(&mut sink)).await;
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

#[tokio::test(flavor = "current_thread")]
async fn wait_disconnected_writer_first_followed_by_shutdown_graceful_does_not_panic() {
    struct PendingReader;
    impl tokio::io::AsyncRead for PendingReader {
        fn poll_read(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &mut tokio::io::ReadBuf<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Pending
        }
    }

    struct FailingWriter;
    impl tokio::io::AsyncWrite for FailingWriter {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Err(io::Error::new(
                io::ErrorKind::BrokenPipe,
                "simulated write epipe",
            )))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }
    }

    let local = tokio::task::LocalSet::new();
    local
        .run_until(async {
            let (link, mut tasks) = SuperLink::spawn_io(PendingReader, FailingWriter, 4096);
            link.send_peer("2", Bytes::from_static(b"trigger-epipe"))
                .unwrap();

            let reason =
                tokio::time::timeout(Duration::from_millis(200), tasks.wait_disconnected())
                    .await
                    .expect("writer disconnect");
            assert_eq!(reason, DisconnectReason::PeerClosed);

            // Must NOT panic from double-polling `tasks.writer` inside `shutdown_graceful`.
            link.shutdown_graceful(tasks, Duration::from_millis(50))
                .await;
            assert_eq!(link.disconnect_reason(), Some(DisconnectReason::PeerClosed));
        })
        .await;
}
