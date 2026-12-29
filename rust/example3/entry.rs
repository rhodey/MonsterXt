#[path = "../example2/common.rs"]
mod common;
#[path = "../example2/setup.rs"]
mod setup;

use bytes::Bytes;
use monsterxt::{
    error::{Code, Error, Result},
    gate::{EventKind, GateEvent},
    protocol::State,
    supervisor::{Supervisor, SupervisorOptions},
};
use setup::{error, join_error};
use std::{path::PathBuf, time::Duration};
use tokio::{
    signal::unix::{SignalKind, signal},
    task::LocalSet,
};

struct StepOutput {
    status: u8,
    count: u64,
    sum: u64,
    timestamp: u64,
}

fn decode_output(bytes: &[u8]) -> StepOutput {
    assert_eq!(bytes.len(), 25);
    StepOutput {
        status: bytes[0],
        count: u64::from_le_bytes(bytes[1..9].try_into().unwrap()),
        sum: u64::from_le_bytes(bytes[9..17].try_into().unwrap()),
        timestamp: u64::from_le_bytes(bytes[17..25].try_into().unwrap()),
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(run()).await
}

async fn run() -> Result<()> {
    let id = std::env::args()
        .nth(1)
        .filter(|id| common::NODES.contains(&id.as_str()))
        .ok_or_else(|| error("expected nodeId 1, 2, or 3"))?;

    let reading: u64 = match id.as_str() {
        "1" => 10,
        "2" => 20,
        _ => 30,
    };

    let wasm_path = std::env::var_os("MONSTERXT_WASM")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/example3.wasm"));

    let factory_id = id.clone();
    let (supervisor, driver) = Supervisor::new(
        move || setup::setup(factory_id.clone(), wasm_path.clone(), "example3", 32400),
        SupervisorOptions::default(),
    )?;

    let diagnostic_id = id.clone();
    supervisor.on_error(move |error| {
        eprintln!("{diagnostic_id}/supervisor: {error}");
    });

    let driver = tokio::task::spawn_local(driver.run());
    let mut terminate = signal(SignalKind::terminate())?;

    let work = async {
        supervisor.open().await?;

        let gate = supervisor
            .gate()
            .ok_or_else(|| error("supervisor has no Gate"))?;

        gate.await_leader().await?;
        gate.await_event(EventKind::Clock, |_| Ok(true)).await?;

        let final_sync = gate.await_event(EventKind::Sync, |event| {
            Ok(matches!(event, GateEvent::Sync { cmd_seq, .. } if *cmd_seq >= 3))
        });

        // Each node submits a reading via sample(); Procs stamp and XXH3-frame it.
        gate.sample(Bytes::copy_from_slice(&reading.to_le_bytes()))?;

        if gate.status().state == State::Leader {
            drop(final_sync);
            let mut collected = Vec::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while collected.len() < common::NODES.len() {
                if let Some((_, entries)) = gate.samples()? {
                    collected.extend(entries);
                }
                if collected.len() >= common::NODES.len() {
                    break;
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::new(
                        Code::AppendTimeout,
                        "timed out waiting for samples",
                    ));
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            let frames: Vec<Bytes> = collected
                .iter()
                .map(|(_, _, _, frame)| frame.clone())
                .collect();

            // Leader passes raw XXH3-framed samples straight into WASM step() for verification.
            let (run, seq, values) = gate.append_batch(frames.clone()).await?;
            let mut last = None;
            for (i, value) in values.iter().enumerate() {
                let out = decode_output(value);
                assert_eq!(out.status, 0);
                println!(
                    "OK {run}/{seq}[{i}] from={} ts={} count={} sum={}",
                    collected[i].0, out.timestamp, out.count, out.sum
                );
                last = Some(out);
            }
            let last = last.unwrap();
            assert_eq!(last.count, 3);
            assert_eq!(last.sum, 60);

            // Tampering with 1 bit in a raw frame is rejected by WASM step() without mutating state.
            let mut tampered = frames[0].to_vec();
            let idx = tampered.len() - 1;
            tampered[idx] ^= 0x01;
            let (bad_run, bad_seq, bad_value) = gate.append(Bytes::from(tampered)).await?;
            let bad = decode_output(&bad_value);
            assert_eq!(bad.status, 1);
            assert_eq!(bad.count, 3);
            assert_eq!(bad.sum, 60);
            println!(
                "REJECTED {bad_run}/{bad_seq} status={} count={} sum={}",
                bad.status, bad.count, bad.sum
            );

            // Allow the final SYNC to reach followers before exiting.
            tokio::time::sleep(Duration::from_millis(200)).await;
        } else if gate.status().commit_seq < 4 {
            final_sync.await?;
        }

        Ok(())
    };

    let result = tokio::select! {
        result = work => result,
        result = tokio::signal::ctrl_c() => result.map_err(Error::from),
        _ = terminate.recv() => Ok(()),
    };

    let closed = supervisor.close(true).await;
    driver.await.map_err(join_error)?;

    result.and(closed)
}
