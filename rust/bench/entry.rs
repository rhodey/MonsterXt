#[path = "../example2/common.rs"]
mod common;
#[path = "../example2/setup.rs"]
mod setup;
mod workload;

use monsterxt::{
    error::Result,
    gate::{EventKind, Gate, GateEvent, GateOptions},
    protocol::State,
    supervisor::{Supervisor, SupervisorOptions},
};
use serde::Deserialize;
use serde_json::json;
use setup::error;
use std::{cell::Cell, env, path::PathBuf, rc::Rc, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    signal::unix::{SignalKind, signal},
    task::LocalSet,
};

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum Request {
    Phase {
        batch_size: usize,
        window: usize,
        seconds: u64,
    },
    Verify {
        cmd_seq: i64,
    },
}

// The runner uses pipes only for trial control. All workload RPCs use Gate's transports.
async fn serve(gate: &Gate) -> Result<()> {
    let last_sync = Rc::new(Cell::new(0));
    let disagreed = Rc::new(Cell::new(false));
    let seq = last_sync.clone();
    let failed = disagreed.clone();
    gate.on(EventKind::Sync, move |event| {
        if let GateEvent::Sync {
            cmd_seq,
            quorum,
            disagree,
            ..
        } = event
        {
            seq.set(*cmd_seq);
            if !quorum || !disagree.is_empty() {
                failed.set(true);
            }
        }
    })?;
    gate.await_leader().await?;
    let status = gate.status();
    let run = status
        .run
        .ok_or_else(|| error("missing run after election"))?;
    println!("{}", json!({"leader":status.leader, "run":run}));

    let mut next_sample = 1;
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Some(line) = lines.next_line().await? {
        let request = serde_json::from_str(&line).map_err(|err| error(err.to_string()))?;
        match request {
            Request::Phase {
                batch_size,
                window,
                seconds,
            } => {
                if gate.status().state != State::Leader {
                    return Err(error("only the elected leader can run the workload"));
                }
                let phase =
                    workload::phase(gate, &run, &mut next_sample, batch_size, window, seconds)
                        .await?;
                println!("{}", json!(phase));
            }
            Request::Verify { cmd_seq } => {
                tokio::time::timeout(Duration::from_secs(10), async {
                    while last_sync.get() < cmd_seq {
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .map_err(|_| error("member did not apply the final SYNC"))?;
                if last_sync.get() != cmd_seq
                    || disagreed.get()
                    || gate.status().run.as_ref() != Some(&run)
                {
                    return Err(error("SYNC or run disagreement"));
                }
                println!("{}", json!({"verified":cmd_seq}));
            }
        }
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(member()).await
}

async fn member() -> Result<()> {
    let id = env::args()
        .nth(1)
        .ok_or_else(|| error("expected member ID"))?;
    let wasm = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/step.wasm");
    if !wasm.is_file() {
        return Err(error(format!(
            "build the WASM guest first: {}",
            wasm.display()
        )));
    }
    let gate_options = match env::var("MONSTERXT_CLOCK").as_deref() {
        Ok("0") => GateOptions {
            max_samples: 0,
            clock_sync_interval: Duration::ZERO,
            ..Default::default()
        },
        _ => GateOptions::default(),
    };
    let mut terminate = signal(SignalKind::terminate())?;
    let (supervisor, mut driver) = Supervisor::new(
        move || {
            setup::setup_with_options(
                id.clone(),
                wasm.clone(),
                "example2",
                31400,
                gate_options.clone(),
            )
        },
        SupervisorOptions::default(),
    )?;
    driver
        .diagnostics()
        .on_error(|err| eprintln!("supervisor: {err}"));
    let driver = tokio::task::spawn_local(driver.run());
    let work = async {
        supervisor.open().await?;
        let gate = supervisor.gate().ok_or_else(|| error("missing Gate"))?;
        tokio::select! {
            result = serve(&gate) => result,
            stopped = gate.wait_stopped() => Err(stopped),
        }
    };
    let result = tokio::select! {
        result = work => result,
        _ = terminate.recv() => Ok(()),
    };
    let closed = supervisor.close(true).await;
    driver.await.map_err(setup::join_error)?;
    result.and(closed)
}
