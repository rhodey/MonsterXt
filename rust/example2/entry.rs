mod common;
mod setup;

use monsterxt::{
    error::{Error, Result},
    supervisor::{Supervisor, SupervisorOptions},
};
use setup::{error, join_error};
use std::path::PathBuf;
use tokio::{
    signal::unix::{SignalKind, signal},
    task::LocalSet,
};

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(run()).await
}

async fn run() -> Result<()> {
    let id = std::env::args()
        .nth(1)
        .filter(|id| common::NODES.contains(&id.as_str()))
        .ok_or_else(|| error("expected nodeId 1, 2, or 3"))?;

    let wasm_path = std::env::var_os("MONSTERXT_WASM")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("target/step.wasm"));

    // Supervisor calls this factory again for every replacement attempt.
    let factory_id = id.clone();
    let (supervisor, mut driver) = Supervisor::new(
        move || setup::setup(factory_id.clone(), wasm_path.clone(), "example2", 30400),
        SupervisorOptions::default(),
    )?;

    let diagnostic_id = id.clone();
    driver.diagnostics().on_error(move |error| {
        eprintln!("{diagnostic_id}/supervisor: {error}");
    });

    if std::env::var_os("MONSTERXT_SMOKE").is_some() {
        supervisor.on_open(|gate| {
            gate.on(monsterxt::gate::EventKind::Sync, |event| {
                if let monsterxt::gate::GateEvent::Sync { sync_seq, .. } = event {
                    println!("SYNC {sync_seq}");
                }
            })
            .expect("open Gate accepts event listeners");
        })?;
    }

    let driver = tokio::task::spawn_local(driver.run());
    let mut terminate = signal(SignalKind::terminate())?;

    let work = async {
        supervisor.open().await?;

        // The launcher stops nodes 2 and 3 after node 1 finishes.
        if id != "1" {
            return std::future::pending::<Result<()>>().await;
        }

        if std::env::var_os("MONSTERXT_SMOKE").is_some() {
            loop {
                if let Some(gate) = supervisor.gate() {
                    match gate.append(common::command()).await {
                        Ok((run, seq, value)) => println!(
                            "CMD {run}/{seq}: {}",
                            u64::from_le_bytes(value[..].try_into().unwrap())
                        ),
                        Err(error) => eprintln!("append: {error}"),
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(100)).await;
            }
        }

        let gate = supervisor
            .gate()
            .ok_or_else(|| error("supervisor has no Gate"))?;

        gate.await_leader().await?;

        // Queue the commands first so the leader can pair SYNC with the next CMD.
        let commands = (0..10)
            .map(|_| gate.append(common::command()))
            .collect::<Vec<_>>();

        for command in commands {
            let (run, seq, value) = command.await?;
            println!(
                "CMD {run}/{seq}: {}",
                u64::from_le_bytes(value[..].try_into().unwrap())
            );
        }

        Ok(())
    };

    // Run until node 1 finishes its demonstration or a shutdown signal arrives.
    let result = tokio::select! {
        result = work => result,
        result = tokio::signal::ctrl_c() => result.map_err(Error::from),
        _ = terminate.recv() => Ok(()),
    };

    // Graceful close lets the component owners close before their children exit.
    let closed = supervisor.close(true).await;
    driver.await.map_err(join_error)?;

    result.and(closed)
}
