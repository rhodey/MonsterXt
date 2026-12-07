use bytes::Bytes;
use monsterft::{
    Value,
    apply::{Apply, apply_sync},
    error::{Code, Error, Result},
    gate::{EventKind, Gate, GateEvent, GateOptions},
    local::{Received, SendFrame},
    net::tcpcluster::{TcpCluster, TcpOptions, TcpPeer},
    proc::{Options as ProcOptions, Proc},
    protocol::State,
    rusqlite::{Connection, params},
    storage::ProcRole,
};
use monsterxt_demo_bridge::protocol::{FtToSim, SimToFt};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    env,
    net::{SocketAddr, UdpSocket as StdUdpSocket},
    path::PathBuf,
    rc::Rc,
    time::Duration,
};
use tokio::{
    net::UdpSocket,
    signal::unix::{SignalKind, signal},
    sync::mpsc,
    task::LocalSet,
};

const NODES: [&str; 3] = ["1", "2", "3"];

fn error(message: impl Into<String>) -> Error {
    Error::new(Code::SupervisorError, message)
}

fn send_error(err: std::io::Error) -> Error {
    Error::new(Code::SendError, err.to_string())
}

fn deliver<T>(tx: &mpsc::Sender<T>, msg: T) -> Result<()> {
    tx.try_send(msg)
        .map_err(|e| Error::new(Code::SendError, e.to_string()))
}

fn parse_peers(spec: &str) -> Result<BTreeMap<String, TcpPeer>> {
    let mut map = BTreeMap::new();
    for entry in spec.split(',') {
        let Some((id, addr)) = entry.split_once('=') else {
            return Err(error(format!("invalid peer entry: {entry}")));
        };
        let sock: SocketAddr = addr
            .parse()
            .map_err(|e| error(format!("invalid peer address {addr}: {e}")))?;
        map.insert(
            id.to_owned(),
            TcpPeer {
                host: sock.ip().to_string(),
                port: sock.port(),
            },
        );
    }
    if map.len() != 3 {
        return Err(error("expected 3 peers in --peers"));
    }
    Ok(map)
}

fn state_str(s: &State) -> &'static str {
    match s {
        State::Follower => "follower",
        State::Candidate => "candidate",
        State::Leader => "leader",
    }
}

fn emit_sim(sock: &StdUdpSocket, addr: SocketAddr, msg: &FtToSim) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        let _ = sock.send_to(&bytes, addr);
    }
}

#[derive(Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
enum DbResult {
    Maneuver {
        mission_seq: u64,
        aircraft: u32,
        mode: u32,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
    },
    Stats {
        missions: i64,
        telemetry_rows: i64,
        faults: i64,
    },
}

fn apply_sql(db: &Connection, command: Option<&[u8]>) -> Result<Value> {
    if command.is_none() {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS mission_state (
                 id INTEGER PRIMARY KEY CHECK (id = 1),
                 mission_seq INTEGER NOT NULL,
                 aircraft INTEGER NOT NULL,
                 mode INTEGER NOT NULL,
                 target_alt_ft REAL NOT NULL,
                 target_ias_kt REAL NOT NULL,
                 param_deg REAL NOT NULL
             );
             INSERT OR IGNORE INTO mission_state VALUES (1, 0, 1, 1, 9000.0, 350.0, 25.0);
             CREATE TABLE IF NOT EXISTS telemetry_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 xt_run TEXT NOT NULL,
                 xt_seq INTEGER NOT NULL,
                 mode TEXT NOT NULL,
                 alt_ft REAL NOT NULL,
                 ias_kt REAL NOT NULL,
                 roll_deg REAL NOT NULL,
                 pitch_deg REAL NOT NULL,
                 imu_count INTEGER NOT NULL
             );
             CREATE TABLE IF NOT EXISTS fault_log (
                 id INTEGER PRIMARY KEY AUTOINCREMENT,
                 cluster TEXT NOT NULL,
                 node TEXT NOT NULL,
                 kind TEXT NOT NULL,
                 detail TEXT NOT NULL
             );",
        )?;
        return Ok(Value::Nil);
    }

    let raw = command.unwrap();
    let msg: SimToFt = serde_json::from_slice(raw)
        .map_err(|e| Error::new(Code::ApplyError, format!("bad ft command JSON: {e}")))?;

    let reply = match msg {
        SimToFt::IssueManeuver {
            aircraft,
            mode,
            target_alt_ft,
            target_ias_kt,
            param_deg,
        } => {
            db.execute(
                "UPDATE mission_state
                 SET mission_seq = mission_seq + 1,
                     aircraft = ?1,
                     mode = ?2,
                     target_alt_ft = ?3,
                     target_ias_kt = ?4,
                     param_deg = ?5
                 WHERE id = 1",
                params![
                    aircraft as i64,
                    mode as i64,
                    target_alt_ft as f64,
                    target_ias_kt as f64,
                    param_deg as f64
                ],
            )?;
            let mission_seq: i64 = db.query_row(
                "SELECT mission_seq FROM mission_state WHERE id = 1",
                [],
                |row| row.get(0),
            )?;
            DbResult::Maneuver {
                mission_seq: mission_seq as u64,
                aircraft,
                mode,
                target_alt_ft,
                target_ias_kt,
                param_deg,
            }
        }
        SimToFt::RecordTelemetry {
            xt_run,
            xt_seq,
            mode,
            alt_ft,
            ias_kt,
            roll_deg,
            pitch_deg,
            imu_count,
        } => {
            db.execute(
                "INSERT INTO telemetry_log (xt_run, xt_seq, mode, alt_ft, ias_kt, roll_deg, pitch_deg, imu_count)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
                params![
                    xt_run,
                    xt_seq,
                    mode,
                    alt_ft as f64,
                    ias_kt as f64,
                    roll_deg as f64,
                    pitch_deg as f64,
                    imu_count as i64
                ],
            )?;
            query_stats(db)?
        }
        SimToFt::RecordFault {
            cluster,
            node,
            kind,
            detail,
        } => {
            db.execute(
                "INSERT INTO fault_log (cluster, node, kind, detail) VALUES (?1, ?2, ?3, ?4)",
                params![cluster, node, kind, detail],
            )?;
            query_stats(db)?
        }
    };

    let json = serde_json::to_string(&reply)
        .map_err(|e| Error::new(Code::ApplyError, e.to_string()))?;
    Ok(Value::from(json))
}

fn query_stats(db: &Connection) -> Result<DbResult> {
    let missions: i64 = db.query_row(
        "SELECT mission_seq FROM mission_state WHERE id = 1",
        [],
        |r| r.get(0),
    )?;
    let telemetry_rows: i64 =
        db.query_row("SELECT COUNT(*) FROM telemetry_log", [], |r| r.get(0))?;
    let faults: i64 = db.query_row("SELECT COUNT(*) FROM fault_log", [], |r| r.get(0))?;
    Ok(DbResult::Stats {
        missions,
        telemetry_rows,
        faults,
    })
}

async fn run() -> Result<()> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut id = String::new();
    let mut data_dir = PathBuf::new();
    let mut peers_spec = String::new();
    let mut sim_bind = String::new();
    let mut sim_addr_str = String::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--id" => {
                i += 1;
                id = args.get(i).cloned().unwrap_or_default();
            }
            "--data-dir" => {
                i += 1;
                data_dir = PathBuf::from(args.get(i).cloned().unwrap_or_default());
            }
            "--peers" => {
                i += 1;
                peers_spec = args.get(i).cloned().unwrap_or_default();
            }
            "--sim-bind" => {
                i += 1;
                sim_bind = args.get(i).cloned().unwrap_or_default();
            }
            "--sim-addr" => {
                i += 1;
                sim_addr_str = args.get(i).cloned().unwrap_or_default();
            }
            other => return Err(error(format!("unknown argument: {other}"))),
        }
        i += 1;
    }

    if !NODES.contains(&id.as_str()) || data_dir.as_os_str().is_empty() {
        return Err(error("valid --id (1|2|3) and --data-dir are required"));
    }
    std::fs::create_dir_all(&data_dir)?;
    let peers = parse_peers(&peers_spec)?;
    let sim_addr: SocketAddr = sim_addr_str
        .parse()
        .map_err(|e| error(format!("invalid --sim-addr: {e}")))?;

    let tx_sock = Rc::new(StdUdpSocket::bind("0.0.0.0:0")?);
    tx_sock.set_nonblocking(true)?;
    let rx_sock = UdpSocket::bind(&sim_bind).await?;

    let mut tcp = TcpCluster::open(&id, peers, TcpOptions::default()).await?;
    let tcp_sender = tcp.sender();
    let diag_id = id.clone();
    tcp.on_error(move |err| eprintln!("[ft-{diag_id}/tcp] {err}"));

    let mut local = BTreeMap::new();
    let mut receivers = BTreeMap::new();
    for role in ["procA", "procB", "procC", "apply"] {
        let (tx, rx) = mpsc::channel(128);
        local.insert(role.to_string(), tx);
        receivers.insert(role.to_string(), rx);
    }

    let remote = tcp_sender.clone();
    let send: SendFrame = Box::new(move |to, frame| {
        remote
            .send(to, frame)
            .map(|_| ())
            .map_err(send_error)
    });
    let local_send: SendFrame = Box::new(move |to, frame| {
        let tx = local
            .get(to)
            .ok_or_else(|| Error::new(Code::SendError, "unknown local destination"))?;
        deliver(
            tx,
            Received {
                from: "gate".into(),
                frame,
            },
        )
    });

    let gate_opts = GateOptions {
        local_timeout: Duration::from_secs(2),
        apply_timeout: Some(Duration::from_secs(4)),
        ..Default::default()
    };

    let nodes: Vec<String> = NODES.iter().map(|s| (*s).to_owned()).collect();
    let (gate, mut driver) = Gate::new(&id, nodes.clone(), send, local_send, gate_opts)?;

    let diag_id = id.clone();
    let diag_tx = tx_sock.clone();
    driver.diagnostics().on_error(move |err| {
        eprintln!("[ft-{diag_id}/gate] {err}");
        emit_sim(
            &diag_tx,
            sim_addr,
            &FtToSim::Fault {
                from: diag_id.clone(),
                kind: "ft_gate_error".into(),
                detail: err.to_string(),
            },
        );
    });

    // Spawn 3 Proc threads (DB1) and 1 Apply thread (DB2) sharing this node's SQLite data_dir.
    let mut proc_opts = ProcOptions::default();
    proc_opts.protocol.election_timeout = 500;
    proc_opts.protocol.append_timeout = 2_000;
    proc_opts.local_timeout = Duration::from_secs(2);

    let mut threads = Vec::new();
    for role in ProcRole::ALL {
        let node = id.clone();
        let all_nodes = nodes.clone();
        let path = data_dir.clone();
        let to_gate = gate.receiver();
        let incoming = receivers.remove(role.as_str()).unwrap();
        let opts = proc_opts.clone();
        threads.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                let local_send: SendFrame = Box::new(move |_, frame| {
                    deliver(&to_gate, (frame, Some(role.as_str().into())))
                });
                let mut proc = Proc::new(role, &node, all_nodes, local_send, path, opts)?;
                proc.diagnostics.on_error(move |err| {
                    eprintln!("[ft-{node}/{}] {err}", role.as_str());
                });
                proc.run(incoming).await
            })
        }));
    }

    {
        let node = id.clone();
        let path = data_dir.clone();
        let to_gate = gate.receiver();
        let incoming = receivers.remove("apply").unwrap();
        threads.push(std::thread::spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()?;
            rt.block_on(async move {
                let local_send: SendFrame =
                    Box::new(move |_, frame| deliver(&to_gate, (frame, Some("apply".into()))));
                let cb = apply_sync(|db, command, _| apply_sql(db, command));
                let mut apply = Apply::new(&node, path, cb)?;
                apply.diagnostics().on_error(move |err| {
                    eprintln!("[ft-{node}/apply] {err}");
                });
                apply.run(incoming, local_send).await
            })
        }));
    }

    let status_tx = tx_sock.clone();
    let status_id = id.clone();
    gate.on(EventKind::Change, move |event| {
        if let GateEvent::Change(st) = event {
            emit_sim(
                &status_tx,
                sim_addr,
                &FtToSim::Status {
                    from: status_id.clone(),
                    state: state_str(&st.state).into(),
                    leader: st.leader.clone(),
                    seq: st.seq,
                    followers: st.followers.clone(),
                },
            );
        }
    })?;

    let net_gate = gate.clone();
    let net_task = tokio::task::spawn_local(async move {
        while let Ok(Some(frame)) = tcp.recv().await {
            if net_gate.on_receive(frame, None).is_err() {
                break;
            }
        }
        tcp
    });

    let driver_task = tokio::task::spawn_local(driver.run());
    gate.open().await?;

    // Receive Ground Control requests over UDP and commit them through MonsterFt consensus.
    let rx_gate = gate.clone();
    let rx_tx = tx_sock.clone();
    let rx_id = id.clone();
    let udp_task = tokio::task::spawn_local(async move {
        let mut buf = [0u8; 4096];
        loop {
            let Ok((n, _)) = rx_sock.recv_from(&mut buf).await else {
                continue;
            };
            let payload = Bytes::copy_from_slice(&buf[..n]);
            let g = rx_gate.clone();
            let tx = rx_tx.clone();
            let node = rx_id.clone();
            tokio::task::spawn_local(async move {
                if let Ok((ft_seq, val)) = g.append(payload).await
                    && let Some(text) = val.as_str()
                    && let Ok(parsed) = serde_json::from_str::<DbResult>(text)
                {
                    match parsed {
                        DbResult::Maneuver {
                            mission_seq,
                            aircraft,
                            mode,
                            target_alt_ft,
                            target_ias_kt,
                            param_deg,
                        } => {
                            emit_sim(
                                &tx,
                                sim_addr,
                                &FtToSim::ManeuverCommitted {
                                    from: node,
                                    ft_seq,
                                    mission_seq,
                                    aircraft,
                                    mode,
                                    target_alt_ft,
                                    target_ias_kt,
                                    param_deg,
                                },
                            );
                        }
                        DbResult::Stats {
                            missions,
                            telemetry_rows,
                            faults,
                        } => {
                            emit_sim(
                                &tx,
                                sim_addr,
                                &FtToSim::BlackBoxStats {
                                    from: node,
                                    ft_seq,
                                    missions,
                                    telemetry_rows,
                                    faults,
                                },
                            );
                        }
                    }
                }
            });
        }
    });

    let mut sigterm = signal(SignalKind::terminate())?;
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {}
        _ = sigterm.recv() => {}
    }

    udp_task.abort();
    tcp_sender.stop();
    let _ = gate.close().await;
    if let Ok(mut tcp) = net_task.await {
        let _ = tcp.close().await;
    }
    let _ = driver_task.await;
    for t in threads {
        let _ = t.join();
    }
    Ok(())
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    LocalSet::new().run_until(run()).await
}
