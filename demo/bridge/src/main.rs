use monsterxt_demo_bridge::{
    protocol::{FtToSim, NodeToSim, SimToFt, SimToNode},
    wasm::{
        AIRCRAFT_C172, AIRCRAFT_F14, AutopilotWasm, ControlOutput, ImuSample, MODE_AILERON_ROLL,
        MODE_BARREL_ROLL, MODE_LEVEL_HOLD, MODE_LOOP, MODE_ORBIT, PHASE_IDLE, mode_name,
        phase_name,
    },
    xplane::{DEFAULT_ADDR, FlightState, XPlaneUdp},
};
use std::collections::BTreeMap;
use std::env;
use std::io::{self, Write};
use std::net::{SocketAddr, UdpSocket};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn on_sigint(_sig: libc::c_int) {
    STOP.store(true, Ordering::Relaxed);
}

fn install_sigint() {
    unsafe {
        libc::signal(libc::SIGINT, on_sigint as *const () as libc::sighandler_t);
        libc::signal(libc::SIGTERM, on_sigint as *const () as libc::sighandler_t);
    }
}

fn default_wasm_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../autopilot/target/step.wasm")
}

fn usage() -> ! {
    eprintln!(
        "Usage: monsterxt-demo-bridge [options]\n\
         \n\
         Modes:\n\
           (default)               Read-only telemetry probe\n\
           --wiggle                Deflect yoke gently to verify DREF writes\n\
           --fly                   Fly aircraft using standalone local WASM autopilot\n\
           --cluster               Fly aircraft on live 3-node MonsterXt + 3-node MonsterFt GCS\n\
         \n\
         Options:\n\
           --addr HOST:PORT        X-Plane UDP address (default 127.0.0.1:49000)\n\
           --hz N                  RREF telemetry frequency in Hz (default 20, 30 for fly/cluster)\n\
           --seconds N             Duration in seconds (default 5 probe, 0 = Ctrl+C fly/cluster)\n\
           --wasm PATH             Path to autopilot step.wasm\n\
           --aircraft c172|f14     Aircraft profile (default c172)\n\
           --mode orbit|level|roll|barrel|loop|show\n\
                                   Autopilot mode or automated airshow (default orbit)\n\
           --alt FT                Target altitude in feet (default 0 = aircraft box center)\n\
           --ias KT                Target IAS in knots (default 100 c172, 350 f14)\n\
           --bank DEG              Orbit bank angle in degrees (default 20 c172, 25 f14)\n\
           --hdg DEG               Target heading in degrees for --mode level (default 0 = hold current)\n\
           --chaos                 Enable automated 6-fault live chaos injection in --cluster mode\n\
           --no-gcs                Run --cluster with MonsterXt only (no MonsterFt Ground Control)\n\
           --strict-timeouts       Use tight Pi defaults (100ms election) instead of laptop timeouts\n\
           --external-nodes        Connect to already-running xt-node instances instead of spawning locally"
    );
    std::process::exit(2);
}

const SHOW_SEQUENCE: &[u32] = &[MODE_AILERON_ROLL, MODE_BARREL_ROLL, MODE_LOOP];
const NODE_IDS: [&str; 3] = ["1", "2", "3"];
const XT_PEERS: &str = "1=127.0.0.1:32401,2=127.0.0.1:32402,3=127.0.0.1:32403";
const FT_PEERS: &str = "1=127.0.0.1:33401,2=127.0.0.1:33402,3=127.0.0.1:33403";
const BRIDGE_XT_UDP_BIND: &str = "127.0.0.1:49100";
const BRIDGE_FT_UDP_BIND: &str = "127.0.0.1:49200";

fn xt_sim_addr(id: &str) -> SocketAddr {
    let port: u16 = match id {
        "1" => 49101,
        "2" => 49102,
        _ => 49103,
    };
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn ft_sim_addr(id: &str) -> SocketAddr {
    let port: u16 = match id {
        "1" => 49201,
        "2" => 49202,
        _ => 49203,
    };
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn sibling_binary(name: &str) -> io::Result<PathBuf> {
    let exe = env::current_exe()?;
    let bin_dir = exe
        .parent()
        .ok_or_else(|| io::Error::other("missing binary directory"))?;
    let bin = bin_dir.join(name);
    if !bin.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{name} binary not found at {}", bin.display()),
        ));
    }
    Ok(bin)
}

fn spawn_xt_node(id: &str, wasm_path: &Path, laptop_timeouts: bool) -> io::Result<Child> {
    let xt_node = sibling_binary("xt-node")?;
    let sim_bind = xt_sim_addr(id).to_string();
    let mut cmd = Command::new(xt_node);
    cmd.args([
        "--id",
        id,
        "--wasm",
        &wasm_path.to_string_lossy(),
        "--peers",
        XT_PEERS,
        "--sim-bind",
        &sim_bind,
        "--sim-addr",
        BRIDGE_XT_UDP_BIND,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::inherit())
    .stderr(Stdio::inherit());
    if laptop_timeouts {
        cmd.env("MONSTERXT_LAPTOP_TIMEOUTS", "1");
    }
    cmd.spawn()
}

fn spawn_ft_node(id: &str, gcs_root: &Path) -> io::Result<Child> {
    let ft_node = sibling_binary("ft-node")?;
    let data_dir = gcs_root.join(id);
    let sim_bind = ft_sim_addr(id).to_string();
    Command::new(ft_node)
        .args([
            "--id",
            id,
            "--data-dir",
            &data_dir.to_string_lossy(),
            "--peers",
            FT_PEERS,
            "--sim-bind",
            &sim_bind,
            "--sim-addr",
            BRIDGE_FT_UDP_BIND,
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::inherit())
        .stderr(Stdio::inherit())
        .spawn()
}

fn crash_child(mut child: Child) {
    // Simulate a sudden power-pull (SIGKILL) off the flight-loop thread so X-Plane/Xt never stall.
    std::thread::spawn(move || {
        let _ = child.kill();
        let _ = child.wait();
    });
}

fn stop_child(mut child: Child) {
    let pid = child.id() as libc::pid_t;
    unsafe {
        libc::kill(pid, libc::SIGTERM);
    }
    let deadline = Instant::now() + Duration::from_secs(3);
    while Instant::now() < deadline {
        if let Ok(Some(_)) = child.try_wait() {
            return;
        }
        std::thread::sleep(Duration::from_millis(25));
    }
    let _ = child.kill();
    let _ = child.wait();
}

fn send_to_xt(sock: &UdpSocket, id: &str, msg: &SimToNode) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        let _ = sock.send_to(&bytes, xt_sim_addr(id));
    }
}

fn broadcast_to_xt(sock: &UdpSocket, msg: &SimToNode) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        for id in NODE_IDS {
            let _ = sock.send_to(&bytes, xt_sim_addr(id));
        }
    }
}

fn send_to_ft(sock: &UdpSocket, target_id: &str, msg: &SimToFt) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        let _ = sock.send_to(&bytes, ft_sim_addr(target_id));
    }
}

fn pick_follower(leader: Option<&str>) -> &'static str {
    for id in NODE_IDS {
        if leader != Some(id) {
            return id;
        }
    }
    "2"
}

fn inside_start_box(aircraft: u32, alt_ft: f32) -> bool {
    if aircraft == AIRCRAFT_F14 {
        (7000.0..=12000.0).contains(&alt_ft)
    } else {
        (2800.0..=5000.0).contains(&alt_ft)
    }
}

#[allow(clippy::too_many_arguments)]
fn run_cluster_mode(
    xp: &XPlaneUdp,
    hz: i32,
    seconds: u64,
    wasm_path: &Path,
    aircraft: u32,
    initial_mode: u32,
    show: bool,
    target_alt_ft: f32,
    ias_kt: f32,
    bank: f32,
    hdg_deg: f32,
    chaos: bool,
    use_gcs: bool,
    laptop_timeouts: bool,
    external_nodes: bool,
) -> io::Result<()> {
    let xt_sock = UdpSocket::bind(BRIDGE_XT_UDP_BIND)?;
    xt_sock.set_nonblocking(true)?;
    let ft_sock = UdpSocket::bind(BRIDGE_FT_UDP_BIND)?;
    ft_sock.set_nonblocking(true)?;

    let gcs_dir = if use_gcs {
        Some(tempfile::Builder::new().prefix("mxt-gcs-").tempdir_in("/tmp")?)
    } else {
        None
    };

    let mut xt_children: BTreeMap<String, Child> = BTreeMap::new();
    if !external_nodes {
        println!(
            "Launching 3 local MonsterXt onboard nodes (1, 2, 3, timeouts={})...",
            if laptop_timeouts { "laptop" } else { "strict" }
        );
        for id in NODE_IDS {
            xt_children.insert(id.to_string(), spawn_xt_node(id, wasm_path, laptop_timeouts)?);
        }
    }

    let mut ft_children: BTreeMap<String, Child> = BTreeMap::new();
    if let Some(ref dir) = gcs_dir {
        println!(
            "Launching 3 local MonsterFt Ground Control nodes (SQLite at {})...",
            dir.path().display()
        );
        for id in NODE_IDS {
            ft_children.insert(id.to_string(), spawn_ft_node(id, dir.path())?);
        }
    }

    let mut local_mission_seq: u64 = 1;
    let base_mode = if initial_mode == MODE_LEVEL_HOLD {
        MODE_LEVEL_HOLD
    } else {
        MODE_ORBIT
    };
    let base_param = if base_mode == MODE_ORBIT { bank } else { hdg_deg };
    let base_cmd = SimToNode::Command {
        aircraft,
        mode: base_mode,
        mission_seq: local_mission_seq,
        target_alt_ft,
        target_ias_kt: ias_kt,
        param_deg: base_param,
    };

    let mut initial_maneuver_cmd = if initial_mode != MODE_ORBIT && initial_mode != MODE_LEVEL_HOLD {
        local_mission_seq += 1;
        Some(SimToNode::Command {
            aircraft,
            mode: initial_mode,
            mission_seq: local_mission_seq,
            target_alt_ft: 0.0,
            target_ias_kt: 0.0,
            param_deg: 1.0,
        })
    } else {
        None
    };

    println!(
        "Cluster bridge active (aircraft={}, mode={}, gcs={}, chaos={} — unpause X-Plane with 'p', Ctrl+C to stop)",
        if aircraft == AIRCRAFT_F14 {
            "f14"
        } else {
            "c172"
        },
        if show {
            "SHOW"
        } else {
            mode_name(initial_mode)
        },
        use_gcs,
        chaos,
    );
    let _ = io::stdout().flush();

    xp.subscribe_telemetry(hz)?;
    xp.set_joystick_override(true)?;

    let start = Instant::now();
    let total = (seconds > 0).then(|| Duration::from_secs(seconds));
    let mut last_print = Instant::now() - Duration::from_secs(1);
    let mut last_cmd_broadcast = Instant::now() - Duration::from_secs(5);
    let mut last_ft_telem = Instant::now();
    let mut last_step: Option<Instant> = None;
    let mut show_idle_since: Option<Instant> = None;
    let mut show_idx: usize = 0;

    let mut state = FlightState::default();
    let mut packets: u64 = 0;
    let mut tick: u64 = 0;
    let mut controls_applied: u64 = 0;

    // Xt cluster state
    let mut xt_leader: Option<String> = None;
    let mut xt_run: Option<String> = None;
    let mut xt_followers: Vec<String> = Vec::new();
    let mut last_control: Option<(String, i64, u64, u32, ControlOutput)> = None;
    let mut last_control_at: Option<Instant> = None;
    let mut neutral_sent = false;

    // Ft Ground Control state + Simulated RF link
    let mut ft_leader: Option<String> = None;
    let mut ft_followers: Vec<String> = Vec::new();
    let mut ft_db_rows: i64 = 0;
    let mut ft_missions: i64 = 0;
    let mut ft_faults: i64 = 0;
    let mut ft_maneuver_inflight: Option<Instant> = None;
    let mut rf_blackout_until: Option<Instant> = None;

    // Chaos Director state
    let mut next_chaos_at: Option<Instant> = None;
    let mut chaos_step: usize = 0;
    let mut corrupt_imu_node: Option<(String, Instant)> = None;
    let mut respawn_xt: Option<(String, Instant)> = None;
    let mut respawn_ft: Option<(String, Instant)> = None;

    let mut udp_buf = [0u8; 4096];

    while !STOP.load(Ordering::Relaxed) && total.is_none_or(|limit| start.elapsed() < limit) {
        let now = Instant::now();
        let rf_up = rf_blackout_until.is_none_or(|until| now >= until);

        // End RF blackout cleanly when timer expires.
        if let Some(until) = rf_blackout_until
            && now >= until
        {
            rf_blackout_until = None;
            println!("\n[CHAOS] >>> RF RADIO LINK RESTORED (Ft <-> Xt online) <<<\n");
            let _ = io::stdout().flush();
            broadcast_to_xt(&xt_sock, &base_cmd);
        }

        // Periodically rebroadcast base RF command when radio is up.
        if rf_up && now.duration_since(last_cmd_broadcast) >= Duration::from_secs(2) {
            last_cmd_broadcast = now;
            broadcast_to_xt(&xt_sock, &base_cmd);
        }

        // Respawn any killed Xt node.
        if let Some((ref id, at)) = respawn_xt
            && now >= at
        {
            let id = id.clone();
            respawn_xt = None;
            if !external_nodes {
                println!(
                    "\n[CHAOS] >>> RESTARTING Xt node {id} (watch automatic online repair!) <<<\n"
                );
                let _ = io::stdout().flush();
                if let Ok(child) = spawn_xt_node(&id, wasm_path, laptop_timeouts) {
                    xt_children.insert(id, child);
                }
            }
        }

        // Respawn any killed Ft Ground Control node (reopens its persistent SQLite directory!).
        if let Some((ref id, at)) = respawn_ft
            && now >= at
        {
            let id = id.clone();
            respawn_ft = None;
            if let Some(ref dir) = gcs_dir {
                println!(
                    "\n[CHAOS] >>> RESTARTING Ft Ground Control node {id} (SQLite catch-up/repair!) <<<\n"
                );
                let _ = io::stdout().flush();
                if let Ok(child) = spawn_ft_node(&id, dir.path()) {
                    ft_children.insert(id, child);
                }
            }
        }

        // Clear expired IMU corruption.
        if let Some((ref id, until)) = corrupt_imu_node
            && now >= until
        {
            println!("\n[CHAOS] >>> IMU sensor on Xt node {id} restored to normal <<<\n");
            let _ = io::stdout().flush();
            corrupt_imu_node = None;
        }

        // Drain incoming messages from MonsterFt Ground Control nodes.
        while let Ok((n, _)) = ft_sock.recv_from(&mut udp_buf) {
            let Ok(msg) = serde_json::from_slice::<FtToSim>(&udp_buf[..n]) else {
                continue;
            };
            match msg {
                FtToSim::Status {
                    from,
                    state: node_state,
                    leader,
                    followers,
                    ..
                } => {
                    if node_state == "leader" {
                        let changed = ft_leader.as_deref() != Some(from.as_str());
                        let f_changed = ft_followers != followers;
                        ft_leader = Some(from.clone());
                        ft_followers = followers.clone();
                        if changed {
                            println!(
                                "[FT-GCS] NEW LEADER ft-{} followers={:?}",
                                from, followers
                            );
                            let _ = io::stdout().flush();
                        } else if f_changed {
                            println!(
                                "[FT-GCS] FOLLOWERS leader=ft-{} followers={:?}",
                                from, followers
                            );
                            let _ = io::stdout().flush();
                        }
                    } else if let Some(l) = leader
                        && ft_leader.is_none()
                    {
                        ft_leader = Some(l);
                    }
                }
                FtToSim::ManeuverCommitted {
                    ft_seq,
                    mission_seq,
                    aircraft: ac,
                    mode,
                    target_alt_ft: alt,
                    target_ias_kt: ias,
                    param_deg,
                    ..
                } => {
                    ft_maneuver_inflight = None;
                    ft_missions = mission_seq as i64;
                    let xt_mission_seq = mission_seq + 10; // strictly above local base_cmd seq=1
                    if rf_up {
                        println!(
                            "\n>>> FT-GCS COMMITTED #{} (sqlite seq={}) -> RF UPLINK: {} (dir={:+.0}) <<<\n",
                            mission_seq,
                            ft_seq,
                            mode_name(mode),
                            param_deg
                        );
                        let _ = io::stdout().flush();
                        let cmd = SimToNode::Command {
                            aircraft: ac,
                            mode,
                            mission_seq: xt_mission_seq,
                            target_alt_ft: alt,
                            target_ias_kt: ias,
                            param_deg,
                        };
                        broadcast_to_xt(&xt_sock, &cmd);
                    } else {
                        println!(
                            "\n[RF] BLACKOUT — FT-GCS committed #{} ({}) to SQLite, uplink dropped; Xt flying autonomously\n",
                            mission_seq,
                            mode_name(mode)
                        );
                        let _ = io::stdout().flush();
                    }
                }
                FtToSim::BlackBoxStats {
                    missions,
                    telemetry_rows,
                    faults,
                    ..
                } => {
                    ft_missions = missions;
                    ft_db_rows = telemetry_rows;
                    ft_faults = faults;
                }
                FtToSim::Fault { from, kind, detail } => {
                    println!("[FT-GCS] FAULT ft-{from} kind={kind}: {detail}");
                    let _ = io::stdout().flush();
                }
            }
        }

        // Drain incoming messages from the 3 MonsterXt onboard nodes.
        while let Ok((n, _)) = xt_sock.recv_from(&mut udp_buf) {
            let Ok(msg) = serde_json::from_slice::<NodeToSim>(&udp_buf[..n]) else {
                continue;
            };
            match msg {
                NodeToSim::Control {
                    from,
                    run,
                    seq,
                    latency_us,
                    sample_count,
                    output,
                } => {
                    controls_applied += 1;
                    xt_leader = Some(from.clone());
                    xt_run = Some(run);
                    last_control_at = Some(now);
                    neutral_sent = false;
                    if !state.paused {
                        xp.set_yoke(output.roll, output.pitch, output.yaw)?;
                        xp.set_throttle(output.throttle)?;
                    }
                    last_control = Some((from, seq, latency_us, sample_count, output));
                }
                NodeToSim::Status {
                    from,
                    state: node_state,
                    leader,
                    run,
                    followers,
                    clock_ready,
                    ..
                } => {
                    if node_state == "leader" {
                        let changed = xt_leader.as_deref() != Some(from.as_str())
                            || xt_run != run;
                        let followers_changed = xt_followers != followers;
                        xt_leader = Some(from.clone());
                        xt_run = run.clone();
                        xt_followers = followers.clone();
                        if changed {
                            show_idle_since = None;
                            println!(
                                "[XT-FCC] NEW LEADER xt-{} run={} followers={:?} clock={}",
                                from,
                                run.as_deref().unwrap_or("-"),
                                followers,
                                if clock_ready { "ready" } else { "syncing" }
                            );
                            let _ = io::stdout().flush();
                            if rf_up {
                                broadcast_to_xt(&xt_sock, &base_cmd);
                                if let Some(cmd) = initial_maneuver_cmd.take() {
                                    broadcast_to_xt(&xt_sock, &cmd);
                                }
                            }
                            if use_gcs && rf_up && let Some(ref ft_l) = ft_leader {
                                send_to_ft(
                                    &ft_sock,
                                    ft_l,
                                    &SimToFt::RecordFault {
                                        cluster: "xt".into(),
                                        node: from.clone(),
                                        kind: "leader_elected".into(),
                                        detail: format!("run={}", run.as_deref().unwrap_or("-")),
                                    },
                                );
                            }
                        } else if followers_changed {
                            println!(
                                "[XT-FCC] FOLLOWERS leader=xt-{} followers={:?}",
                                from, followers
                            );
                            let _ = io::stdout().flush();
                        }
                    } else if let Some(l) = leader
                        && xt_leader.is_none()
                    {
                        xt_leader = Some(l);
                    }
                }
                NodeToSim::Sync {
                    from,
                    cmd_seq,
                    quorum,
                    agree,
                    disagree,
                } => {
                    println!(
                        "\n[XT-FCC] *** SYNC DISAGREEMENT (via xt-{from}) seq={cmd_seq} quorum={quorum} agree={agree:?} disagree={disagree:?} ***\n"
                    );
                    let _ = io::stdout().flush();
                }
                NodeToSim::Fault { from, kind, detail } => {
                    println!("[XT-FCC] FAULT xt-{from} kind={kind}: {detail}");
                    let _ = io::stdout().flush();
                    if use_gcs && rf_up && let Some(ref ft_l) = ft_leader {
                        send_to_ft(
                            &ft_sock,
                            ft_l,
                            &SimToFt::RecordFault {
                                cluster: "xt".into(),
                                node: from,
                                kind,
                                detail,
                            },
                        );
                    }
                }
            }
        }

        // Center stick safely if no fresh Xt control arrives for >500ms while flying.
        let control_fresh = last_control_at
            .is_some_and(|at| now.duration_since(at) < Duration::from_millis(500));
        if !state.paused && !control_fresh && last_control_at.is_some() && !neutral_sent {
            neutral_sent = true;
            xt_leader = None;
            let _ = xp.set_yoke(0.0, 0.0, 0.0);
            let _ = xp.set_throttle(0.60);
            println!("[XT-FCC] NO FRESH CONTROL (>500ms) — centering stick while cluster elects");
            let _ = io::stdout().flush();
        }

        // Receive X-Plane telemetry frame and fan out 3 independent IMU streams to the 3 Xt nodes.
        match xp.recv_into(&mut state) {
            Ok(fields) if fields > 0 => {
                packets += 1;
                if state.paused {
                    last_step = None;
                    show_idle_since = None;
                    if last_print.elapsed() >= Duration::from_secs(1) {
                        last_print = now;
                        println!(
                            "PAUSED | XT[leader={}] FT[leader={}] | press 'p' in X-Plane to fly",
                            xt_leader.as_deref().unwrap_or("electing..."),
                            if use_gcs {
                                ft_leader.as_deref().unwrap_or("electing...")
                            } else {
                                "off"
                            },
                        );
                        let _ = io::stdout().flush();
                    }
                    continue;
                }

                let dt_s = last_step
                    .map(|prev| now.duration_since(prev).as_secs_f32())
                    .unwrap_or(1.0 / hz as f32);
                last_step = Some(now);
                tick += 1;

                let base_sample = ImuSample::from(&state);
                for id in NODE_IDS {
                    let mut sample = base_sample;
                    if let Some((ref bad_id, _)) = corrupt_imu_node
                        && bad_id == id
                    {
                        sample.roll_deg = 90.0;
                        sample.roll_rate_dps = 120.0;
                    }
                    send_to_xt(&xt_sock, id, &SimToNode::Imu { tick, dt_s, sample });
                }

                // Periodic 1.5s black-box telemetry downlink: Xt -> Radio Sim -> Ft SQLite.
                if use_gcs
                    && rf_up
                    && control_fresh
                    && now.duration_since(last_ft_telem) >= Duration::from_millis(1500)
                    && let (Some(ft_l), Some(run), Some((_, seq, _, scount, out))) =
                        (&ft_leader, &xt_run, &last_control)
                {
                    last_ft_telem = now;
                    send_to_ft(
                        &ft_sock,
                        ft_l,
                        &SimToFt::RecordTelemetry {
                            xt_run: run.clone(),
                            xt_seq: *seq,
                            mode: mode_name(out.mode).into(),
                            alt_ft: state.alt_ft(),
                            ias_kt: state.ias_kt,
                            roll_deg: state.roll_deg,
                            pitch_deg: state.pitch_deg,
                            imu_count: *scount,
                        },
                    );
                }

                // Clear stale inflight Ft maneuver request after 2s.
                if ft_maneuver_inflight
                    .is_some_and(|t| now.duration_since(t) >= Duration::from_secs(2))
                {
                    ft_maneuver_inflight = None;
                }

                // Airshow maneuver scheduler: commits via Ft GCS -> RF multi-drop -> Xt.
                if show
                    && control_fresh
                    && inside_start_box(aircraft, state.alt_ft())
                    && let Some((_, _, _, _, out)) = &last_control
                {
                    if out.phase == PHASE_IDLE {
                        let idle_start = *show_idle_since.get_or_insert(now);
                        if now.duration_since(idle_start) >= Duration::from_secs(6)
                            && ft_maneuver_inflight.is_none()
                        {
                            let next_mode = SHOW_SEQUENCE[show_idx % SHOW_SEQUENCE.len()];
                            show_idx += 1;
                            let dir = if show_idx.is_multiple_of(2) {
                                -1.0
                            } else {
                                1.0
                            };
                            show_idle_since = None;

                            if use_gcs {
                                if let Some(ref ft_l) = ft_leader {
                                    ft_maneuver_inflight = Some(now);
                                    send_to_ft(
                                        &ft_sock,
                                        ft_l,
                                        &SimToFt::IssueManeuver {
                                            aircraft,
                                            mode: next_mode,
                                            target_alt_ft: 0.0,
                                            target_ias_kt: 0.0,
                                            param_deg: dir,
                                        },
                                    );
                                }
                            } else if rf_up {
                                local_mission_seq += 1;
                                println!(
                                    "\n>>> RF UPLINK COMMAND #{}: {} (dir={:+.0}) <<<\n",
                                    local_mission_seq,
                                    mode_name(next_mode),
                                    dir
                                );
                                let _ = io::stdout().flush();
                                broadcast_to_xt(
                                    &xt_sock,
                                    &SimToNode::Command {
                                        aircraft,
                                        mode: next_mode,
                                        mission_seq: local_mission_seq,
                                        target_alt_ft: 0.0,
                                        target_ias_kt: 0.0,
                                        param_deg: dir,
                                    },
                                );
                            }
                        }
                    } else {
                        show_idle_since = None;
                    }
                }

                // 6-Fault Chaos Director: fires only when both clusters are healthy and idle of prior faults.
                let xt_healthy = control_fresh
                    && xt_leader.is_some()
                    && respawn_xt.is_none()
                    && corrupt_imu_node.is_none()
                    && last_control
                        .as_ref()
                        .is_some_and(|(_, _, _, scount, _)| *scount == 3);
                let ft_healthy = !use_gcs
                    || (ft_leader.is_some() && respawn_ft.is_none() && ft_followers.len() == 2);
                if chaos && xt_healthy && ft_healthy && rf_up {
                    let scheduled = *next_chaos_at.get_or_insert(now + Duration::from_secs(10));
                    if now >= scheduled {
                        let total_faults = if use_gcs { 6 } else { 4 };
                        let fault = chaos_step % total_faults;
                        chaos_step += 1;
                        next_chaos_at = Some(now + Duration::from_secs(14));
                        let target_xt_follower = pick_follower(xt_leader.as_deref());
                        match fault {
                            0 => {
                                println!(
                                    "\n[CHAOS] >>> INJECTING CORRUPT IMU (+90° roll spike) on Xt node {target_xt_follower} for 4s (triplex median voter!) <<<\n"
                                );
                                corrupt_imu_node = Some((
                                    target_xt_follower.to_string(),
                                    now + Duration::from_secs(4),
                                ));
                            }
                            1 => {
                                println!(
                                    "\n[CHAOS] >>> INJECTING COSMIC RAY BIT-FLIP into WASM RAM on Xt node {target_xt_follower} <<<\n"
                                );
                                send_to_xt(
                                    &xt_sock,
                                    target_xt_follower,
                                    &SimToNode::InjectBitflip,
                                );
                            }
                            2 if !external_nodes => {
                                println!(
                                    "\n[CHAOS] >>> KILLING Xt FOLLOWER node {target_xt_follower} (will restart in 3s for online repair!) <<<\n"
                                );
                                if let Some(child) = xt_children.remove(target_xt_follower) {
                                    crash_child(child);
                                }
                                respawn_xt = Some((
                                    target_xt_follower.to_string(),
                                    now + Duration::from_secs(3),
                                ));
                            }
                            3 if !external_nodes => {
                                if let Some(leader_id) = xt_leader.clone() {
                                    println!(
                                        "\n[CHAOS] >>> KILLING Xt LEADER node {leader_id} (watch mid-flight leader election!) <<<\n"
                                    );
                                    if let Some(child) = xt_children.remove(&leader_id) {
                                        crash_child(child);
                                    }
                                    respawn_xt =
                                        Some((leader_id, now + Duration::from_secs(3)));
                                }
                            }
                            4 if use_gcs => {
                                let target_ft_follower = pick_follower(ft_leader.as_deref());
                                println!(
                                    "\n[CHAOS] >>> KILLING Ft GROUND CONTROL node {target_ft_follower} (SQLite continues on 2/3, restart in 4s!) <<<\n"
                                );
                                if let Some(child) = ft_children.remove(target_ft_follower) {
                                    crash_child(child);
                                }
                                respawn_ft = Some((
                                    target_ft_follower.to_string(),
                                    now + Duration::from_secs(4),
                                ));
                                if let Some(ref ft_l) = ft_leader {
                                    send_to_ft(
                                        &ft_sock,
                                        ft_l,
                                        &SimToFt::RecordFault {
                                            cluster: "ft".into(),
                                            node: target_ft_follower.into(),
                                            kind: "node_killed".into(),
                                            detail: "GCS follower killed for 4s".into(),
                                        },
                                    );
                                }
                            }
                            5 if use_gcs => {
                                println!(
                                    "\n[CHAOS] >>> INJECTING RF BLACKOUT (8s) — Ground Control link jammed, Xt flying autonomously! <<<\n"
                                );
                                rf_blackout_until = Some(now + Duration::from_secs(8));
                                if let Some(ref ft_l) = ft_leader {
                                    send_to_ft(
                                        &ft_sock,
                                        ft_l,
                                        &SimToFt::RecordFault {
                                            cluster: "rf".into(),
                                            node: "radio".into(),
                                            kind: "rf_blackout".into(),
                                            detail: "8s simulated RF jamming".into(),
                                        },
                                    );
                                }
                            }
                            _ => {}
                        }
                        let _ = io::stdout().flush();
                    }
                }

                if last_print.elapsed() >= Duration::from_millis(300) {
                    last_print = now;
                    let ft_summary = if use_gcs {
                        format!(
                            "FT[L={} m={} db={} f={}] RF[{}]",
                            ft_leader.as_deref().unwrap_or("-"),
                            ft_missions,
                            ft_db_rows,
                            ft_faults,
                            if rf_up { "UP" } else { "JAM" }
                        )
                    } else {
                        "FT[off]".to_string()
                    };
                    if control_fresh
                        && let Some((ref ldr, seq, lat_us, scount, out)) = last_control
                    {
                        println!(
                            "XT[L={} seq={:<4} imu={}/3 {:4.1}ms] {} {:6}/{:5} | roll={:+6.1}° pitch={:+6.1}° IAS={:5.1}kt ALT={:6.0}ft | cmd=({:+.2},{:+.2},{:+.2}) thr={:.2}",
                            ldr,
                            seq,
                            scount,
                            lat_us as f64 / 1000.0,
                            ft_summary,
                            mode_name(out.mode),
                            phase_name(out.phase),
                            state.roll_deg,
                            state.pitch_deg,
                            state.ias_kt,
                            state.alt_ft(),
                            out.roll,
                            out.pitch,
                            out.yaw,
                            out.throttle,
                        );
                    } else {
                        println!(
                            "XT[NO LEADER] {} | roll={:+6.1}° pitch={:+6.1}° IAS={:5.1}kt ALT={:6.0}ft",
                            ft_summary,
                            state.roll_deg,
                            state.pitch_deg,
                            state.ias_kt,
                            state.alt_ft(),
                        );
                    }
                    let _ = io::stdout().flush();
                }
            }
            Ok(_) => {}
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut => {}
            Err(e) => return Err(e),
        }
    }

    let _ = xp.set_yoke(0.0, 0.0, 0.0);
    let _ = xp.set_joystick_override(false);
    let _ = xp.unsubscribe_telemetry();

    if !xt_children.is_empty() {
        println!("Shutting down {} local MonsterXt nodes...", xt_children.len());
        for (_, child) in xt_children {
            stop_child(child);
        }
    }
    if !ft_children.is_empty() {
        println!("Shutting down {} local MonsterFt GCS nodes...", ft_children.len());
        for (_, child) in ft_children {
            stop_child(child);
        }
    }

    println!(
        "Cluster bridge stopped cleanly: {} X-Plane frames, {} Xt consensus steps, {} Ft SQLite telemetry rows, {} Ft missions.",
        packets, controls_applied, ft_db_rows, ft_missions
    );
    Ok(())
}

fn main() -> io::Result<()> {
    let mut addr = DEFAULT_ADDR.to_string();
    let mut hz: Option<i32> = None;
    let mut seconds: Option<u64> = None;
    let mut wiggle = false;
    let mut fly = false;
    let mut cluster = false;
    let mut chaos = false;
    let mut use_gcs = true;
    let mut laptop_timeouts = true;
    let mut external_nodes = false;
    let mut wasm_path = default_wasm_path();
    let mut aircraft = AIRCRAFT_C172;
    let mut mode = MODE_ORBIT;
    let mut show = false;
    let mut target_alt_ft: f32 = 0.0;
    let mut target_ias_kt: Option<f32> = None;
    let mut bank_deg: Option<f32> = None;
    let mut hdg_deg: f32 = 0.0;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => addr = args.next().unwrap_or_else(|| usage()),
            "--hz" => {
                hz = Some(
                    args.next()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| usage()),
                )
            }
            "--seconds" => {
                seconds = Some(
                    args.next()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| usage()),
                )
            }
            "--wiggle" => wiggle = true,
            "--fly" => fly = true,
            "--cluster" => cluster = true,
            "--chaos" => chaos = true,
            "--no-gcs" => use_gcs = false,
            "--strict-timeouts" => laptop_timeouts = false,
            "--external-nodes" => external_nodes = true,
            "--wasm" => wasm_path = PathBuf::from(args.next().unwrap_or_else(|| usage())),
            "--aircraft" => match args.next().as_deref() {
                Some("c172") => aircraft = AIRCRAFT_C172,
                Some("f14") => aircraft = AIRCRAFT_F14,
                _ => usage(),
            },
            "--mode" | "--maneuver" => match args.next().as_deref() {
                Some("orbit") => {
                    mode = MODE_ORBIT;
                    show = false;
                }
                Some("level") => {
                    mode = MODE_LEVEL_HOLD;
                    show = false;
                }
                Some("roll") => {
                    mode = MODE_AILERON_ROLL;
                    show = false;
                }
                Some("barrel") => {
                    mode = MODE_BARREL_ROLL;
                    show = false;
                }
                Some("loop") => {
                    mode = MODE_LOOP;
                    show = false;
                }
                Some("show") => {
                    mode = MODE_ORBIT;
                    show = true;
                }
                _ => usage(),
            },
            "--alt" => {
                target_alt_ft = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| usage())
            }
            "--ias" => {
                target_ias_kt = Some(
                    args.next()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| usage()),
                )
            }
            "--bank" => {
                bank_deg = Some(
                    args.next()
                        .and_then(|v| v.parse().ok())
                        .unwrap_or_else(|| usage()),
                )
            }
            "--hdg" => {
                hdg_deg = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| usage())
            }
            "-h" | "--help" => usage(),
            _ => usage(),
        }
    }

    install_sigint();

    let hz = hz.unwrap_or(if fly || cluster { 30 } else { 20 });
    let seconds = seconds.unwrap_or(if fly || cluster { 0 } else { 5 });
    let ias_kt = target_ias_kt.unwrap_or(if aircraft == AIRCRAFT_F14 {
        350.0
    } else {
        100.0
    });
    let bank = bank_deg.unwrap_or(if aircraft == AIRCRAFT_F14 { 25.0 } else { 20.0 });

    let xp = XPlaneUdp::connect(&addr)?;
    if cluster {
        return run_cluster_mode(
            &xp,
            hz,
            seconds,
            &wasm_path,
            aircraft,
            mode,
            show,
            target_alt_ft,
            ias_kt,
            bank,
            hdg_deg,
            chaos,
            use_gcs,
            laptop_timeouts,
            external_nodes,
        );
    }

    let mut mission_seq: u64 = 1;
    let mut autopilot = if fly {
        let mut ap = AutopilotWasm::load(&wasm_path)?;
        let base_mode = if mode == MODE_LEVEL_HOLD {
            MODE_LEVEL_HOLD
        } else {
            MODE_ORBIT
        };
        let base_param = if base_mode == MODE_ORBIT { bank } else { hdg_deg };
        ap.send_command(
            aircraft,
            base_mode,
            mission_seq,
            target_alt_ft,
            ias_kt,
            base_param,
        )?;
        if mode != MODE_ORBIT && mode != MODE_LEVEL_HOLD {
            mission_seq += 1;
            ap.send_command(aircraft, mode, mission_seq, 0.0, 0.0, 1.0)?;
        }
        println!(
            "Loaded WASM autopilot {} (aircraft={}, mode={}, alt={}, ias={}kt)",
            wasm_path.display(),
            if aircraft == AIRCRAFT_F14 {
                "f14"
            } else {
                "c172"
            },
            if show { "SHOW" } else { mode_name(mode) },
            if target_alt_ft > 0.0 {
                format!("{:.0}ft", target_alt_ft)
            } else {
                "box center".to_string()
            },
            ias_kt,
        );
        Some(ap)
    } else {
        None
    };

    println!(
        "Connected to X-Plane 12 at {} from {} ({} Hz, {} — Ctrl+C to stop)",
        addr,
        xp.local_addr()?,
        hz,
        if seconds == 0 {
            "continuous".to_string()
        } else {
            format!("{}s", seconds)
        }
    );
    xp.subscribe_telemetry(hz)?;

    let take_control = wiggle || fly;
    if take_control {
        xp.set_joystick_override(true)?;
    }

    let start = Instant::now();
    let total = (seconds > 0).then(|| Duration::from_secs(seconds));
    let mut last_print = Instant::now() - Duration::from_secs(1);
    let mut last_step: Option<Instant> = None;
    let mut show_idle_since: Option<Instant> = None;
    let mut show_idx: usize = 0;
    let mut state = FlightState::default();
    let mut packets: u64 = 0;
    let mut steps: u64 = 0;

    while !STOP.load(Ordering::Relaxed) && total.is_none_or(|limit| start.elapsed() < limit) {
        if wiggle && !fly {
            let t = start.elapsed().as_secs_f32();
            let roll = 0.5 * (t * std::f32::consts::TAU * 0.5).sin();
            let pitch = 0.3 * (t * std::f32::consts::TAU * 0.5).cos();
            xp.set_yoke(roll, pitch, 0.0)?;
        }

        match xp.recv_into(&mut state) {
            Ok(fields) if fields > 0 => {
                packets += 1;

                if let Some(ap) = autopilot.as_mut() {
                    if state.paused {
                        last_step = None;
                        show_idle_since = None;
                    } else {
                        let now = Instant::now();
                        let dt_s = last_step
                            .map(|prev| now.duration_since(prev).as_secs_f32())
                            .unwrap_or(1.0 / hz as f32);
                        last_step = Some(now);

                        let sample = ImuSample::from(&state);
                        let mut out = ap.step_sensor(dt_s, &[sample])?;
                        steps += 1;

                        if show && inside_start_box(aircraft, state.alt_ft()) {
                            if out.phase == PHASE_IDLE {
                                let idle_start = *show_idle_since.get_or_insert(now);
                                if now.duration_since(idle_start) >= Duration::from_secs(6) {
                                    let next_mode = SHOW_SEQUENCE[show_idx % SHOW_SEQUENCE.len()];
                                    show_idx += 1;
                                    mission_seq += 1;
                                    let dir = if show_idx.is_multiple_of(2) {
                                        -1.0
                                    } else {
                                        1.0
                                    };
                                    println!(
                                        "\n>>> AIRSHOW COMMAND #{}: {} (dir={:+.0}) <<<\n",
                                        mission_seq,
                                        mode_name(next_mode),
                                        dir
                                    );
                                    out = ap.send_command(
                                        aircraft,
                                        next_mode,
                                        mission_seq,
                                        0.0,
                                        0.0,
                                        dir,
                                    )?;
                                    show_idle_since = None;
                                }
                            } else {
                                show_idle_since = None;
                            }
                        }

                        xp.set_yoke(out.roll, out.pitch, out.yaw)?;
                        xp.set_throttle(out.throttle)?;

                        if last_print.elapsed() >= Duration::from_millis(250) {
                            last_print = now;
                            println!(
                                "step={:<5} {:6}/{:5} roll={:+6.1}° pitch={:+6.1}° PQR=({:+5.0},{:+4.0},{:+4.0}) IAS={:5.1}kt ALT={:6.0}ft | cmd=({:+.2},{:+.2},{:+.2}) thr={:.2}",
                                steps,
                                mode_name(out.mode),
                                phase_name(out.phase),
                                state.roll_deg,
                                state.pitch_deg,
                                state.roll_rate_dps,
                                state.pitch_rate_dps,
                                state.yaw_rate_dps,
                                state.ias_kt,
                                state.alt_ft(),
                                out.roll,
                                out.pitch,
                                out.yaw,
                                out.throttle,
                            );
                        }
                        continue;
                    }
                }

                if last_print.elapsed() >= Duration::from_millis(250) {
                    last_print = Instant::now();
                    println!(
                        "pkt={:<4} {:6} roll={:+6.1}° pitch={:+6.1}° hdg={:5.1}° PQR=({:+5.1},{:+5.1},{:+5.1}) IAS={:5.1}kt ALT={:6.0}ft VSI={:+5.0} yoke=({:+.2},{:+.2},{:+.2}) thr={:.2}",
                        packets,
                        if state.paused { "PAUSED" } else { "LIVE" },
                        state.roll_deg,
                        state.pitch_deg,
                        state.heading_deg,
                        state.roll_rate_dps,
                        state.pitch_rate_dps,
                        state.yaw_rate_dps,
                        state.ias_kt,
                        state.alt_ft(),
                        state.vsi_fpm,
                        state.yoke_roll,
                        state.yoke_pitch,
                        state.yoke_yaw,
                        state.throttle,
                    );
                }
            }
            Ok(_) => {}
            Err(e)
                if e.kind() == io::ErrorKind::WouldBlock
                    || e.kind() == io::ErrorKind::TimedOut => {}
            Err(e) => return Err(e),
        }
    }

    if take_control {
        let _ = xp.set_yoke(0.0, 0.0, 0.0);
        let _ = xp.set_joystick_override(false);
    }
    let _ = xp.unsubscribe_telemetry();

    println!(
        "Stopped cleanly: {} RREF packets, {} WASM autopilot steps.",
        packets, steps
    );
    Ok(())
}
