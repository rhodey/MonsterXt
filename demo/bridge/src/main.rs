use monsterxt_demo_bridge::{
    protocol::{NodeToSim, SimToNode},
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
           --cluster               Fly aircraft using a live 3-node MonsterXt Rust cluster\n\
         \n\
         Options:\n\
           --addr HOST:PORT        X-Plane UDP address (default 127.0.0.1:49000)\n\
           --hz N                  RREF telemetry frequency in Hz (default 20, 30 for fly/cluster)\n\
           --seconds N             Duration in seconds (default 5 probe, 0 = Ctrl+C fly/cluster)\n\
           --wasm PATH             Path to autopilot step.wasm\n\
           --aircraft c172|f14     Aircraft profile (default c172)\n\
           --mode orbit|level|roll|barrel|loop|show\n\
                                   Autopilot mode or automated airshow (default orbit)\n\
           --alt FT                Target altitude in feet (default 0 = hold altitude on unpause)\n\
           --ias KT                Target IAS in knots (default 100 c172, 350 f14)\n\
           --bank DEG              Orbit bank angle in degrees (default 20 c172, 25 f14)\n\
           --hdg DEG               Target heading in degrees for --mode level (default 0 = hold current)\n\
           --chaos                 Enable automated live fault injection in --cluster mode\n\
           --strict-timeouts       Use tight Pi defaults (100ms election) instead of laptop timeouts\n\
           --external-nodes        Connect to already-running xt-node instances instead of spawning locally"
    );
    std::process::exit(2);
}

const SHOW_SEQUENCE: &[u32] = &[MODE_AILERON_ROLL, MODE_BARREL_ROLL, MODE_LOOP];
const NODE_IDS: [&str; 3] = ["1", "2", "3"];
const DEFAULT_PEERS: &str = "1=127.0.0.1:32401,2=127.0.0.1:32402,3=127.0.0.1:32403";
const BRIDGE_UDP_BIND: &str = "127.0.0.1:49100";

fn node_sim_addr(id: &str) -> SocketAddr {
    let port: u16 = match id {
        "1" => 49101,
        "2" => 49102,
        _ => 49103,
    };
    SocketAddr::from(([127, 0, 0, 1], port))
}

fn spawn_xt_node(id: &str, wasm_path: &Path, laptop_timeouts: bool) -> io::Result<Child> {
    let exe = env::current_exe()?;
    let bin_dir = exe
        .parent()
        .ok_or_else(|| io::Error::other("missing binary directory"))?;
    let xt_node = bin_dir.join("xt-node");
    if !xt_node.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("xt-node binary not found at {}", xt_node.display()),
        ));
    }
    let sim_bind = node_sim_addr(id).to_string();
    let mut cmd = Command::new(xt_node);
    cmd.args([
        "--id",
        id,
        "--wasm",
        &wasm_path.to_string_lossy(),
        "--peers",
        DEFAULT_PEERS,
        "--sim-bind",
        &sim_bind,
        "--sim-addr",
        BRIDGE_UDP_BIND,
    ])
    .stdin(Stdio::null())
    .stdout(Stdio::inherit())
    .stderr(Stdio::inherit());
    if laptop_timeouts {
        cmd.env("MONSTERXT_LAPTOP_TIMEOUTS", "1");
    }
    cmd.spawn()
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

fn send_to_node(sock: &UdpSocket, id: &str, msg: &SimToNode) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        let _ = sock.send_to(&bytes, node_sim_addr(id));
    }
}

fn broadcast_to_nodes(sock: &UdpSocket, msg: &SimToNode) {
    if let Ok(bytes) = serde_json::to_vec(msg) {
        for id in NODE_IDS {
            let _ = sock.send_to(&bytes, node_sim_addr(id));
        }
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
    laptop_timeouts: bool,
    external_nodes: bool,
) -> io::Result<()> {
    let sim_sock = UdpSocket::bind(BRIDGE_UDP_BIND)?;
    sim_sock.set_nonblocking(true)?;

    let mut children: BTreeMap<String, Child> = BTreeMap::new();
    if !external_nodes {
        println!(
            "Launching 3 local MonsterXt nodes (1, 2, 3, timeouts={})...",
            if laptop_timeouts { "laptop" } else { "strict" }
        );
        for id in NODE_IDS {
            children.insert(id.to_string(), spawn_xt_node(id, wasm_path, laptop_timeouts)?);
        }
    }

    let mut mission_seq: u64 = 1;
    let base_mode = if initial_mode == MODE_LEVEL_HOLD {
        MODE_LEVEL_HOLD
    } else {
        MODE_ORBIT
    };
    let base_param = if base_mode == MODE_ORBIT { bank } else { hdg_deg };
    let base_cmd = SimToNode::Command {
        aircraft,
        mode: base_mode,
        mission_seq,
        target_alt_ft,
        target_ias_kt: ias_kt,
        param_deg: base_param,
    };

    let mut initial_maneuver_cmd = if initial_mode != MODE_ORBIT && initial_mode != MODE_LEVEL_HOLD {
        mission_seq += 1;
        Some(SimToNode::Command {
            aircraft,
            mode: initial_mode,
            mission_seq,
            target_alt_ft: 0.0,
            target_ias_kt: 0.0,
            param_deg: 1.0,
        })
    } else {
        None
    };

    println!(
        "Cluster bridge active on {} (aircraft={}, mode={}, chaos={} — unpause X-Plane with 'p', Ctrl+C to stop)",
        BRIDGE_UDP_BIND,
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
        chaos,
    );

    xp.subscribe_telemetry(hz)?;
    xp.set_joystick_override(true)?;

    let start = Instant::now();
    let total = (seconds > 0).then(|| Duration::from_secs(seconds));
    let mut last_print = Instant::now() - Duration::from_secs(1);
    let mut last_cmd_broadcast = Instant::now() - Duration::from_secs(5);
    let mut last_step: Option<Instant> = None;
    let mut show_idle_since: Option<Instant> = None;
    let mut show_idx: usize = 0;

    let mut state = FlightState::default();
    let mut packets: u64 = 0;
    let mut tick: u64 = 0;
    let mut controls_applied: u64 = 0;
    let mut active_leader: Option<String> = None;
    let mut active_run: Option<String> = None;
    let mut active_followers: Vec<String> = Vec::new();
    let mut last_control: Option<(String, i64, u64, u32, ControlOutput)> = None;
    let mut last_control_at: Option<Instant> = None;
    let mut neutral_sent = false;

    // Chaos Director state
    let mut next_chaos_at: Option<Instant> = None;
    let mut chaos_step: usize = 0;
    let mut corrupt_imu_node: Option<(String, Instant)> = None;
    let mut respawn_node: Option<(String, Instant)> = None;

    let mut udp_buf = [0u8; 4096];

    while !STOP.load(Ordering::Relaxed) && total.is_none_or(|limit| start.elapsed() < limit) {
        let now = Instant::now();

        // Periodically rebroadcast base RF command so newly elected leaders stay synced to safe orbit/level.
        if now.duration_since(last_cmd_broadcast) >= Duration::from_secs(2) {
            last_cmd_broadcast = now;
            broadcast_to_nodes(&sim_sock, &base_cmd);
        }

        // Respawn any killed local node when its outage window ends.
        if let Some((ref id, at)) = respawn_node
            && now >= at
        {
            let id = id.clone();
            respawn_node = None;
            if !external_nodes {
                println!(
                    "\n[CHAOS] >>> RESTARTING node {id} (watch automatic online repair!) <<<\n"
                );
                let _ = io::stdout().flush();
                if let Ok(child) = spawn_xt_node(&id, wasm_path, laptop_timeouts) {
                    children.insert(id, child);
                }
            }
        }

        // Clear expired IMU corruption.
        if let Some((ref id, until)) = corrupt_imu_node
            && now >= until
        {
            println!("\n[CHAOS] >>> IMU sensor on node {id} restored to normal <<<\n");
            let _ = io::stdout().flush();
            corrupt_imu_node = None;
        }

        // Drain all incoming UDP messages from the 3 MonsterXt nodes.
        while let Ok((n, _)) = sim_sock.recv_from(&mut udp_buf) {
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
                    active_leader = Some(from.clone());
                    active_run = Some(run);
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
                        let changed = active_leader.as_deref() != Some(from.as_str())
                            || active_run != run;
                        let followers_changed = active_followers != followers;
                        active_leader = Some(from.clone());
                        active_run = run.clone();
                        active_followers = followers.clone();
                        if changed {
                            show_idle_since = None;
                            println!(
                                "[CLUSTER] NEW LEADER node={} run={} followers={:?} clock={}",
                                from,
                                run.as_deref().unwrap_or("-"),
                                followers,
                                if clock_ready { "ready" } else { "syncing" }
                            );
                            let _ = io::stdout().flush();
                            broadcast_to_nodes(&sim_sock, &base_cmd);
                            if let Some(cmd) = initial_maneuver_cmd.take() {
                                broadcast_to_nodes(&sim_sock, &cmd);
                            }
                        } else if followers_changed {
                            println!(
                                "[CLUSTER] FOLLOWERS leader={} followers={:?}",
                                from, followers
                            );
                            let _ = io::stdout().flush();
                        }
                    } else if let Some(l) = leader
                        && active_leader.is_none()
                    {
                        active_leader = Some(l);
                    }
                }
                NodeToSim::Sync {
                    from,
                    cmd_seq,
                    quorum,
                    agree,
                    disagree,
                } => {
                    let tag = if !disagree.is_empty() {
                        "DISAGREEMENT"
                    } else if agree.len() < 3 {
                        "QUORUM 2/3"
                    } else {
                        "QUORUM 3/3 RESTORED"
                    };
                    println!(
                        "\n[CLUSTER] *** SYNC {tag} (via node {from}) seq={cmd_seq} quorum={quorum} agree={agree:?} disagree={disagree:?} ***\n"
                    );
                    let _ = io::stdout().flush();
                }
                NodeToSim::Fault { from, kind, detail } => {
                    println!("[CLUSTER] FAULT node={from} kind={kind}: {detail}");
                    let _ = io::stdout().flush();
                }
            }
        }

        // If no fresh cluster Control packet has arrived for >500ms while flying, center stick safely
        // instead of holding a stale aerobatic deflection during leader election.
        let control_fresh = last_control_at
            .is_some_and(|at| now.duration_since(at) < Duration::from_millis(500));
        if !state.paused && !control_fresh && last_control_at.is_some() && !neutral_sent {
            neutral_sent = true;
            active_leader = None;
            let _ = xp.set_yoke(0.0, 0.0, 0.0);
            let _ = xp.set_throttle(0.60);
            println!("[CLUSTER] NO FRESH CONTROL (>500ms) — centering stick while cluster elects");
            let _ = io::stdout().flush();
        }

        // Receive one X-Plane telemetry frame and fan out 3 independent IMU streams to the 3 Xt nodes.
        match xp.recv_into(&mut state) {
            Ok(fields) if fields > 0 => {
                packets += 1;
                if state.paused {
                    last_step = None;
                    show_idle_since = None;
                    if last_print.elapsed() >= Duration::from_secs(1) {
                        last_print = now;
                        println!(
                            "PAUSED | leader={} run={} | press 'p' in X-Plane to fly on 3-node MonsterXt cluster",
                            active_leader.as_deref().unwrap_or("electing..."),
                            active_run.as_deref().unwrap_or("-"),
                        );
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
                    send_to_node(&sim_sock, id, &SimToNode::Imu { tick, dt_s, sample });
                }

                // Airshow maneuver scheduler over multi-drop RF (only when cluster control is fresh).
                if show
                    && control_fresh
                    && let Some((_, _, _, _, out)) = &last_control
                {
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
                                "\n>>> RF UPLINK COMMAND #{}: {} (dir={:+.0}) <<<\n",
                                mission_seq,
                                mode_name(next_mode),
                                dir
                            );
                            let _ = io::stdout().flush();
                            let cmd = SimToNode::Command {
                                aircraft,
                                mode: next_mode,
                                mission_seq,
                                target_alt_ft: 0.0,
                                target_ias_kt: 0.0,
                                param_deg: dir,
                            };
                            broadcast_to_nodes(&sim_sock, &cmd);
                            show_idle_since = None;
                        }
                    } else {
                        show_idle_since = None;
                    }
                }

                // Chaos Director fault rotation: only inject when all 3 nodes are healthy in quorum.
                let cluster_healthy = control_fresh
                    && active_leader.is_some()
                    && respawn_node.is_none()
                    && corrupt_imu_node.is_none()
                    && last_control
                        .as_ref()
                        .is_some_and(|(_, _, _, scount, _)| *scount == 3);
                if chaos && cluster_healthy {
                    let scheduled = *next_chaos_at.get_or_insert(now + Duration::from_secs(10));
                    if now >= scheduled {
                        let fault = chaos_step % 4;
                        chaos_step += 1;
                        next_chaos_at = Some(now + Duration::from_secs(14));
                        let target_follower = pick_follower(active_leader.as_deref());
                        match fault {
                            0 => {
                                println!(
                                    "\n[CHAOS] >>> INJECTING CORRUPT IMU (+90° roll spike) on node {target_follower} for 4s (triplex median voter should ignore!) <<<\n"
                                );
                                corrupt_imu_node = Some((
                                    target_follower.to_string(),
                                    now + Duration::from_secs(4),
                                ));
                            }
                            1 => {
                                println!(
                                    "\n[CHAOS] >>> INJECTING COSMIC RAY BIT-FLIP into WASM RAM on node {target_follower} <<<\n"
                                );
                                send_to_node(&sim_sock, target_follower, &SimToNode::InjectBitflip);
                            }
                            2 if !external_nodes => {
                                println!(
                                    "\n[CHAOS] >>> KILLING FOLLOWER node {target_follower} (will restart in 3s for online repair!) <<<\n"
                                );
                                if let Some(child) = children.remove(target_follower) {
                                    stop_child(child);
                                }
                                respawn_node = Some((
                                    target_follower.to_string(),
                                    now + Duration::from_secs(3),
                                ));
                            }
                            3 if !external_nodes => {
                                if let Some(leader_id) = active_leader.clone() {
                                    println!(
                                        "\n[CHAOS] >>> KILLING XT LEADER node {leader_id} (watch mid-flight leader election!) <<<\n"
                                    );
                                    if let Some(child) = children.remove(&leader_id) {
                                        stop_child(child);
                                    }
                                    respawn_node =
                                        Some((leader_id, now + Duration::from_secs(3)));
                                }
                            }
                            _ => {}
                        }
                        let _ = io::stdout().flush();
                    }
                }

                if last_print.elapsed() >= Duration::from_millis(300) {
                    last_print = now;
                    if control_fresh
                        && let Some((ref ldr, seq, lat_us, scount, out)) = last_control
                    {
                        println!(
                            "L={} seq={:<5} imu={}/3 xt={:4.1}ms {:6}/{:5} | roll={:+6.1}° pitch={:+6.1}° IAS={:5.1}kt ALT={:6.0}ft | cmd=({:+.2},{:+.2},{:+.2}) thr={:.2}",
                            ldr,
                            seq,
                            scount,
                            lat_us as f64 / 1000.0,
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
                            "NO LEADER (neutral stick) | roll={:+6.1}° pitch={:+6.1}° IAS={:5.1}kt ALT={:6.0}ft",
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

    if !children.is_empty() {
        println!("Shutting down {} local MonsterXt nodes...", children.len());
        for (_, child) in children {
            stop_child(child);
        }
    }

    println!(
        "Cluster bridge stopped cleanly: {} X-Plane frames, {} consensus control steps applied.",
        packets, controls_applied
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
                "current".to_string()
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

                        if show {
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
