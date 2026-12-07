mod wasm;
mod xplane;

use std::env;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use wasm::{
    AIRCRAFT_C172, AIRCRAFT_F14, AutopilotWasm, ImuSample, MODE_AILERON_ROLL, MODE_BARREL_ROLL,
    MODE_LEVEL_HOLD, MODE_LOOP, MODE_ORBIT, PHASE_IDLE, mode_name, phase_name,
};
use xplane::{DEFAULT_ADDR, FlightState, XPlaneUdp};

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
           --fly                   Fly aircraft using WASM autopilot\n\
         \n\
         Options:\n\
           --addr HOST:PORT        X-Plane UDP address (default 127.0.0.1:49000)\n\
           --hz N                  RREF telemetry frequency in Hz (default 20, 30 for --fly)\n\
           --seconds N             Duration in seconds (default 5 for probe, 0 = Ctrl+C for --fly)\n\
           --wasm PATH             Path to autopilot step.wasm\n\
           --aircraft c172|f14     Aircraft profile (default c172)\n\
           --mode orbit|level|roll|barrel|loop|show\n\
                                   Autopilot mode or automated airshow (default orbit)\n\
           --alt FT                Target altitude in feet (default 0 = hold altitude on unpause)\n\
           --ias KT                Target IAS in knots (default 100 c172, 350 f14)\n\
           --bank DEG              Orbit bank angle in degrees (default 20 c172, 25 f14)\n\
           --hdg DEG               Target heading in degrees for --mode level (default 0 = hold current)"
    );
    std::process::exit(2);
}

const SHOW_SEQUENCE: &[u32] = &[MODE_AILERON_ROLL, MODE_BARREL_ROLL, MODE_LOOP];

fn main() -> io::Result<()> {
    let mut addr = DEFAULT_ADDR.to_string();
    let mut hz: Option<i32> = None;
    let mut seconds: Option<u64> = None;
    let mut wiggle = false;
    let mut fly = false;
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

    let hz = hz.unwrap_or(if fly { 30 } else { 20 });
    let seconds = seconds.unwrap_or(if fly { 0 } else { 5 });
    let ias_kt = target_ias_kt.unwrap_or(if aircraft == AIRCRAFT_F14 {
        350.0
    } else {
        100.0
    });
    let bank = bank_deg.unwrap_or(if aircraft == AIRCRAFT_F14 { 25.0 } else { 20.0 });
    let mut mission_seq: u64 = 1;

    let mut autopilot = if fly {
        let mut ap = AutopilotWasm::load(&wasm_path)?;
        // Always establish base orbit/level configuration first so aerobatics know return_mode.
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

    let xp = XPlaneUdp::connect(&addr)?;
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

                        // Automated airshow scheduler: wait 6s in steady orbit, then fire next maneuver.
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
