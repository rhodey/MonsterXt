mod xplane;

use std::env;
use std::io;
use std::time::{Duration, Instant};
use xplane::{DEFAULT_ADDR, FlightState, XPlaneUdp};

fn usage() -> ! {
    eprintln!(
        "Usage: monsterxt-demo-bridge [--addr 127.0.0.1:49000] [--hz 20] [--seconds 5] [--wiggle]"
    );
    std::process::exit(2);
}

fn main() -> io::Result<()> {
    let mut addr = DEFAULT_ADDR.to_string();
    let mut hz: i32 = 20;
    let mut seconds: u64 = 5;
    let mut wiggle = false;

    let mut args = env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--addr" => addr = args.next().unwrap_or_else(|| usage()),
            "--hz" => hz = args.next().and_then(|v| v.parse().ok()).unwrap_or_else(|| usage()),
            "--seconds" => {
                seconds = args
                    .next()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or_else(|| usage())
            }
            "--wiggle" => wiggle = true,
            "-h" | "--help" => usage(),
            _ => usage(),
        }
    }

    let xp = XPlaneUdp::connect(&addr)?;
    println!(
        "Connecting to X-Plane 12 at {} from {} ({} Hz, {}s, wiggle={})",
        addr,
        xp.local_addr()?,
        hz,
        seconds,
        wiggle
    );
    xp.subscribe_telemetry(hz)?;

    if wiggle {
        xp.set_joystick_override(true)?;
    }

    let start = Instant::now();
    let total = Duration::from_secs(seconds);
    let mut last_print = Instant::now() - Duration::from_secs(1);
    let mut state = FlightState::default();
    let mut packets: u64 = 0;

    while start.elapsed() < total {
        if wiggle {
            let t = start.elapsed().as_secs_f32();
            let roll = 0.5 * (t * std::f32::consts::TAU * 0.5).sin();
            let pitch = 0.3 * (t * std::f32::consts::TAU * 0.5).cos();
            xp.set_yoke(roll, pitch, 0.0)?;
        }

        match xp.recv_into(&mut state) {
            Ok(fields) if fields > 0 => {
                packets += 1;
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

    if wiggle {
        let _ = xp.set_yoke(0.0, 0.0, 0.0);
        let _ = xp.set_joystick_override(false);
    }
    let _ = xp.unsubscribe_telemetry();

    if packets == 0 {
        eprintln!(
            "No RREF packets received from {}. Check that X-Plane 12 is running and UDP receive port is {}.",
            addr, addr
        );
    } else {
        println!(
            "Done: received {} RREF packets (~{:.1} pkt/s).",
            packets,
            packets as f64 / start.elapsed().as_secs_f64().max(0.001)
        );
    }
    Ok(())
}
