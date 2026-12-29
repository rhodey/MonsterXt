use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io,
    time::{Duration, Instant},
};

pub const INPUT_KIND_SENSOR: u32 = 1;
pub const INPUT_KIND_COMMAND: u32 = 2;
pub const INPUT_KIND_COMMAND_BATCH: u32 = 3;
pub const INPUT_KIND_SENSOR_FRAMES: u32 = 4;
pub const INPUT_KIND_COMMAND_FRAMES: u32 = 5;

pub const MODE_ORBIT: u32 = 0;
pub const MODE_AILERON_ROLL: u32 = 1;
pub const MODE_BARREL_ROLL: u32 = 2;
pub const MODE_LOOP: u32 = 3;
pub const MODE_HIGH_G_TURN: u32 = 4;
pub const MODE_DIVE: u32 = 5;

pub const PHASE_IDLE: u32 = 0;
pub const PHASE_ENTRY: u32 = 1;
pub const PHASE_EXEC: u32 = 2;
pub const PHASE_RECOVER: u32 = 3;

const SENSOR_INPUT_SIZE: usize = 160;
pub const COMMAND_INPUT_SIZE: usize = 32;
pub const COMMAND_BATCH_SIZE: usize = 104;
pub const CONTROL_OUTPUT_SIZE: usize = 40;

/// Standard IEEE 802.3 CRC32 (matches step.c and Zig std.hash.Crc32).
pub fn crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFF_FFFF;
    for &b in data {
        crc ^= b as u32;
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

pub fn mode_name(mode: u32) -> &'static str {
    match mode {
        MODE_ORBIT => "ORBIT",
        MODE_AILERON_ROLL => "ROLL",
        MODE_BARREL_ROLL => "BARREL",
        MODE_LOOP => "LOOP",
        MODE_HIGH_G_TURN => "TURN",
        MODE_DIVE => "DIVE",
        _ => "?",
    }
}

pub fn phase_name(phase: u32) -> &'static str {
    match phase {
        PHASE_IDLE => "IDLE",
        PHASE_ENTRY => "ENTRY",
        PHASE_EXEC => "EXEC",
        PHASE_RECOVER => "RECOV",
        _ => "?",
    }
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct ImuSample {
    pub roll_deg: f32,
    pub pitch_deg: f32,
    pub heading_deg: f32,
    pub roll_rate_dps: f32,
    pub pitch_rate_dps: f32,
    pub yaw_rate_dps: f32,
    pub ias_kt: f32,
    pub alt_ft: f32,
    pub vsi_fpm: f32,
    #[serde(default)]
    pub lat_deg: f32,
    #[serde(default)]
    pub lon_deg: f32,
    #[serde(default)]
    pub crc32: u32,
}

pub fn imu_sample_crc32(s: &ImuSample) -> u32 {
    let mut buf = [0u8; 44];
    buf[0..4].copy_from_slice(&s.roll_deg.to_le_bytes());
    buf[4..8].copy_from_slice(&s.pitch_deg.to_le_bytes());
    buf[8..12].copy_from_slice(&s.heading_deg.to_le_bytes());
    buf[12..16].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
    buf[16..20].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
    buf[20..24].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
    buf[24..28].copy_from_slice(&s.ias_kt.to_le_bytes());
    buf[28..32].copy_from_slice(&s.alt_ft.to_le_bytes());
    buf[32..36].copy_from_slice(&s.vsi_fpm.to_le_bytes());
    buf[36..40].copy_from_slice(&s.lat_deg.to_le_bytes());
    buf[40..44].copy_from_slice(&s.lon_deg.to_le_bytes());
    crc32(&buf)
}

#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
#[allow(dead_code)]
pub struct ControlOutput {
    pub roll: f32,
    pub pitch: f32,
    pub yaw: f32,
    pub throttle: f32,
    pub mode: u32,
    pub phase: u32,
    pub mission_seq: u64,
    #[serde(default)]
    pub crc32: u32,
}

pub fn encode_sensor_input(dt_s: f32, samples: &[ImuSample]) -> [u8; SENSOR_INPUT_SIZE] {
    assert!(!samples.is_empty() && samples.len() <= 3);
    let mut buf = [0u8; SENSOR_INPUT_SIZE];
    buf[0..4].copy_from_slice(&INPUT_KIND_SENSOR.to_le_bytes());
    buf[4..8].copy_from_slice(&dt_s.to_le_bytes());
    buf[8..12].copy_from_slice(&(samples.len() as u32).to_le_bytes());
    for (i, s) in samples.iter().enumerate() {
        let base = 16 + i * 48;
        buf[base..base + 4].copy_from_slice(&s.roll_deg.to_le_bytes());
        buf[base + 4..base + 8].copy_from_slice(&s.pitch_deg.to_le_bytes());
        buf[base + 8..base + 12].copy_from_slice(&s.heading_deg.to_le_bytes());
        buf[base + 12..base + 16].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
        buf[base + 16..base + 20].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
        buf[base + 20..base + 24].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
        buf[base + 24..base + 28].copy_from_slice(&s.ias_kt.to_le_bytes());
        buf[base + 28..base + 32].copy_from_slice(&s.alt_ft.to_le_bytes());
        buf[base + 32..base + 36].copy_from_slice(&s.vsi_fpm.to_le_bytes());
        buf[base + 36..base + 40].copy_from_slice(&s.lat_deg.to_le_bytes());
        buf[base + 40..base + 44].copy_from_slice(&s.lon_deg.to_le_bytes());
        buf[base + 44..base + 48].copy_from_slice(&s.crc32.to_le_bytes());
    }
    buf
}

pub fn encode_command_batch(cmds: &[[u8; COMMAND_INPUT_SIZE]]) -> [u8; COMMAND_BATCH_SIZE] {
    assert!(!cmds.is_empty() && cmds.len() <= 3);
    let mut buf = [0u8; COMMAND_BATCH_SIZE];
    buf[0..4].copy_from_slice(&INPUT_KIND_COMMAND_BATCH.to_le_bytes());
    buf[4..8].copy_from_slice(&(cmds.len() as u32).to_le_bytes());
    for (i, cmd) in cmds.iter().enumerate() {
        let base = 8 + i * COMMAND_INPUT_SIZE;
        buf[base..base + COMMAND_INPUT_SIZE].copy_from_slice(cmd);
    }
    buf
}

pub fn encode_sensor_frames(dt_s: f32, frames: &[Bytes]) -> Vec<u8> {
    assert!(!frames.is_empty() && frames.len() <= 3);
    let total = 12 + frames.iter().map(|f| 2 + f.len()).sum::<usize>();
    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(&INPUT_KIND_SENSOR_FRAMES.to_le_bytes());
    buf.extend_from_slice(&dt_s.to_le_bytes());
    buf.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    for frame in frames {
        let len = u16::try_from(frame.len()).expect("sample frame fits in u16");
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(frame);
    }
    buf
}

pub fn encode_command_frames(frames: &[Bytes]) -> Vec<u8> {
    assert!(!frames.is_empty() && frames.len() <= 3);
    let total = 8 + frames.iter().map(|f| 2 + f.len()).sum::<usize>();
    let mut buf = Vec::with_capacity(total);
    buf.extend_from_slice(&INPUT_KIND_COMMAND_FRAMES.to_le_bytes());
    buf.extend_from_slice(&(frames.len() as u32).to_le_bytes());
    for frame in frames {
        let len = u16::try_from(frame.len()).expect("sample frame fits in u16");
        buf.extend_from_slice(&len.to_le_bytes());
        buf.extend_from_slice(frame);
    }
    buf
}

pub fn encode_command_input_with_crc(
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
    cmd_crc32: u32,
) -> [u8; COMMAND_INPUT_SIZE] {
    let mut buf = [0u8; COMMAND_INPUT_SIZE];
    buf[0..4].copy_from_slice(&INPUT_KIND_COMMAND.to_le_bytes());
    buf[4..8].copy_from_slice(&mode.to_le_bytes());
    buf[8..16].copy_from_slice(&mission_seq.to_le_bytes());
    buf[16..20].copy_from_slice(&target_alt_ft.to_le_bytes());
    buf[20..24].copy_from_slice(&target_ias_kt.to_le_bytes());
    buf[24..28].copy_from_slice(&param_deg.to_le_bytes());
    buf[28..32].copy_from_slice(&cmd_crc32.to_le_bytes());
    buf
}

pub fn command_crc32(
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
) -> u32 {
    let buf = encode_command_input_with_crc(
        mode,
        mission_seq,
        target_alt_ft,
        target_ias_kt,
        param_deg,
        0,
    );
    crc32(&buf[0..28])
}

pub fn verify_command_crc(bytes: &[u8; COMMAND_INPUT_SIZE]) -> bool {
    let got = u32::from_le_bytes(bytes[28..32].try_into().unwrap());
    got == crc32(&bytes[0..28])
}

pub fn command_mission_seq(bytes: &[u8; COMMAND_INPUT_SIZE]) -> u64 {
    u64::from_le_bytes(bytes[8..16].try_into().unwrap())
}

pub fn imu_sample_is_valid(s: &ImuSample) -> bool {
    let finite = [
        s.roll_deg,
        s.pitch_deg,
        s.heading_deg,
        s.roll_rate_dps,
        s.pitch_rate_dps,
        s.yaw_rate_dps,
        s.ias_kt,
        s.alt_ft,
        s.vsi_fpm,
        s.lat_deg,
        s.lon_deg,
    ]
    .into_iter()
    .all(f32::is_finite);
    finite
        && (-360.0..=360.0).contains(&s.roll_deg)
        && (-180.0..=180.0).contains(&s.pitch_deg)
        && (-360.0..=360.0).contains(&s.heading_deg)
        && (-1000.0..=1000.0).contains(&s.roll_rate_dps)
        && (-1000.0..=1000.0).contains(&s.pitch_rate_dps)
        && (-1000.0..=1000.0).contains(&s.yaw_rate_dps)
        && (-50.0..=1200.0).contains(&s.ias_kt)
        && (-2000.0..=100_000.0).contains(&s.alt_ft)
        && (-60_000.0..=60_000.0).contains(&s.vsi_fpm)
        && (-90.0..=90.0).contains(&s.lat_deg)
        && (-180.0..=180.0).contains(&s.lon_deg)
}

pub fn decode_control_output(bytes: &[u8]) -> io::Result<ControlOutput> {
    if bytes.len() != CONTROL_OUTPUT_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected {} output bytes, got {}",
                CONTROL_OUTPUT_SIZE,
                bytes.len()
            ),
        ));
    }
    let out = ControlOutput {
        roll: f32::from_le_bytes(bytes[0..4].try_into().unwrap()),
        pitch: f32::from_le_bytes(bytes[4..8].try_into().unwrap()),
        yaw: f32::from_le_bytes(bytes[8..12].try_into().unwrap()),
        throttle: f32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        mode: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        phase: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
        mission_seq: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
        crc32: u32::from_le_bytes(bytes[32..36].try_into().unwrap()),
    };
    if ![out.roll, out.pitch, out.yaw, out.throttle]
        .into_iter()
        .all(f32::is_finite)
        || !(-1.0..=1.0).contains(&out.roll)
        || !(-1.0..=1.0).contains(&out.pitch)
        || !(-1.0..=1.0).contains(&out.yaw)
        || !(0.0..=1.0).contains(&out.throttle)
        || out.mode > MODE_DIVE
        || out.phase > PHASE_RECOVER
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control output out of valid bounds",
        ));
    }
    if !verify_control_output_crc(&out) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "control output CRC32 mismatch",
        ));
    }
    Ok(out)
}

pub fn verify_control_output_crc(out: &ControlOutput) -> bool {
    let mut buf = [0u8; 32];
    buf[0..4].copy_from_slice(&out.roll.to_le_bytes());
    buf[4..8].copy_from_slice(&out.pitch.to_le_bytes());
    buf[8..12].copy_from_slice(&out.yaw.to_le_bytes());
    buf[12..16].copy_from_slice(&out.throttle.to_le_bytes());
    buf[16..20].copy_from_slice(&out.mode.to_le_bytes());
    buf[20..24].copy_from_slice(&out.phase.to_le_bytes());
    buf[24..32].copy_from_slice(&out.mission_seq.to_le_bytes());
    out.crc32 == crc32(&buf)
}

pub fn imu_freshness_window() -> Duration {
    Duration::from_millis(100)
}

pub fn select_imu_batch(
    fresh_imu: &mut BTreeMap<String, (Instant, u64, f32, ImuSample)>,
    now: Instant,
    last_stepped_tick: &mut u64,
) -> Option<(f32, Vec<ImuSample>)> {
    let freshness = imu_freshness_window();
    fresh_imu.retain(|_, (at, _, _, _)| now.duration_since(*at) <= freshness);
    if fresh_imu.is_empty() {
        return None;
    }

    // Use the most recently arrived sample's tick as the active epoch anchor so a bridge
    // respawn rewind immediately sheds older pre-respawn ticks from slower peers.
    let anchor_tick = fresh_imu
        .values()
        .max_by_key(|(at, tick, _, _)| (*at, *tick))
        .map(|(_, tick, _, _)| *tick)?;
    fresh_imu.retain(|_, (_, tick, _, _)| *tick <= anchor_tick.saturating_add(5));

    let mut newest_tick: u64 = 0;
    for (_, tick, _, _) in fresh_imu.values() {
        if *tick >= newest_tick {
            newest_tick = *tick;
        }
    }
    if newest_tick == 0 {
        return None;
    }
    if newest_tick.saturating_add(5) < *last_stepped_tick {
        *last_stepped_tick = 0;
    }
    if newest_tick <= *last_stepped_tick {
        return None;
    }

    let mut dts: Vec<f32> = Vec::with_capacity(3);
    let mut samples = Vec::with_capacity(3);
    for (_, tick, dt, s) in fresh_imu.values() {
        if tick.saturating_add(1) >= newest_tick {
            dts.push(dt.clamp(0.005, 0.25));
            samples.push(*s);
            if samples.len() == 3 {
                break;
            }
        }
    }
    if samples.is_empty() {
        return None;
    }
    let median_dt = match dts.len() {
        1 => dts[0],
        2 => 0.5 * (dts[0] + dts[1]),
        _ => {
            dts.sort_by(|a, b| a.total_cmp(b));
            dts[1]
        }
    };
    let prev_tick = *last_stepped_tick;
    let delta_ticks = if prev_tick > 0 && newest_tick > prev_tick && newest_tick - prev_tick <= 5 {
        (newest_tick - prev_tick) as f32
    } else {
        1.0
    };
    let dt_s = (median_dt * delta_ticks).clamp(0.005, 0.25);
    *last_stepped_tick = newest_tick;
    Some((dt_s, samples))
}

pub fn select_imu_frame_batch(
    fresh_imu: &mut BTreeMap<String, (Instant, u64, f32, ImuSample, Bytes)>,
    now: Instant,
    last_stepped_tick: &mut u64,
) -> Option<(f32, Vec<Bytes>)> {
    let freshness = imu_freshness_window();
    fresh_imu.retain(|_, (at, _, _, _, _)| now.duration_since(*at) <= freshness);
    if fresh_imu.is_empty() {
        return None;
    }

    let anchor_tick = fresh_imu
        .values()
        .max_by_key(|(at, tick, _, _, _)| (*at, *tick))
        .map(|(_, tick, _, _, _)| *tick)?;
    fresh_imu.retain(|_, (_, tick, _, _, _)| *tick <= anchor_tick.saturating_add(5));

    let mut newest_tick: u64 = 0;
    for (_, tick, _, _, _) in fresh_imu.values() {
        if *tick >= newest_tick {
            newest_tick = *tick;
        }
    }
    if newest_tick == 0 {
        return None;
    }
    if newest_tick.saturating_add(5) < *last_stepped_tick {
        *last_stepped_tick = 0;
    }
    if newest_tick <= *last_stepped_tick {
        return None;
    }

    let mut dts: Vec<f32> = Vec::with_capacity(3);
    let mut frames = Vec::with_capacity(3);
    for (_, tick, dt, _, frame) in fresh_imu.values() {
        if tick.saturating_add(1) >= newest_tick {
            dts.push(dt.clamp(0.005, 0.25));
            frames.push(frame.clone());
            if frames.len() == 3 {
                break;
            }
        }
    }
    if frames.is_empty() {
        return None;
    }
    let median_dt = match dts.len() {
        1 => dts[0],
        2 => 0.5 * (dts[0] + dts[1]),
        _ => {
            dts.sort_by(|a, b| a.total_cmp(b));
            dts[1]
        }
    };
    let prev_tick = *last_stepped_tick;
    let delta_ticks = if prev_tick > 0 && newest_tick > prev_tick && newest_tick - prev_tick <= 5 {
        (newest_tick - prev_tick) as f32
    } else {
        1.0
    };
    let dt_s = (median_dt * delta_ticks).clamp(0.005, 0.25);
    *last_stepped_tick = newest_tick;
    Some((dt_s, frames))
}
