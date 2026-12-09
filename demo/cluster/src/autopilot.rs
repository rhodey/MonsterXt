use serde::{Deserialize, Serialize};
use std::io;

pub const INPUT_KIND_SENSOR: u32 = 1;
pub const INPUT_KIND_COMMAND: u32 = 2;
pub const INPUT_KIND_COMMAND_BATCH: u32 = 3;

pub const AIRCRAFT_C172: u32 = 0;
pub const AIRCRAFT_F14: u32 = 1;

pub const MODE_LEVEL_HOLD: u32 = 0;
pub const MODE_ORBIT: u32 = 1;
pub const MODE_AILERON_ROLL: u32 = 2;
pub const MODE_BARREL_ROLL: u32 = 3;
pub const MODE_LOOP: u32 = 4;

pub const PHASE_IDLE: u32 = 0;
pub const PHASE_ENTRY: u32 = 1;
pub const PHASE_EXEC: u32 = 2;
pub const PHASE_RECOVER: u32 = 3;

const SENSOR_INPUT_SIZE: usize = 136;
pub const COMMAND_INPUT_SIZE: usize = 40;
pub const COMMAND_BATCH_SIZE: usize = 128;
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
        MODE_LEVEL_HOLD => "LEVEL",
        MODE_ORBIT => "ORBIT",
        MODE_AILERON_ROLL => "ROLL",
        MODE_BARREL_ROLL => "BARREL",
        MODE_LOOP => "LOOP",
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
    pub crc32: u32,
}

pub fn imu_sample_crc32(s: &ImuSample) -> u32 {
    let mut buf = [0u8; 36];
    buf[0..4].copy_from_slice(&s.roll_deg.to_le_bytes());
    buf[4..8].copy_from_slice(&s.pitch_deg.to_le_bytes());
    buf[8..12].copy_from_slice(&s.heading_deg.to_le_bytes());
    buf[12..16].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
    buf[16..20].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
    buf[20..24].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
    buf[24..28].copy_from_slice(&s.ias_kt.to_le_bytes());
    buf[28..32].copy_from_slice(&s.alt_ft.to_le_bytes());
    buf[32..36].copy_from_slice(&s.vsi_fpm.to_le_bytes());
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
        let base = 16 + i * 40;
        buf[base..base + 4].copy_from_slice(&s.roll_deg.to_le_bytes());
        buf[base + 4..base + 8].copy_from_slice(&s.pitch_deg.to_le_bytes());
        buf[base + 8..base + 12].copy_from_slice(&s.heading_deg.to_le_bytes());
        buf[base + 12..base + 16].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
        buf[base + 16..base + 20].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
        buf[base + 20..base + 24].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
        buf[base + 24..base + 28].copy_from_slice(&s.ias_kt.to_le_bytes());
        buf[base + 28..base + 32].copy_from_slice(&s.alt_ft.to_le_bytes());
        buf[base + 32..base + 36].copy_from_slice(&s.vsi_fpm.to_le_bytes());
        buf[base + 36..base + 40].copy_from_slice(&s.crc32.to_le_bytes());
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

pub fn encode_command_input_with_crc(
    aircraft: u32,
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
    buf[28..32].copy_from_slice(&aircraft.to_le_bytes());
    buf[32..36].copy_from_slice(&cmd_crc32.to_le_bytes());
    buf
}

pub fn encode_command_input(
    aircraft: u32,
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
) -> [u8; COMMAND_INPUT_SIZE] {
    let mut buf = encode_command_input_with_crc(
        aircraft,
        mode,
        mission_seq,
        target_alt_ft,
        target_ias_kt,
        param_deg,
        0,
    );
    let sum = crc32(&buf[0..32]);
    buf[32..36].copy_from_slice(&sum.to_le_bytes());
    buf
}

pub fn verify_command_crc(bytes: &[u8; COMMAND_INPUT_SIZE]) -> bool {
    let got = u32::from_le_bytes(bytes[32..36].try_into().unwrap());
    got == crc32(&bytes[0..32])
}

pub fn command_mission_seq(bytes: &[u8; COMMAND_INPUT_SIZE]) -> u64 {
    u64::from_le_bytes(bytes[8..16].try_into().unwrap())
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
    Ok(ControlOutput {
        roll: f32::from_le_bytes(bytes[0..4].try_into().unwrap()),
        pitch: f32::from_le_bytes(bytes[4..8].try_into().unwrap()),
        yaw: f32::from_le_bytes(bytes[8..12].try_into().unwrap()),
        throttle: f32::from_le_bytes(bytes[12..16].try_into().unwrap()),
        mode: u32::from_le_bytes(bytes[16..20].try_into().unwrap()),
        phase: u32::from_le_bytes(bytes[20..24].try_into().unwrap()),
        mission_seq: u64::from_le_bytes(bytes[24..32].try_into().unwrap()),
        crc32: u32::from_le_bytes(bytes[32..36].try_into().unwrap()),
    })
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

#[cfg(test)]
struct AutopilotWasm {
    store: wasmtime::Store<()>,
    memory: wasmtime::Memory,
    input_buffer: wasmtime::TypedFunc<u32, u32>,
    output_buffer: wasmtime::TypedFunc<(), u32>,
    step_fn: wasmtime::TypedFunc<(u32, u32, u64, u32), u32>,
    seq: u64,
}

#[cfg(test)]
impl AutopilotWasm {
    fn load(path: &std::path::Path) -> io::Result<Self> {
        let wasm_bytes = std::fs::read(path)?;
        let engine = wasmtime::Engine::default();
        let module = wasmtime::Module::new(&engine, &wasm_bytes).map_err(io::Error::other)?;
        let mut store = wasmtime::Store::new(&engine, ());
        let instance: wasmtime::Instance =
            wasmtime::Instance::new(&mut store, &module, &[]).map_err(io::Error::other)?;

        if let Ok(init) = instance.get_typed_func::<(), ()>(&mut store, "_initialize") {
            init.call(&mut store, ()).map_err(io::Error::other)?;
        }

        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| io::Error::other("missing exported WASM memory"))?;
        let input_buffer = instance
            .get_typed_func(&mut store, "input_buffer")
            .map_err(io::Error::other)?;
        let output_buffer = instance
            .get_typed_func(&mut store, "output_buffer")
            .map_err(io::Error::other)?;
        let step_fn = instance
            .get_typed_func(&mut store, "step")
            .map_err(io::Error::other)?;

        Ok(Self {
            store,
            memory,
            input_buffer,
            output_buffer,
            step_fn,
            seq: 0,
        })
    }

    pub fn step_raw(&mut self, input: &[u8]) -> io::Result<ControlOutput> {
        self.seq += 1;
        let len = input.len() as u32;
        let ptr = self
            .input_buffer
            .call(&mut self.store, len)
            .map_err(io::Error::other)?;
        if ptr == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "WASM input_buffer rejected input length",
            ));
        }
        self.memory
            .write(&mut self.store, ptr as usize, input)
            .map_err(io::Error::other)?;

        let out_len = self
            .step_fn
            .call(&mut self.store, (ptr, len, self.seq, 0))
            .map_err(io::Error::other)?;
        let out_ptr = self
            .output_buffer
            .call(&mut self.store, ())
            .map_err(io::Error::other)?;
        let mut out = vec![0u8; out_len as usize];
        self.memory
            .read(&self.store, out_ptr as usize, &mut out)
            .map_err(io::Error::other)?;
        decode_control_output(&out)
    }

    pub fn send_command(
        &mut self,
        aircraft: u32,
        mode: u32,
        mission_seq: u64,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
    ) -> io::Result<ControlOutput> {
        let bytes = encode_command_input(
            aircraft,
            mode,
            mission_seq,
            target_alt_ft,
            target_ias_kt,
            param_deg,
        );
        self.step_raw(&bytes)
    }

    fn step_sensor(&mut self, dt_s: f32, samples: &[ImuSample]) -> io::Result<ControlOutput> {
        let stamped: Vec<ImuSample> = samples
            .iter()
            .copied()
            .map(|mut s| {
                if s.crc32 == 0 {
                    s.crc32 = imu_sample_crc32(&s);
                }
                s
            })
            .collect();
        let bytes = encode_sensor_input(dt_s, &stamped);
        self.step_raw(&bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::path::PathBuf;

    fn wasm_path() -> PathBuf {
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../autopilot/target/step.wasm")
    }

    #[test]
    fn stall_recovery_and_triplex_median_voting() {
        let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
        ap.send_command(AIRCRAFT_C172, MODE_ORBIT, 1, 4000.0, 100.0, 20.0)
            .expect("set orbit command");

        let low_speed = ImuSample {
            roll_deg: 0.0,
            pitch_deg: 2.0,
            heading_deg: 180.0,
            ias_kt: 46.0,
            alt_ft: 4000.0,
            ..Default::default()
        };
        let out = ap.step_sensor(0.05, &[low_speed]).expect("step low speed");
        assert_eq!(out.throttle, 1.0);
        assert!(
            out.pitch < 0.0,
            "expected nose-down pitch recovery, got {}",
            out.pitch
        );

        let good = ImuSample {
            roll_deg: 20.0,
            pitch_deg: 1.5,
            heading_deg: 180.0,
            ias_kt: 100.0,
            alt_ft: 4000.0,
            ..Default::default()
        };
        let bad = ImuSample {
            roll_deg: 90.0,
            roll_rate_dps: 120.0,
            ..good
        };
        let out_clean = ap
            .step_sensor(0.05, &[good, bad, good])
            .expect("step triplex");
        assert!(
            out_clean.roll.abs() < 0.05,
            "triplex median should ignore single-IMU roll spike, got roll={}",
            out_clean.roll
        );
    }

    #[test]
    fn f14_aerobatic_maneuvers_complete_and_return_to_orbit() {
        let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
        ap.send_command(AIRCRAFT_F14, MODE_ORBIT, 1, 8000.0, 350.0, 25.0)
            .expect("init f14 orbit");

        // Trigger aileron roll and feed synthetic roll-rate response until completion.
        ap.send_command(AIRCRAFT_F14, MODE_AILERON_ROLL, 2, 0.0, 0.0, 1.0)
            .expect("command roll");
        let entry = ImuSample {
            roll_deg: 0.0,
            pitch_deg: 8.0,
            ias_kt: 350.0,
            alt_ft: 8000.0,
            ..Default::default()
        };
        let out = ap.step_sensor(0.05, &[entry]).expect("entry -> exec");
        assert_eq!(out.phase, PHASE_EXEC);

        let rolling = ImuSample {
            roll_rate_dps: 140.0,
            ..entry
        };
        let mut last = out;
        for _ in 0..60 {
            last = ap.step_sensor(0.05, &[rolling]).expect("roll exec");
            if last.phase == PHASE_RECOVER {
                break;
            }
        }
        assert_eq!(last.phase, PHASE_RECOVER);

        // Trigger vertical loop and verify body-rate pitch completion without gimbal issues.
        ap.send_command(AIRCRAFT_F14, MODE_LOOP, 3, 0.0, 0.0, 1.0)
            .expect("command loop");
        let loop_entry = ImuSample {
            roll_deg: 0.0,
            pitch_deg: 2.0,
            ias_kt: 360.0,
            alt_ft: 8000.0,
            ..Default::default()
        };
        let out = ap.step_sensor(0.05, &[loop_entry]).expect("loop entry");
        assert_eq!(out.phase, PHASE_EXEC);
        assert_eq!(out.throttle, 1.0);

        let looping = ImuSample {
            pitch_rate_dps: 22.0,
            ..loop_entry
        };
        let mut last = out;
        for _ in 0..350 {
            last = ap.step_sensor(0.05, &[looping]).expect("loop exec");
            if last.phase == PHASE_RECOVER {
                break;
            }
        }
        assert_eq!(last.phase, PHASE_RECOVER);
        assert!(verify_control_output_crc(&last));
    }

    #[test]
    fn wasm_rejects_corrupt_rf_command_crc_and_stamps_valid_output_crc() {
        let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
        // Base config with mission_seq=0 succeeds once with valid CRC32.
        let base = ap
            .send_command(AIRCRAFT_F14, MODE_ORBIT, 0, 9000.0, 350.0, 25.0)
            .expect("base command");
        assert!(verify_control_output_crc(&base));
        assert_eq!(base.mode, MODE_ORBIT);

        // Corrupt RF command (flipped CRC32) for MODE_LOOP must be ignored deterministically.
        let mut bad = encode_command_input(AIRCRAFT_F14, MODE_LOOP, 1, 0.0, 0.0, 1.0);
        bad[32] ^= 0xFF;
        assert!(!verify_command_crc(&bad));
        let rejected = ap.step_raw(&bad).expect("corrupt command does not trap");
        assert_eq!(rejected.mode, MODE_ORBIT);
        assert_eq!(rejected.mission_seq, 0);
        assert!(verify_control_output_crc(&rejected));

        // Valid CRC32 for the same mission_seq=1 is accepted cleanly.
        let accepted = ap
            .send_command(AIRCRAFT_F14, MODE_LOOP, 1, 0.0, 0.0, 1.0)
            .expect("valid loop");
        assert_eq!(accepted.mode, MODE_LOOP);
        assert_eq!(accepted.mission_seq, 1);
        assert!(verify_control_output_crc(&accepted));

        // Command batch voting: 1 bad-CRC copy + 2 valid copies -> accepts valid majority under SYNC.
        let good_roll = encode_command_input(AIRCRAFT_F14, MODE_AILERON_ROLL, 2, 0.0, 0.0, 1.0);
        let mut bad_batch_item = encode_command_input(AIRCRAFT_F14, MODE_BARREL_ROLL, 2, 0.0, 0.0, -1.0);
        bad_batch_item[32] ^= 0xAA;
        let batch = encode_command_batch(&[bad_batch_item, good_roll, good_roll]);
        let voted = ap.step_raw(&batch).expect("command batch");
        assert_eq!(voted.mode, MODE_AILERON_ROLL);
        assert_eq!(voted.mission_seq, 2);
        assert!(verify_control_output_crc(&voted));

        // Bad-CRC IMU sample is filtered out inside step.c before median voting.
        let mut good_imu = ImuSample {
            roll_deg: 0.0,
            pitch_deg: 2.0,
            ias_kt: 350.0,
            alt_ft: 9000.0,
            ..Default::default()
        };
        good_imu.crc32 = imu_sample_crc32(&good_imu);
        let mut bad_imu = ImuSample {
            roll_deg: 90.0,
            pitch_deg: -60.0,
            ias_kt: 50.0,
            alt_ft: 100.0,
            ..Default::default()
        };
        bad_imu.crc32 = imu_sample_crc32(&bad_imu) ^ 0x55;
        let raw_sensor = encode_sensor_input(0.033, &[bad_imu, good_imu]);
        let sensor_out = ap.step_raw(&raw_sensor).expect("filtered imu step");
        // Altitude abort would have aborted ROLL if bad_imu (alt=100ft) had not been dropped!
        assert_eq!(sensor_out.mode, MODE_AILERON_ROLL);
        assert!(verify_control_output_crc(&sensor_out));
    }
}
