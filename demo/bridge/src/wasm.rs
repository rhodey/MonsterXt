use crate::xplane::FlightState;
use serde::{Deserialize, Serialize};
use std::io;
use std::path::Path;
use wasmtime::{Engine, Instance, Memory, Module, Store, TypedFunc};

pub const INPUT_KIND_SENSOR: u32 = 1;
pub const INPUT_KIND_COMMAND: u32 = 2;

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

const SENSOR_INPUT_SIZE: usize = 124;
const COMMAND_INPUT_SIZE: usize = 32;
const CONTROL_OUTPUT_SIZE: usize = 32;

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
}

impl From<&FlightState> for ImuSample {
    fn from(s: &FlightState) -> Self {
        Self {
            roll_deg: s.roll_deg,
            pitch_deg: s.pitch_deg,
            heading_deg: s.heading_deg,
            roll_rate_dps: s.roll_rate_dps,
            pitch_rate_dps: s.pitch_rate_dps,
            yaw_rate_dps: s.yaw_rate_dps,
            ias_kt: s.ias_kt,
            alt_ft: s.alt_ft(),
            vsi_fpm: s.vsi_fpm,
        }
    }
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
}

pub fn encode_sensor_input(dt_s: f32, samples: &[ImuSample]) -> [u8; SENSOR_INPUT_SIZE] {
    assert!(!samples.is_empty() && samples.len() <= 3);
    let mut buf = [0u8; SENSOR_INPUT_SIZE];
    buf[0..4].copy_from_slice(&INPUT_KIND_SENSOR.to_le_bytes());
    buf[4..8].copy_from_slice(&dt_s.to_le_bytes());
    buf[8..12].copy_from_slice(&(samples.len() as u32).to_le_bytes());
    for (i, s) in samples.iter().enumerate() {
        let base = 16 + i * 36;
        buf[base..base + 4].copy_from_slice(&s.roll_deg.to_le_bytes());
        buf[base + 4..base + 8].copy_from_slice(&s.pitch_deg.to_le_bytes());
        buf[base + 8..base + 12].copy_from_slice(&s.heading_deg.to_le_bytes());
        buf[base + 12..base + 16].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
        buf[base + 16..base + 20].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
        buf[base + 20..base + 24].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
        buf[base + 24..base + 28].copy_from_slice(&s.ias_kt.to_le_bytes());
        buf[base + 28..base + 32].copy_from_slice(&s.alt_ft.to_le_bytes());
        buf[base + 32..base + 36].copy_from_slice(&s.vsi_fpm.to_le_bytes());
    }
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
    let mut buf = [0u8; COMMAND_INPUT_SIZE];
    buf[0..4].copy_from_slice(&INPUT_KIND_COMMAND.to_le_bytes());
    buf[4..8].copy_from_slice(&mode.to_le_bytes());
    buf[8..16].copy_from_slice(&mission_seq.to_le_bytes());
    buf[16..20].copy_from_slice(&target_alt_ft.to_le_bytes());
    buf[20..24].copy_from_slice(&target_ias_kt.to_le_bytes());
    buf[24..28].copy_from_slice(&param_deg.to_le_bytes());
    buf[28..32].copy_from_slice(&aircraft.to_le_bytes());
    buf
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
    })
}

pub struct AutopilotWasm {
    store: Store<()>,
    memory: Memory,
    input_buffer: TypedFunc<u32, u32>,
    output_buffer: TypedFunc<(), u32>,
    step_fn: TypedFunc<(u32, u32, u64, u32), u32>,
    seq: u64,
}

impl AutopilotWasm {
    pub fn load(path: &Path) -> io::Result<Self> {
        let wasm_bytes = std::fs::read(path)?;
        let engine = Engine::default();
        let module = Module::new(&engine, &wasm_bytes).map_err(io::Error::other)?;
        let mut store = Store::new(&engine, ());
        let instance: Instance =
            Instance::new(&mut store, &module, &[]).map_err(io::Error::other)?;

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

    pub fn step_sensor(&mut self, dt_s: f32, samples: &[ImuSample]) -> io::Result<ControlOutput> {
        let bytes = encode_sensor_input(dt_s, samples);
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
    }
}
