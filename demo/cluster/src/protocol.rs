use crate::autopilot::{COMMAND_INPUT_SIZE, ControlOutput, ImuSample};
use serde::{Deserialize, Serialize};

pub const IMU_SAMPLE_WIRE_SIZE: usize = 60; // tick (8B) + dt_s (4B) + 11*f32 (44B) + crc32 (4B)
pub const SAMPLE_TAG_IMU: u8 = 1;
pub const SAMPLE_TAG_RF_CMD: u8 = 2;

pub enum SamplePayload {
    Imu(u64, f32, ImuSample),
    RfCmd([u8; COMMAND_INPUT_SIZE]),
}

pub fn encode_imu_sample(tick: u64, dt_s: f32, s: &ImuSample) -> [u8; 1 + IMU_SAMPLE_WIRE_SIZE] {
    let mut buf = [0u8; 1 + IMU_SAMPLE_WIRE_SIZE];
    buf[0] = SAMPLE_TAG_IMU;
    buf[1..9].copy_from_slice(&tick.to_le_bytes());
    buf[9..13].copy_from_slice(&dt_s.to_le_bytes());
    buf[13..17].copy_from_slice(&s.roll_deg.to_le_bytes());
    buf[17..21].copy_from_slice(&s.pitch_deg.to_le_bytes());
    buf[21..25].copy_from_slice(&s.heading_deg.to_le_bytes());
    buf[25..29].copy_from_slice(&s.roll_rate_dps.to_le_bytes());
    buf[29..33].copy_from_slice(&s.pitch_rate_dps.to_le_bytes());
    buf[33..37].copy_from_slice(&s.yaw_rate_dps.to_le_bytes());
    buf[37..41].copy_from_slice(&s.ias_kt.to_le_bytes());
    buf[41..45].copy_from_slice(&s.alt_ft.to_le_bytes());
    buf[45..49].copy_from_slice(&s.vsi_fpm.to_le_bytes());
    buf[49..53].copy_from_slice(&s.lat_deg.to_le_bytes());
    buf[53..57].copy_from_slice(&s.lon_deg.to_le_bytes());
    buf[57..61].copy_from_slice(&s.crc32.to_le_bytes());
    buf
}

pub fn encode_rf_cmd_sample(cmd: &[u8; COMMAND_INPUT_SIZE]) -> [u8; 1 + COMMAND_INPUT_SIZE] {
    let mut buf = [0u8; 1 + COMMAND_INPUT_SIZE];
    buf[0] = SAMPLE_TAG_RF_CMD;
    buf[1..].copy_from_slice(cmd);
    buf
}

pub fn decode_sample_wire(buf: &[u8]) -> Option<SamplePayload> {
    match buf.first().copied()? {
        SAMPLE_TAG_IMU if buf.len() == 1 + IMU_SAMPLE_WIRE_SIZE => {
            let b = &buf[1..];
            let tick = u64::from_le_bytes(b[0..8].try_into().unwrap());
            let f = |off: usize| f32::from_le_bytes(b[off..off + 4].try_into().unwrap());
            let crc = u32::from_le_bytes(b[56..60].try_into().unwrap());
            Some(SamplePayload::Imu(
                tick,
                f(8),
                ImuSample {
                    roll_deg: f(12),
                    pitch_deg: f(16),
                    heading_deg: f(20),
                    roll_rate_dps: f(24),
                    pitch_rate_dps: f(28),
                    yaw_rate_dps: f(32),
                    ias_kt: f(36),
                    alt_ft: f(40),
                    vsi_fpm: f(44),
                    lat_deg: f(48),
                    lon_deg: f(52),
                    crc32: crc,
                },
            ))
        }
        SAMPLE_TAG_RF_CMD if buf.len() == 1 + COMMAND_INPUT_SIZE => {
            let mut cmd = [0u8; COMMAND_INPUT_SIZE];
            cmd.copy_from_slice(&buf[1..]);
            Some(SamplePayload::RfCmd(cmd))
        }
        _ => None,
    }
}

/// In-band worker fault commands forwarded from Zig `super-node` to its Rust child over SuperLink.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FaultInject {
    InjectBitflip,
    CorruptProc {
        #[serde(default = "default_proc_a")]
        role: String,
    },
    KillWorker {
        #[serde(default = "default_proc_b")]
        role: String,
    },
    FreezeWorker {
        #[serde(default = "default_proc_b")]
        role: String,
        #[serde(default = "default_freeze_ms")]
        duration_ms: u64,
    },
}

fn default_proc_a() -> String {
    "procA".to_owned()
}

fn default_proc_b() -> String {
    "procB".to_owned()
}

fn default_freeze_ms() -> u64 {
    1500
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum NodeToSim {
    Control {
        from: String,
        run: String,
        seq: i64,
        latency_us: u64,
        sample_count: u32,
        output: ControlOutput,
    },
    Status {
        from: String,
        state: String,
        leader: Option<String>,
        run: Option<String>,
        #[serde(default)]
        term: i64,
        seq: i64,
        followers: Vec<String>,
        clock_ready: bool,
    },
    Sync {
        from: String,
        cmd_seq: i64,
        quorum: bool,
        agree: Vec<String>,
        disagree: Vec<String>,
    },
    Fault {
        from: String,
        kind: String,
        detail: String,
    },
}

/// Commands sent from the Sim Bridge / Chaos Director to MonsterFt Ground Control (SQLite).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SimToFt {
    IssueManeuver {
        mode: u32,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
        #[serde(default)]
        min_mission_seq: u64,
    },
    RecordBlackBox {
        xt_run: String,
        xt_seq: i64,
        mode: String,
        alt_ft: f32,
        ias_kt: f32,
        roll_deg: f32,
        pitch_deg: f32,
        imu_count: u32,
    },
    RecordFault {
        cluster: String,
        node: String,
        kind: String,
        detail: String,
    },
}

/// Durable confirmations and cluster change notices emitted by MonsterFt Ground Control nodes.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum FtToSim {
    FtChange {
        from: String,
        state: String,
        leader: Option<String>,
        #[serde(default)]
        term: i64,
        seq: i64,
        followers: Vec<String>,
    },
    ManeuverCommitted {
        from: String,
        ft_seq: i64,
        mission_seq: u64,
        mode: u32,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
        #[serde(default)]
        crc32: u32,
    },
    BlackBoxStats {
        from: String,
        ft_seq: i64,
        missions: i64,
        black_box_rows: i64,
        faults: i64,
    },
    Fault {
        from: String,
        kind: String,
        detail: String,
    },
}

/// Reply returned by Zig `super-node` when `xt-node` polls local hardware peripherals.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PollXtReply {
    #[serde(default)]
    pub imu: Option<ImuFrame>,
    #[serde(default)]
    pub rf_cmds: Vec<RfCommand>,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct ImuFrame {
    pub tick: u64,
    pub dt_s: f32,
    pub sample: ImuSample,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RfCommand {
    pub mode: u32,
    pub mission_seq: u64,
    pub target_alt_ft: f32,
    pub target_ias_kt: f32,
    pub param_deg: f32,
    #[serde(default)]
    pub crc32: u32,
}

/// Reply returned by Zig `super-node` when `ft-node` polls queued Ground Control commands.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PollFtReply {
    #[serde(default)]
    pub cmds: Vec<SimToFt>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::autopilot::{command_crc32, encode_command_input_with_crc, verify_command_crc};

    #[test]
    fn sealed_command_crc32_and_poll_xt_rf_cmds_roundtrip() {
        let crc = command_crc32(2, 7, 9000.0, 350.0, 25.0);
        let wire = encode_command_input_with_crc(2, 7, 9000.0, 350.0, 25.0, crc);
        assert!(verify_command_crc(&wire));

        let reply: PollXtReply = serde_json::from_str(
            r#"{"imu":null,"rf_cmds":[{"mode":2,"mission_seq":7,"target_alt_ft":9000.0,"target_ias_kt":350.0,"param_deg":25.0,"crc32":123}]}"#,
        )
        .unwrap();
        assert_eq!(reply.rf_cmds.len(), 1);
        assert_eq!(reply.rf_cmds[0].mission_seq, 7);
        assert_eq!(reply.rf_cmds[0].crc32, 123);
    }

    #[test]
    fn fault_inject_decodes_switchboard_json_with_defaults() {
        let bitflip: FaultInject = serde_json::from_str(r#"{"type":"inject_bitflip"}"#).unwrap();
        assert_eq!(bitflip, FaultInject::InjectBitflip);

        let corrupt: FaultInject = serde_json::from_str(r#"{"type":"corrupt_proc"}"#).unwrap();
        assert_eq!(
            corrupt,
            FaultInject::CorruptProc {
                role: "procA".into()
            }
        );

        let kill: FaultInject =
            serde_json::from_str(r#"{"type":"kill_worker","role":"procB"}"#).unwrap();
        assert_eq!(
            kill,
            FaultInject::KillWorker {
                role: "procB".into()
            }
        );

        let freeze: FaultInject =
            serde_json::from_str(r#"{"type":"freeze_worker","role":"procB","duration_ms":1800}"#)
                .unwrap();
        assert_eq!(
            freeze,
            FaultInject::FreezeWorker {
                role: "procB".into(),
                duration_ms: 1800
            }
        );
    }
}
