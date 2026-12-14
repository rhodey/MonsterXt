use monsterxt_demo_cluster::{
    autopilot::{command_crc32, encode_command_input_with_crc, verify_command_crc},
    protocol::{FaultInject, PollXtReply},
};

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
