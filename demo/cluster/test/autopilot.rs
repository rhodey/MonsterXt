use monsterxt_demo_cluster::autopilot::{
    COMMAND_INPUT_SIZE, CONTROL_OUTPUT_SIZE, ControlOutput, ImuSample, MODE_AILERON_ROLL,
    MODE_BARREL_ROLL, MODE_DIVE, MODE_HIGH_G_TURN, MODE_LOOP, MODE_ORBIT, PHASE_EXEC, PHASE_IDLE,
    PHASE_RECOVER, crc32, decode_control_output, encode_command_batch,
    encode_command_input_with_crc, encode_sensor_input, imu_sample_crc32, imu_sample_is_valid,
    verify_command_crc, verify_control_output_crc,
};
use std::{
    io,
    path::{Path, PathBuf},
};

fn encode_command_input(
    mode: u32,
    mission_seq: u64,
    target_alt_ft: f32,
    target_ias_kt: f32,
    param_deg: f32,
) -> [u8; COMMAND_INPUT_SIZE] {
    let mut buf = encode_command_input_with_crc(
        mode,
        mission_seq,
        target_alt_ft,
        target_ias_kt,
        param_deg,
        0,
    );
    let sum = crc32(&buf[0..28]);
    buf[28..32].copy_from_slice(&sum.to_le_bytes());
    buf
}

struct AutopilotWasm {
    store: wasmtime::Store<()>,
    memory: wasmtime::Memory,
    input_buffer: wasmtime::TypedFunc<u32, u32>,
    output_buffer: wasmtime::TypedFunc<(), u32>,
    step_fn: wasmtime::TypedFunc<(u32, u32, u64, u32), u32>,
    seq: u64,
}

impl AutopilotWasm {
    fn load(path: &Path) -> io::Result<Self> {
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

    fn step_raw(&mut self, input: &[u8]) -> io::Result<ControlOutput> {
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

    fn send_command(
        &mut self,
        mode: u32,
        mission_seq: u64,
        target_alt_ft: f32,
        target_ias_kt: f32,
        param_deg: f32,
    ) -> io::Result<ControlOutput> {
        let bytes =
            encode_command_input(mode, mission_seq, target_alt_ft, target_ias_kt, param_deg);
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

fn wasm_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../autopilot/target/step.wasm")
}

#[test]
fn stall_recovery_and_triplex_median_voting() {
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    // F-14 defaults straight to ORBIT (9000 ft, 350 kt, 25 deg bank) on boot.
    let low_speed = ImuSample {
        roll_deg: 0.0,
        pitch_deg: 2.0,
        heading_deg: 180.0,
        ias_kt: 150.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let out = ap.step_sensor(0.05, &[low_speed]).expect("step low speed");
    assert_eq!(out.mode, MODE_ORBIT);
    assert_eq!(out.throttle, 1.0);
    assert!(
        out.pitch < 0.0,
        "expected nose-down pitch recovery, got {}",
        out.pitch
    );

    let good = ImuSample {
        roll_deg: 15.0,
        pitch_deg: 1.5,
        heading_deg: 180.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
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

    // Trigger aileron roll and feed synthetic roll-rate response until completion.
    ap.send_command(MODE_AILERON_ROLL, 1, 0.0, 0.0, 1.0)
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

    let mut rolling = ImuSample {
        roll_rate_dps: 140.0,
        ..entry
    };
    let mut last = out;
    for _ in 0..60 {
        rolling.roll_deg += rolling.roll_rate_dps * 0.05;
        if rolling.roll_deg > 180.0 {
            rolling.roll_deg -= 360.0;
        }
        last = ap.step_sensor(0.05, &[rolling]).expect("roll exec");
        if last.phase == PHASE_RECOVER {
            break;
        }
    }
    assert_eq!(last.phase, PHASE_RECOVER);

    // Trigger vertical loop and verify body-rate pitch completion without gimbal issues.
    ap.send_command(MODE_LOOP, 2, 0.0, 0.0, 1.0)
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
    assert!(
        out.throttle > 0.80,
        "expected loop throttle ramp toward 1.0, got {}",
        out.throttle
    );

    let looping = ImuSample {
        pitch_rate_dps: 22.0,
        ..loop_entry
    };
    let mut last = out;
    let mut peak_thr = out.throttle;
    for _ in 0..350 {
        last = ap.step_sensor(0.05, &[looping]).expect("loop exec");
        if last.throttle > peak_thr {
            peak_thr = last.throttle;
        }
        if last.phase == PHASE_RECOVER {
            break;
        }
    }
    assert!(
        peak_thr >= 0.99,
        "expected loop peak throttle 1.0, got {peak_thr}"
    );
    assert_eq!(last.phase, PHASE_RECOVER);
    assert!(verify_control_output_crc(&last));
}

#[test]
fn wasm_rejects_corrupt_rf_command_crc_and_stamps_valid_output_crc() {
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    // mission_seq=0 is ignored (every real RF command starts at mission_seq >= 1).
    let zero_seq = ap
        .send_command(MODE_LOOP, 0, 0.0, 0.0, 1.0)
        .expect("mission_seq=0 ignored");
    assert!(verify_control_output_crc(&zero_seq));
    assert_eq!(zero_seq.mode, MODE_ORBIT);
    assert_eq!(zero_seq.mission_seq, 0);

    // Corrupt RF command (flipped CRC32) for MODE_LOOP must be ignored deterministically.
    let mut bad = encode_command_input(MODE_LOOP, 1, 0.0, 0.0, 1.0);
    bad[28] ^= 0xFF;
    assert!(!verify_command_crc(&bad));
    let rejected = ap.step_raw(&bad).expect("corrupt command does not trap");
    assert_eq!(rejected.mode, MODE_ORBIT);
    assert_eq!(rejected.mission_seq, 0);
    assert!(verify_control_output_crc(&rejected));

    // Valid CRC32 for the same mission_seq=1 is accepted cleanly.
    let accepted = ap
        .send_command(MODE_LOOP, 1, 0.0, 0.0, 1.0)
        .expect("valid loop");
    assert_eq!(accepted.mode, MODE_LOOP);
    assert_eq!(accepted.mission_seq, 1);
    assert!(verify_control_output_crc(&accepted));

    // Command batch voting: 1 bad-CRC copy + 2 valid copies -> accepts valid majority under SYNC.
    let good_roll = encode_command_input(MODE_AILERON_ROLL, 2, 0.0, 0.0, 1.0);
    let mut bad_batch_item = encode_command_input(MODE_BARREL_ROLL, 2, 0.0, 0.0, -1.0);
    bad_batch_item[28] ^= 0xAA;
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

#[test]
fn high_g_turn_completes_and_sf_bay_geofence_steers_home() {
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");

    // 12 NM north of SF Bay heading East (090): bearing to home is South (180),
    // so heading error is +90 deg -> geofence should bank right (> 15 deg normal orbit).
    let north_eastbound = ImuSample {
        roll_deg: 15.0,
        pitch_deg: 2.0,
        heading_deg: 90.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        lat_deg: 38.02,
        lon_deg: -122.34,
        ..Default::default()
    };
    let out_right = ap
        .step_sensor(0.05, &[north_eastbound])
        .expect("geofence right");
    assert!(
        out_right.roll > 0.02,
        "expected right bank command toward SF Bay, got roll={}",
        out_right.roll
    );

    // 12 NM south of SF Bay heading East (090): bearing to home is North (000),
    // so heading error is -90 deg -> geofence should bank left (< 0).
    let south_eastbound = ImuSample {
        roll_deg: 0.0,
        pitch_deg: 2.0,
        heading_deg: 90.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        lat_deg: 37.62,
        lon_deg: -122.34,
        ..Default::default()
    };
    let mut out_left = out_right;
    for _ in 0..10 {
        out_left = ap
            .step_sensor(0.05, &[south_eastbound])
            .expect("geofence left");
    }
    assert!(
        out_left.roll < -0.05,
        "expected left bank command toward SF Bay, got roll={}",
        out_left.roll
    );

    // Trigger a High-G Turn Left (-1.0) and feed wrapped heading progression through 180 deg.
    ap.send_command(MODE_HIGH_G_TURN, 1, 0.0, 0.0, -1.0)
        .expect("command high-g turn");
    let turn_entry = ImuSample {
        roll_deg: -15.0,
        pitch_deg: 2.0,
        heading_deg: 10.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        lat_deg: 37.82,
        lon_deg: -122.34,
        ..Default::default()
    };
    let out = ap
        .step_sensor(0.05, &[turn_entry])
        .expect("high-g turn entry -> exec");
    assert_eq!(out.mode, MODE_HIGH_G_TURN);
    assert_eq!(out.phase, PHASE_EXEC);

    let mut turning = ImuSample {
        roll_deg: -70.0,
        ..turn_entry
    };
    let mut last = out;
    for _ in 0..450 {
        turning.heading_deg = (turning.heading_deg - 8.5 * 0.05).rem_euclid(360.0);
        last = ap.step_sensor(0.05, &[turning]).expect("high-g turn exec");
        if last.phase == PHASE_RECOVER {
            break;
        }
    }
    assert_eq!(last.phase, PHASE_RECOVER);
    assert!(verify_control_output_crc(&last));

    // High-altitude fast descent: works all the way through 18k -> 11k ft without
    // fighting steep_dive at -12 deg, pitching nose-down with idle throttle.
    let mut ap2 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    for alt in [18000.0_f32, 11000.0_f32] {
        let high_desc = ImuSample {
            roll_deg: 15.0,
            pitch_deg: -16.0,
            heading_deg: 90.0,
            ias_kt: 350.0,
            alt_ft: alt,
            vsi_fpm: -5000.0,
            ..Default::default()
        };
        let mut out_desc = ap2.step_sensor(0.05, &[high_desc]).expect("high descent");
        for _ in 0..20 {
            out_desc = ap2.step_sensor(0.05, &[high_desc]).expect("high descent");
        }
        assert!(
            out_desc.pitch < -0.05,
            "expected nose-down pitch during {alt} ft descent, got pitch={}",
            out_desc.pitch
        );
        assert!(
            out_desc.throttle <= 0.05,
            "expected idle throttle during {alt} ft descent, got thr={}",
            out_desc.throttle
        );
    }

    // Seamless LOOP -> NOSE DIVE transition when still high (>10,500 ft) on loop backside:
    // transitions straight from LOOP/EXEC into DIVE/EXEC (no RECOVER/ENTRY), then recovers <= 9,800 ft.
    let mut ap3 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    ap3.send_command(MODE_LOOP, 1, 0.0, 0.0, 1.0)
        .expect("command high loop");
    let high_loop_entry = ImuSample {
        roll_deg: 0.0,
        pitch_deg: 2.0,
        heading_deg: 90.0,
        ias_kt: 360.0,
        alt_ft: 11500.0,
        ..Default::default()
    };
    let out = ap3
        .step_sensor(0.05, &[high_loop_entry])
        .expect("high loop entry -> exec");
    assert_eq!(out.mode, MODE_LOOP);
    assert_eq!(out.phase, PHASE_EXEC);

    let mut looping_high = ImuSample {
        pitch_rate_dps: 28.0,
        pitch_deg: -75.0,
        alt_ft: 13500.0,
        ias_kt: 320.0,
        ..high_loop_entry
    };
    let mut transitioned = out;
    for _ in 0..300 {
        transitioned = ap3
            .step_sensor(0.05, &[looping_high])
            .expect("high loop exec");
        if transitioned.mode == MODE_DIVE {
            break;
        }
    }
    assert_eq!(transitioned.mode, MODE_DIVE);
    assert_eq!(transitioned.phase, PHASE_EXEC);

    // Next tick in MODE_DIVE holds -68 deg dive with idle throttle, then pulls into
    // PHASE_RECOVER once reaching the speed-scaled pull-out altitude (<= 8,000 ft at 320 kt).
    looping_high.pitch_deg = -68.0;
    looping_high.pitch_rate_dps = 0.0;
    let diving = ap3.step_sensor(0.05, &[looping_high]).expect("dive exec");
    assert_eq!(diving.mode, MODE_DIVE);
    assert_eq!(diving.phase, PHASE_EXEC);
    assert!(
        diving.throttle <= 0.15,
        "expected dive idle throttle ramp, got {}",
        diving.throttle
    );

    looping_high.alt_ft = 7950.0;
    let pullout = ap3
        .step_sensor(0.05, &[looping_high])
        .expect("dive pullout");
    assert_eq!(pullout.mode, MODE_DIVE);
    assert_eq!(pullout.phase, PHASE_RECOVER);
    assert!(verify_control_output_crc(&pullout));
}

#[test]
fn rejects_nan_inf_huge_heading_and_inverted_dive_pullout() {
    assert!(!imu_sample_is_valid(&ImuSample {
        roll_deg: f32::NAN,
        alt_ft: 9000.0,
        ias_kt: 350.0,
        ..Default::default()
    }));
    assert!(!imu_sample_is_valid(&ImuSample {
        alt_ft: 250_000.0,
        ias_kt: 350.0,
        ..Default::default()
    }));

    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let good = ImuSample {
        roll_deg: 10.0,
        pitch_deg: 2.0,
        heading_deg: 90.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let huge_heading = ImuSample {
        heading_deg: 1e9,
        ..good
    };
    let poison = ImuSample {
        pitch_deg: f32::NAN,
        ..good
    };
    let out = ap
        .step_sensor(f32::NAN, &[good, poison, huge_heading])
        .expect("mixed nan/huge heading should stay finite");
    assert!(out.roll.is_finite() && out.pitch.is_finite() && out.yaw.is_finite());

    // Invalid command mode or non-finite command fields are ignored without touching state.
    let mut ap2 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let _ = ap2.step_sensor(0.05, &[good]).unwrap();
    let bad_mode = encode_command_input(99, 1, 9000.0, 350.0, 0.0);
    let _ = ap2.step_raw(&bad_mode);
    let bad_nan = encode_command_input(MODE_ORBIT, 2, 9000.0, f32::NAN, 0.0);
    let _ = ap2.step_raw(&bad_nan);
    let out2 = ap2.step_sensor(0.05, &[good]).unwrap();
    assert_eq!(out2.mode, MODE_ORBIT);
    assert_eq!(out2.mission_seq, 0);

    // Inverted steep dive: roll=135 deg, pitch=-30 deg -> rolls left toward upright
    // instead of commanding a positive elevator pull while upside down.
    let mut ap3 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let inverted_dive = ImuSample {
        roll_deg: 135.0,
        pitch_deg: -30.0,
        heading_deg: 90.0,
        ias_kt: 340.0,
        alt_ft: 7500.0,
        ..Default::default()
    };
    let mut out_inv = ap3.step_sensor(0.05, &[inverted_dive]).unwrap();
    for _ in 0..4 {
        out_inv = ap3.step_sensor(0.05, &[inverted_dive]).unwrap();
    }
    assert!(
        out_inv.roll < -0.3,
        "expected strong roll toward upright, got {}",
        out_inv.roll
    );
    assert!(
        out_inv.pitch <= 0.2,
        "expected unloaded pitch while inverted, got {}",
        out_inv.pitch
    );

    // Circular roll/heading voting across +/-180 and 0/360 seam (with outlier rejection),
    // plus circular 2-sample average and unconditional inverted pitch unload at pitch >= dive_limit.
    let mut ap4 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let wrap_a = ImuSample {
        roll_deg: 179.0,
        heading_deg: 359.0,
        ias_kt: 340.0,
        alt_ft: 8500.0,
        ..Default::default()
    };
    let wrap_b = ImuSample {
        roll_deg: -179.0,
        heading_deg: 1.0,
        ias_kt: 340.0,
        alt_ft: 8500.0,
        ..Default::default()
    };
    let wrap_bad = ImuSample {
        roll_deg: 0.0,
        heading_deg: 180.0,
        ias_kt: 340.0,
        alt_ft: 8500.0,
        ..Default::default()
    };
    // Even with the outlier in slot 0, circular median picks one of +/-179 (rolling wings-level),
    // and inverted pitch unload triggers even with pitch_deg == 0.0 >= dive_limit.
    let mut out_wrap = ap4.step_sensor(0.05, &[wrap_bad, wrap_a, wrap_b]).unwrap();
    for _ in 0..4 {
        out_wrap = ap4.step_sensor(0.05, &[wrap_bad, wrap_a, wrap_b]).unwrap();
    }
    assert!(
        out_wrap.roll.abs() > 0.3,
        "expected roll toward upright at +/-179 bank, got {}",
        out_wrap.roll
    );
    assert!(
        out_wrap.pitch <= 0.1,
        "expected unloaded pitch while inverted even at level pitch, got {}",
        out_wrap.pitch
    );

    // Two-sample average across +/-180 seam: 179 and -179 average to +/-180, NOT 0 deg upright.
    let mut ap5 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let mut out_pair = ap5.step_sensor(0.05, &[wrap_a, wrap_b]).unwrap();
    for _ in 0..4 {
        out_pair = ap5.step_sensor(0.05, &[wrap_a, wrap_b]).unwrap();
    }
    assert!(
        out_pair.roll.abs() > 0.3,
        "expected roll toward upright on 179/-179 pair, got {}",
        out_pair.roll
    );

    // imu_sample_is_valid rejects out-of-range rates/angles matching step.c.
    let bad_rate = ImuSample {
        roll_rate_dps: 5000.0,
        ..good
    };
    assert!(!imu_sample_is_valid(&bad_rate));
    let bad_vsi = ImuSample {
        vsi_fpm: 100_000.0,
        ..good
    };
    assert!(!imu_sample_is_valid(&bad_vsi));

    // decode_control_output rejects bad CRC and non-finite fields.
    let mut raw = [0u8; CONTROL_OUTPUT_SIZE];
    raw[0..4].copy_from_slice(&f32::NAN.to_le_bytes());
    assert!(decode_control_output(&raw).is_err());
    raw[0..4].copy_from_slice(&0.1_f32.to_le_bytes());
    raw[32..36].copy_from_slice(&0xdeadbeef_u32.to_le_bytes());
    assert!(decode_control_output(&raw).is_err());
}

#[test]
fn unwrapped_roll_batch_validation_and_envelope_safety() {
    // 1. Single-sample unwrapped roll_deg=350.0 (physically -10 deg) commands left yaw,
    //    and geofence heading away from center commits left bank (since -10 < -5).
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let unwrapped_single = ImuSample {
        roll_deg: 350.0,
        pitch_deg: 2.0,
        heading_deg: 0.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        lat_deg: 37.99, // ~10.2 NM north of SF Bay flying North (hdg_err ~180 deg)
        lon_deg: -122.34,
        ..Default::default()
    };
    let out_yaw = ap
        .step_sensor(0.05, &[unwrapped_single])
        .expect("unwrapped single sample");
    assert!(
        out_yaw.yaw < 0.0,
        "expected left coordinated yaw for roll=350 (-10 deg), got yaw={}",
        out_yaw.yaw
    );
    // After roll slews toward left geofence bank (away from -10 toward -max_home_bank), roll < 0.
    let mut out_geo = out_yaw;
    for _ in 0..5 {
        out_geo = ap.step_sensor(0.05, &[unwrapped_single]).unwrap();
    }
    assert!(
        out_geo.roll < -0.05,
        "expected left homing bank for roll=350 (-10 < -5), got roll={}",
        out_geo.roll
    );

    // 2. handle_command_batch skips invalid mode=99/NaN copy with valid CRC & higher mission_seq,
    //    accepting the valid lower-seq copy in the same batch.
    let mut ap_batch = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let valid_cmd = encode_command_input(MODE_AILERON_ROLL, 1, 0.0, 0.0, 1.0);
    let invalid_mode_hi = encode_command_input(99, 5, 0.0, 0.0, 1.0);
    let invalid_nan_hi = encode_command_input(MODE_LOOP, 6, 0.0, f32::NAN, 1.0);
    let batch = encode_command_batch(&[invalid_mode_hi, valid_cmd, invalid_nan_hi]);
    let voted = ap_batch.step_raw(&batch).expect("command batch filter");
    assert_eq!(voted.mode, MODE_AILERON_ROLL);
    assert_eq!(voted.mission_seq, 1);

    // 3. Stall + steep dive prioritizes full throttle (1.0) and avoids +dive_ff nose-up fight.
    let mut ap_stall_dive = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let stall_dive = ImuSample {
        roll_deg: 0.0,
        pitch_deg: -25.0,
        pitch_rate_dps: 25.0,
        heading_deg: 90.0,
        ias_kt: 150.0,
        alt_ft: 6000.0,
        ..Default::default()
    };
    let mut out_sd = ap_stall_dive.step_sensor(0.05, &[stall_dive]).unwrap();
    for _ in 0..10 {
        out_sd = ap_stall_dive.step_sensor(0.05, &[stall_dive]).unwrap();
    }
    assert_eq!(out_sd.throttle, 1.0, "stall must command full throttle");
    assert!(
        out_sd.pitch <= 0.0,
        "stall + steep dive must not add +dive_ff nose-up pitch, got {}",
        out_sd.pitch
    );

    // 4. Inverted fly_stabilized zeroes coordinated rudder command.
    let mut ap_inv = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let inverted = ImuSample {
        roll_deg: 135.0,
        pitch_deg: -10.0,
        heading_deg: 90.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let out_inv = ap_inv.step_sensor(0.05, &[inverted]).unwrap();
    assert_eq!(
        out_inv.yaw, 0.0,
        "inverted stabilization should zero rudder"
    );

    // 5. PHASE_ENTRY immediately aborts to MODE_ORBIT/PHASE_IDLE when stalling or inverted.
    let mut ap_entry = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    ap_entry
        .send_command(MODE_AILERON_ROLL, 1, 0.0, 0.0, 1.0)
        .unwrap();
    let entry_stall = ImuSample {
        ias_kt: 150.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let out_abort_stall = ap_entry.step_sensor(0.05, &[entry_stall]).unwrap();
    assert_eq!(out_abort_stall.mode, MODE_ORBIT);
    assert_eq!(out_abort_stall.phase, PHASE_IDLE);
    assert_eq!(out_abort_stall.throttle, 1.0);

    ap_entry.send_command(MODE_LOOP, 2, 0.0, 0.0, 1.0).unwrap();
    let entry_inverted = ImuSample {
        roll_deg: 120.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let out_abort_inv = ap_entry.step_sensor(0.05, &[entry_inverted]).unwrap();
    assert_eq!(out_abort_inv.mode, MODE_ORBIT);
    assert_eq!(out_abort_inv.phase, PHASE_IDLE);
}

#[test]
fn inverted_stall_loop_apex_departure_and_orbit_reset() {
    // 1. Inverted + stalling (<185 kt, roll=180, pitch=-20) must unload elevator (no earth-frame
    //    pull into the ground), command full throttle (1.0), and roll wings level first.
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let inv_stall = ImuSample {
        roll_deg: 175.0,
        pitch_deg: -20.0,
        heading_deg: 90.0,
        ias_kt: 145.0,
        alt_ft: 8500.0,
        ..Default::default()
    };
    let mut out = ap.step_sensor(0.05, &[inv_stall]).unwrap();
    for _ in 0..8 {
        out = ap.step_sensor(0.05, &[inv_stall]).unwrap();
    }
    assert_eq!(
        out.throttle, 1.0,
        "inverted stall must command full throttle"
    );
    assert!(
        out.roll < -0.3,
        "inverted stall must roll aggressively toward upright, got roll={}",
        out.roll
    );
    assert!(
        out.pitch.abs() <= 0.05,
        "inverted stall must unload elevator rather than pulling inverted, got pitch={}",
        out.pitch
    );

    // 2. Vertical loop slowing naturally to 125 kt at the inverted apex (past 165 deg) must
    //    keep full throttle and NOT abort, whereas a true tail-slide (<95 kt) aborts to RECOVER.
    let mut ap_loop = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    ap_loop.send_command(MODE_LOOP, 1, 0.0, 0.0, 1.0).unwrap();
    let entry = ImuSample {
        roll_deg: 0.0,
        pitch_deg: 2.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    let out_e = ap_loop.step_sensor(0.05, &[entry]).unwrap();
    assert_eq!(out_e.phase, PHASE_EXEC);

    // Advance past 170 deg of loop accumulation at healthy speed.
    let climbing = ImuSample {
        pitch_rate_dps: 28.0,
        ias_kt: 240.0,
        alt_ft: 10500.0,
        ..entry
    };
    for _ in 0..130 {
        let _ = ap_loop.step_sensor(0.05, &[climbing]).unwrap();
    }
    // Apex at 125 kt inverted: stays in PHASE_EXEC with full throttle (no false abort).
    let apex_slow = ImuSample {
        roll_deg: 180.0,
        pitch_deg: 0.0,
        pitch_rate_dps: 24.0,
        ias_kt: 125.0,
        alt_ft: 11200.0,
        ..entry
    };
    let mut out_apex = ap_loop.step_sensor(0.05, &[apex_slow]).unwrap();
    for _ in 0..10 {
        out_apex = ap_loop.step_sensor(0.05, &[apex_slow]).unwrap();
    }
    assert_eq!(out_apex.mode, MODE_LOOP);
    assert_eq!(out_apex.phase, PHASE_EXEC);
    assert!(
        out_apex.throttle >= 0.99,
        "low-speed loop apex (<220 kt) should keep full throttle, got {}",
        out_apex.throttle
    );

    // True tail-slide departure (85 kt): aborts cleanly into PHASE_RECOVER with full throttle.
    let tailslide = ImuSample {
        ias_kt: 85.0,
        ..apex_slow
    };
    let out_abort = ap_loop.step_sensor(0.05, &[tailslide]).unwrap();
    assert_eq!(out_abort.phase, PHASE_RECOVER);
    assert_eq!(out_abort.throttle, 1.0);

    // 3. Explicit MODE_ORBIT reset clears accumulated PID integrators (e.g. post-crash teleport).
    let mut ap_rst = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let windup = ImuSample {
        roll_deg: 0.0,
        pitch_deg: 2.0,
        ias_kt: 220.0,
        alt_ft: 5000.0,
        vsi_fpm: -2000.0,
        ..Default::default()
    };
    for _ in 0..60 {
        let _ = ap_rst.step_sensor(0.05, &[windup]).unwrap();
    }
    let steady = ImuSample {
        roll_deg: 15.0,
        pitch_deg: 2.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        vsi_fpm: 0.0,
        ..Default::default()
    };
    // Issue explicit MODE_ORBIT reset and verify pitch/throttle settle cleanly toward neutral cruise.
    ap_rst
        .send_command(MODE_ORBIT, 1, 9000.0, 350.0, 15.0)
        .unwrap();
    let mut out_rst = ap_rst.step_sensor(0.05, &[steady]).unwrap();
    for _ in 0..20 {
        out_rst = ap_rst.step_sensor(0.05, &[steady]).unwrap();
    }
    assert_eq!(out_rst.mode, MODE_ORBIT);
    assert!(
        (out_rst.throttle - 0.62).abs() < 0.05,
        "expected cruise throttle ~0.62 after MODE_ORBIT integrator reset, got {}",
        out_rst.throttle
    );

    // 4. decode_control_output rejects out-of-range fields even with valid CRC32.
    let mut raw = [0u8; CONTROL_OUTPUT_SIZE];
    raw[0..4].copy_from_slice(&1.5_f32.to_le_bytes()); // roll > 1.0
    raw[12..16].copy_from_slice(&0.5_f32.to_le_bytes());
    let sum = crc32(&raw[0..32]);
    raw[32..36].copy_from_slice(&sum.to_le_bytes());
    assert!(decode_control_output(&raw).is_err());

    raw[0..4].copy_from_slice(&0.0_f32.to_le_bytes());
    raw[16..20].copy_from_slice(&99_u32.to_le_bytes()); // mode > MODE_DIVE
    let sum2 = crc32(&raw[0..32]);
    raw[32..36].copy_from_slice(&sum2.to_le_bytes());
    assert!(decode_control_output(&raw).is_err());
}

#[test]
fn mode_dive_unloads_pitch_when_steeply_banked_or_inverted() {
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    ap.send_command(MODE_DIVE, 1, 0.0, 0.0, 1.0).unwrap();
    let entry = ImuSample {
        roll_deg: 0.0,
        pitch_deg: -5.0,
        heading_deg: 90.0,
        ias_kt: 320.0,
        alt_ft: 14000.0,
        ..Default::default()
    };
    let out_e = ap.step_sensor(0.05, &[entry]).unwrap();
    assert_eq!(out_e.mode, MODE_DIVE);
    assert_eq!(out_e.phase, PHASE_EXEC);

    // Inverted/steeply banked during fast dive (roll=120 deg, ias=485 kt, pitch=-68 deg):
    // must roll aggressively left toward wings-level and unload pitch rather than pulling
    // earth-frame up while steeply banked/inverted.
    let banked_dive = ImuSample {
        roll_deg: 120.0,
        pitch_deg: -68.0,
        ias_kt: 485.0,
        alt_ft: 13000.0,
        ..entry
    };
    let mut out_inv = out_e;
    for _ in 0..8 {
        out_inv = ap.step_sensor(0.05, &[banked_dive]).unwrap();
    }
    assert_eq!(out_inv.mode, MODE_DIVE);
    assert_eq!(out_inv.phase, PHASE_EXEC);
    assert!(
        out_inv.roll < -0.15,
        "steeply banked dive must roll aggressively toward wings-level, got roll={}",
        out_inv.roll
    );
    assert!(
        out_inv.pitch.abs() < 0.05,
        "steeply banked dive must unload pitch before pulling up, got pitch={}",
        out_inv.pitch
    );

    // Once rolled upright, overspeed dive pull-up resumes normally.
    let upright_dive = ImuSample {
        roll_deg: 10.0,
        ..banked_dive
    };
    let mut out_up = out_inv;
    for _ in 0..6 {
        out_up = ap.step_sensor(0.05, &[upright_dive]).unwrap();
    }
    assert_eq!(out_up.mode, MODE_DIVE);
    assert!(
        out_up.pitch > 0.15,
        "upright fast dive should resume shallowing pull-up, got pitch={}",
        out_up.pitch
    );
}

fn make_sample_frame(from: &str, run: &str, timestamp: u64, data: Vec<u8>) -> bytes::Bytes {
    let payload = monsterxt::peer::encode_gate_peer(&monsterxt::peer::GateEnvelope {
        to: "1".into(),
        from: from.into(),
        run: run.into(),
        body: monsterxt::peer::GateRpc::Sample {
            timestamp,
            data: bytes::Bytes::from(data),
        },
    })
    .unwrap();
    let checksum = monsterxt::wire::checksum(&payload);
    monsterxt::wire::frame_payload(&payload, &checksum).unwrap()
}

#[test]
fn wasm_verifies_raw_xxh3_sample_frames_rejects_tampering_and_duplicate_senders() {
    use monsterxt_demo_cluster::{
        autopilot::{encode_command_frames, encode_sensor_frames},
        protocol::{encode_imu_sample, encode_rf_cmd_sample},
    };

    const RUN1: &str = "1111111111111111";
    const RUN2: &str = "2222222222222222";
    let mut ap = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");

    let mut good = ImuSample {
        roll_deg: 15.0,
        pitch_deg: 1.5,
        heading_deg: 180.0,
        ias_kt: 350.0,
        alt_ft: 9000.0,
        ..Default::default()
    };
    good.crc32 = imu_sample_crc32(&good);
    let mut bad = ImuSample {
        roll_deg: 90.0,
        roll_rate_dps: 120.0,
        ..good
    };
    bad.crc32 = imu_sample_crc32(&bad);

    let f1 = make_sample_frame("1", RUN1, 100, encode_imu_sample(1, 0.05, &good).to_vec());
    let f2 = make_sample_frame("2", RUN1, 101, encode_imu_sample(1, 0.05, &bad).to_vec());
    let f3 = make_sample_frame("3", RUN1, 102, encode_imu_sample(1, 0.05, &good).to_vec());

    let out = ap
        .step_raw(&encode_sensor_frames(0.05, &[f1, f2, f3]))
        .expect("raw sensor frames");
    assert_eq!(out.mode, MODE_ORBIT);
    assert!(out.roll.abs() < 0.05, "got roll={}", out.roll);
    assert!(verify_control_output_crc(&out));

    // A 1-bit tampered RF frame is rejected without changing mode or mission_seq.
    let loop_cmd = encode_command_input(MODE_LOOP, 1, 0.0, 0.0, 1.0);
    let rf_good = make_sample_frame("1", RUN1, 200, encode_rf_cmd_sample(&loop_cmd).to_vec());
    let mut rf_bad = rf_good.to_vec();
    let last = rf_bad.len() - 1;
    rf_bad[last] ^= 0x01;
    let rf_bad = bytes::Bytes::from(rf_bad);

    let rejected = ap
        .step_raw(&encode_command_frames(&[rf_bad]))
        .expect("tampered rf frame does not trap");
    assert_eq!(rejected.mode, MODE_ORBIT);
    assert_eq!(rejected.mission_seq, 0);
    assert!(verify_control_output_crc(&rejected));

    // A mismatched run RF frame is also rejected.
    let rf_wrong_run = make_sample_frame("1", RUN2, 201, encode_rf_cmd_sample(&loop_cmd).to_vec());
    let wrong_run = ap
        .step_raw(&encode_command_frames(&[rf_wrong_run]))
        .expect("wrong run frame does not trap");
    assert_eq!(wrong_run.mode, MODE_ORBIT);
    assert_eq!(wrong_run.mission_seq, 0);

    // Valid RF frame triggers MODE_LOOP.
    let accepted = ap
        .step_raw(&encode_command_frames(&[rf_good]))
        .expect("valid rf frame");
    assert_eq!(accepted.mode, MODE_LOOP);
    assert_eq!(accepted.mission_seq, 1);
    assert!(verify_control_output_crc(&accepted));

    // Duplicate sender frames in one batch cannot outvote a distinct valid sender.
    let dup_imu_bad1 = make_sample_frame("2", RUN1, 302, encode_imu_sample(2, 0.05, &bad).to_vec());
    let dup_imu_bad2 = make_sample_frame("2", RUN1, 303, encode_imu_sample(2, 0.05, &bad).to_vec());
    let dup_imu_good =
        make_sample_frame("1", RUN1, 304, encode_imu_sample(2, 0.05, &good).to_vec());
    let mut ap2 = AutopilotWasm::load(&wasm_path()).expect("load step.wasm");
    let out_dup = ap2
        .step_raw(&encode_sensor_frames(
            0.05,
            &[dup_imu_bad1, dup_imu_bad2, dup_imu_good],
        ))
        .expect("deduplicated sensor frames");
    // Only 1 copy of `bad` (from "2") + 1 copy of `good` (from "1") are accepted;
    // their average roll (52.5 deg) is strictly smaller than 2-to-1 majority (90 deg).
    assert!(
        out_dup.roll.abs() < 0.15,
        "duplicate sender should not win 2-to-1 vote, got roll={}",
        out_dup.roll
    );
    assert!(verify_control_output_crc(&out_dup));
}
