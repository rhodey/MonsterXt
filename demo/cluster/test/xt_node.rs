use monsterxt_demo_cluster::autopilot::{ImuSample, select_imu_batch};
use std::{
    collections::BTreeMap,
    time::{Duration, Instant},
};

#[test]
fn select_imu_batch_tolerates_1tick_skew_drops_stale_and_handles_rewind() {
    let now = Instant::now();
    let make_sample = |roll: f32| ImuSample {
        roll_deg: roll,
        alt_ft: 9000.0,
        ias_kt: 350.0,
        ..Default::default()
    };

    // Consecutive tick with 1-tick skew + median dt_s rejecting single outlier dt.
    let mut map = BTreeMap::new();
    map.insert("1".to_string(), (now, 100, 0.033, make_sample(1.0)));
    map.insert("2".to_string(), (now, 101, 0.033, make_sample(2.0)));
    map.insert("3".to_string(), (now, 101, 0.250, make_sample(3.0)));
    let mut last_tick = 100;
    let (dt, batch) = select_imu_batch(&mut map, now, &mut last_tick).expect("3-node batch");
    assert!((dt - 0.033).abs() < 1e-6);
    assert_eq!(batch.len(), 3);
    assert_eq!(last_tick, 101);

    // Skipped tick (delta_ticks = 2, e.g. --hz 60 at 30 Hz TDMA) scales median dt accurately.
    let mut map_skip = BTreeMap::new();
    map_skip.insert("1".to_string(), (now, 103, 0.0167, make_sample(1.0)));
    map_skip.insert("2".to_string(), (now, 103, 0.0167, make_sample(2.0)));
    let (dt_skip, batch_skip) =
        select_imu_batch(&mut map_skip, now, &mut last_tick).expect("skipped-tick batch");
    assert!((dt_skip - 0.0334).abs() < 1e-4, "got dt_skip={dt_skip}");
    assert_eq!(batch_skip.len(), 2);
    assert_eq!(last_tick, 103);

    let mut map_stale = BTreeMap::new();
    map_stale.insert("1".to_string(), (now, 98, 0.033, make_sample(10.0)));
    map_stale.insert("2".to_string(), (now, 100, 0.033, make_sample(20.0)));
    map_stale.insert("3".to_string(), (now, 100, 0.033, make_sample(30.0)));
    let mut last_tick2 = 99;
    let (_dt, batch2) =
        select_imu_batch(&mut map_stale, now, &mut last_tick2).expect("2-node batch");
    assert_eq!(batch2.len(), 2);
    assert!(batch2.iter().all(|s| s.roll_deg >= 20.0));
    assert_eq!(last_tick2, 100);

    let old = now - Duration::from_millis(30);
    let mut map_rewind = BTreeMap::new();
    map_rewind.insert("1".to_string(), (now, 1, 0.033, make_sample(5.0)));
    map_rewind.insert("2".to_string(), (now, 1, 0.033, make_sample(6.0)));
    map_rewind.insert("3".to_string(), (old, 5000, 0.033, make_sample(99.0)));
    let mut last_tick3 = 5000;
    let (_dt, batch3) =
        select_imu_batch(&mut map_rewind, now, &mut last_tick3).expect("post-rewind batch");
    assert_eq!(batch3.len(), 2);
    assert!(batch3.iter().all(|s| s.roll_deg < 10.0));
    assert_eq!(last_tick3, 1);
}
