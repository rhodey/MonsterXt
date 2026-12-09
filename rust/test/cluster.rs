#[path = "support/protocol.rs"]
mod support;
use monsterxt::{
    Bytes, Code,
    gate::{EventKind, GateEvent},
};
use std::{cell::RefCell, collections::BTreeMap, rc::Rc, time::Duration};
use support::owners::Cluster;
use tokio::task::LocalSet;

#[tokio::test(flavor = "current_thread")]
async fn real_owners_agree_on_single_forwarded_and_batched_bytes() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader = c.leader().await;
            let (run, seq, value) = c.append(&leader, 7).await;
            assert_eq!(value, 7);
            assert_eq!(seq, 1);
            let follower = c.ids.iter().find(|id| **id != leader).unwrap().clone();
            let (next_run, next_seq, value) = c.append(&follower, 9).await;
            assert_eq!(next_run, run);
            assert!(next_seq > seq);
            assert_eq!(value, 16);
            let (batch_run, cmd_seq, values) = c.nodes[&leader]
                .gate
                .append_batch(vec![
                    Bytes::copy_from_slice(&1u64.to_le_bytes()),
                    Bytes::new(),
                    Bytes::copy_from_slice(&4u64.to_le_bytes()),
                ])
                .await
                .unwrap();
            assert_eq!(batch_run, run);
            assert_eq!(
                values
                    .iter()
                    .map(|value| u64::from_le_bytes(value.as_ref().try_into().unwrap()))
                    .collect::<Vec<_>>(),
                vec![17, 17, 21]
            );
            for id in &c.ids {
                c.value(id, 21).await;
            }
            let batch_seq = cmd_seq as u64;
            assert_eq!(
                c.nodes[&leader].calls.borrow().as_slice(),
                &[
                    (1, 0),
                    (next_seq as u64, 0),
                    (batch_seq, 0),
                    (batch_seq, 1),
                    (batch_seq, 2)
                ]
            );
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn dropping_an_admitted_append_future_does_not_cancel_it() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader = c.leader().await;
            drop(
                c.nodes[&leader]
                    .gate
                    .append(Bytes::copy_from_slice(&3u64.to_le_bytes())),
            );
            c.value(&leader, 3).await;
            assert_eq!(c.append(&leader, 4).await.2, 7);
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn a_new_startup_run_has_fresh_ram_and_starts_at_seq_one() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader = c.leader().await;
            let run = c.append(&leader, 12).await.0;
            c.close().await;
            c.start().await;
            let leader = c.leader().await;
            let next = c.append(&leader, 1).await;
            assert_ne!(next.0, run);
            assert_eq!(next.2, 1);
            assert_eq!(c.nodes[&leader].calls.borrow().as_slice(), &[(1, 0)]);
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn guest_traps_are_fatal_and_not_item_error_results() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader = c.leader().await;
            let result = tokio::time::timeout(
                Duration::from_secs(3),
                c.nodes[&leader].gate.append(Bytes::from_static(b"trap")),
            )
            .await
            .unwrap();
            assert!(result.is_err());
            assert!(
                c.faults
                    .borrow()
                    .iter()
                    .any(|(_, e)| e.code == Some(Code::ApplyError)),
                "{:?}",
                c.faults.borrow()
            );
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn sync_event_delivers_verified_values_to_leader_and_followers() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader = c.leader().await;

            type SyncMap = Rc<RefCell<BTreeMap<String, Vec<(i64, Option<Vec<Bytes>>)>>>>;
            let seen: SyncMap = Rc::new(RefCell::new(BTreeMap::new()));
            for (id, node) in &c.nodes {
                let id = id.clone();
                let seen = seen.clone();
                node.gate
                    .on(EventKind::Sync, move |ev| {
                        if let GateEvent::Sync {
                            cmd_seq, values, ..
                        } = ev
                        {
                            seen.borrow_mut()
                                .entry(id.clone())
                                .or_default()
                                .push((*cmd_seq, values.clone()));
                        }
                    })
                    .unwrap();
            }

            let (_run, seq, vals) = c.nodes[&leader]
                .gate
                .append_batch(vec![
                    Bytes::copy_from_slice(&4u64.to_le_bytes()),
                    Bytes::copy_from_slice(&5u64.to_le_bytes()),
                ])
                .await
                .unwrap();
            assert_eq!(vals.len(), 2);

            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while tokio::time::Instant::now() < deadline {
                if c.nodes.keys().all(|id| {
                    seen.borrow()
                        .get(id)
                        .is_some_and(|v| v.iter().any(|(s, _)| *s == seq))
                }) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }

            for id in c.nodes.keys() {
                let list = seen.borrow();
                let entry = list
                    .get(id)
                    .and_then(|v| v.iter().find(|(s, _)| *s == seq))
                    .unwrap_or_else(|| panic!("node {id} missed sync for seq {seq}"));
                assert_eq!(entry.1.as_ref(), Some(&vals), "node {id} sync values");
            }
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn run_survives_leader_crash_preserves_state_and_repairs_restarted_leader() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.start().await;
            let leader1 = c.leader().await;
            let term1 = c.nodes[&leader1].gate.status().term;
            let (run1, _, v1) = c.append(&leader1, 10).await;
            assert_eq!(v1, 10);
            let (run2, _, v2) = c.append(&leader1, 20).await;
            assert_eq!(run2, run1);
            assert_eq!(v2, 30);
            let (run3, _, v3) = c.append(&leader1, 30).await;
            assert_eq!(run3, run1);
            assert_eq!(v3, 60);

            let survivors: Vec<String> = c
                .ids
                .iter()
                .filter(|id| **id != leader1)
                .cloned()
                .collect();
            for id in &survivors {
                c.value(id, 60).await;
            }
            // Wait until both surviving followers have synced their run clock.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while survivors
                .iter()
                .any(|id| c.nodes[id].gate.now().unwrap().is_none())
            {
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "survivors did not sync clock"
                );
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            let clock_before: BTreeMap<String, u64> = survivors
                .iter()
                .map(|id| (id.clone(), c.nodes[id].gate.now().unwrap().unwrap()))
                .collect();

            // Kill leader1: the two survivors must elect a new leader on the SAME run.
            c.stop(&leader1).await;
            let leader2 = c.leader().await;
            assert_ne!(leader2, leader1);
            let status2 = c.nodes[&leader2].gate.status();
            assert_eq!(status2.run.as_deref(), Some(run1.as_str()));
            assert!(status2.term > term1);
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());

            // Monotonic clock continuity across failover on both survivors.
            for id in &survivors {
                let after = c.nodes[id].gate.now().unwrap().unwrap();
                assert!(
                    after >= clock_before[id],
                    "node {id} clock regressed: {after} < {}",
                    clock_before[id]
                );
            }

            // State in WASM RAM continues seamlessly on the exact same run.
            let (after_run, _, v4) = c.append(&leader2, 40).await;
            assert_eq!(after_run, run1);
            assert_eq!(v4, 100);
            for id in &survivors {
                c.value(id, 100).await;
            }

            // Restarted old leader starts fresh, repairs online onto run1, and rejoins.
            c.add(&leader1).await;
            let (rejoined_run, _, v5) = c.append(&leader2, 5).await;
            assert_eq!(rejoined_run, run1);
            assert_eq!(v5, 105);
            c.value(&leader1, 105).await;
            assert_eq!(
                c.nodes[&leader1].gate.status().run.as_deref(),
                Some(run1.as_str())
            );
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}
