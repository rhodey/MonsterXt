#[path = "support/protocol.rs"]
mod support;
use monsterxt::{Bytes, Code};
use std::time::Duration;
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
            let result = c.nodes[&leader]
                .gate
                .append_batch(vec![
                    Bytes::copy_from_slice(&1u64.to_le_bytes()),
                    Bytes::new(),
                    Bytes::copy_from_slice(&4u64.to_le_bytes()),
                ])
                .await
                .unwrap();
            assert_eq!(result.run, run);
            assert_eq!(
                result
                    .results
                    .iter()
                    .map(|o| u64::from_le_bytes(o.value().as_ref().try_into().unwrap()))
                    .collect::<Vec<_>>(),
                vec![17, 17, 21]
            );
            for id in &c.ids {
                c.value(id, 21).await;
            }
            let batch_seq = result.cmd_seq as u64;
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
