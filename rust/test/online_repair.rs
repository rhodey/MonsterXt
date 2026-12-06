#[path = "support/protocol.rs"]
mod support;
use monsterxt::rpc::Rpc;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet},
    rc::Rc,
    time::Duration,
};
use support::owners::Cluster;
use tokio::task::LocalSet;

#[tokio::test(flavor = "current_thread")]
async fn restarted_follower_installs_db1_and_chunked_ram_in_existing_owners() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.ram_size = 12_345;
            c.options.repair.pages = 1;
            c.start().await;
            let leader = c.leader().await;
            assert_eq!(c.append(&leader, 11).await.2, 11);
            for id in &c.ids {
                c.value(id, 11).await;
            }
            let target = c.ids.iter().find(|id| **id != leader).unwrap().clone();
            c.stop(&target).await;
            assert_eq!(c.append(&leader, 7).await.2, 18);
            c.add(&target).await;
            c.value(&target, 18).await;
            let (_, seq, sum) = c.append(&leader, 2).await;
            assert_eq!(sum, 20);
            for id in &c.ids {
                c.value(id, 20).await;
            }
            assert_eq!(
                c.nodes[&target].calls.borrow().as_slice(),
                &[(seq as u64, 0)],
                "the repaired guest starts at the next command"
            );
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn repair_retries_lost_requests_and_replies_without_reinstalling() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.ram_size = 9_000;
            c.options.repair.pages = 1;
            c.start().await;
            let leader = c.leader().await;
            c.append(&leader, 33).await;
            for id in &c.ids {
                c.value(id, 33).await;
            }
            let target = c.ids.iter().find(|id| **id != leader).unwrap().clone();
            c.stop(&target).await;
            let requests = Rc::new(RefCell::new(BTreeMap::<String, String>::new()));
            let dropped = Rc::new(RefCell::new(BTreeSet::new()));
            let drops = dropped.clone();
            let rpc = requests.clone();
            let target_id = target.clone();
            *c.filter.borrow_mut() = Box::new(move |from, to, message| {
                let kind = match message {
                    Rpc::RepairRequest { .. } => "repair_request",
                    Rpc::RepairStatus { .. } => "repair_status",
                    Rpc::RepairRead { .. } => "repair_read",
                    Rpc::RepairInstalled { .. } => "repair_installed",
                    Rpc::Ack { .. } => "ack",
                    _ => return true,
                };
                let cid = message.cid().unwrap();
                if from == target_id && kind != "ack" {
                    rpc.borrow_mut().insert(cid.to_string(), kind.to_string());
                    if drops.borrow_mut().insert(format!("request-{kind}")) {
                        return false;
                    }
                }
                if to == target_id
                    && kind == "ack"
                    && let Some(request) = rpc.borrow().get(cid)
                    && drops.borrow_mut().insert(format!("reply-{request}"))
                {
                    return false;
                }
                true
            });
            c.add(&target).await;
            c.value(&target, 33).await;
            // Installed confirmation can still be pending after the RAM swap.
            tokio::time::sleep(Duration::from_millis(150)).await;
            assert_eq!(c.append(&leader, 2).await.2, 35);
            c.value(&target, 35).await;
            assert_eq!(dropped.borrow().len(), 8, "{:?}", dropped.borrow());
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}

#[tokio::test(flavor = "current_thread")]
async fn committed_commands_continue_while_frozen_ram_is_being_copied() {
    LocalSet::new()
        .run_until(async {
            let mut c = Cluster::new(3);
            c.ram_size = 32_768;
            c.options.repair.pages = 1;
            c.start().await;
            let leader = c.leader().await;
            c.append(&leader, 1).await;
            for id in &c.ids {
                c.value(id, 1).await;
            }
            let target = c.ids.iter().find(|id| **id != leader).unwrap().clone();
            c.stop(&target).await;
            let reading = Rc::new(Cell::new(false));
            let flag = reading.clone();
            *c.filter.borrow_mut() = Box::new(move |_, _, message| {
                if matches!(message, Rpc::RepairRead { .. }) {
                    flag.set(true);
                }
                true
            });
            c.add(&target).await;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
            while !reading.get() {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            for _ in 0..8 {
                c.append(&leader, 1).await;
            }
            c.value(&target, 9).await;
            assert!(c.faults.borrow().is_empty(), "{:?}", c.faults.borrow());
            c.close().await;
        })
        .await;
}
