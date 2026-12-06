//! Two real Procs receive identical ordered inputs. Tests control remote
//! replies, Apply completions and protocol time independently.
#![allow(dead_code)]
use monsterxt::{
    Bytes, Code, Value, engine,
    local::{Input, LocalReply, OrderedInput, StartupRequest},
    proc::{Options, Proc},
    protocol::{
        self, ApplyCompletion, ApplyReply, Envelope, Event, Execute, Outcome, Status, WasmId,
    },
    rpc::{self, ApplyRequest, ReplyFields, Rpc, RpcEnvelope},
    storage::{ProcRole, Receipt},
    wire,
};
use std::{cell::RefCell, rc::Rc};

pub const MODULE: [u8; 16] = [3; 16];
pub const RAM: [u8; 16] = [4; 16];
pub type Outputs = Vec<Envelope<Value>>;
pub fn nonce(id: &str) -> String {
    format!("{:032x}", u128::from_be_bytes(wire::hash(id.as_bytes())))
}
pub fn kind(v: &Value) -> &str {
    rpc::field(v, "type").unwrap().as_str().unwrap()
}
pub fn named(out: &Outputs, tag: &str) -> Option<Value> {
    out.iter()
        .find(|o| kind(&o.message) == tag)
        .map(|o| o.message.clone())
}
pub fn rpc_to(out: &Outputs, to: &str, tag: &str) -> RpcEnvelope {
    rmpv::ext::from_value(
        out.iter()
            .find(|o| o.to == to && kind(&o.message) == tag)
            .unwrap_or_else(|| panic!("missing {tag} to {to} in {out:?}"))
            .message
            .clone(),
    )
    .unwrap()
}
pub fn rpc(out: &Outputs, to: &str, tag: &str) -> Rpc {
    rpc_to(out, to, tag).rpc
}
pub fn matching(out: &Outputs, code: Code) -> bool {
    out.iter().any(|o| {
        kind(&o.message) == "fence"
            && rpc::field(&o.message, "code").and_then(Value::as_i64) == Some(code.number())
    })
}
pub struct Protocol {
    pub procs: Vec<Proc>,
    pub now: u64,
    pub tick: i64,
    pub status: Option<Status>,
    pub nodes: Vec<String>,
    pub id: String,
    pub nonce: String,
    sent: Rc<RefCell<Vec<(ProcRole, LocalReply)>>>,
}
impl Protocol {
    pub fn new(ids: &[&str], opts: engine::Options) -> Self {
        let id = ids[0].to_owned();
        let ns = nonce(&id);
        let nodes: Vec<String> = ids.iter().map(|i| (*i).into()).collect();
        let sent = Rc::new(RefCell::new(Vec::new()));
        let mut procs = Vec::new();
        for role in [ProcRole::A, ProcRole::B] {
            let captured = Rc::clone(&sent);
            let mut p = Proc::new(
                role,
                id.clone(),
                nodes.clone(),
                Box::new(move |_, f| {
                    captured.borrow_mut().push((role, wire::decode_frame(&f)?));
                    Ok(())
                }),
                Options {
                    protocol: opts.clone(),
                    ..Default::default()
                },
            )
            .unwrap();
            for req in [
                StartupRequest::Hello {
                    cid: nonce("hello"),
                    seed: [9; 16],
                    member_nonce: ns.clone(),
                },
                StartupRequest::Open { cid: nonce("open") },
            ] {
                p.on_receive(wire::encode_frame(&req).unwrap(), "gate");
                assert!(!p.is_stopped(), "{:?}", p.fatal_error());
            }
            procs.push(p);
        }
        let mut p = Self {
            procs,
            id,
            nonce: ns,
            nodes,
            now: 0,
            tick: 0,
            status: None,
            sent,
        };
        p.input(Input::Start {
            wasm_id: WasmId {
                module_hash: MODULE,
                ram_hash: RAM,
            },
        });
        p
    }
    pub fn input(&mut self, input: Input) -> Outputs {
        self.sent.borrow_mut().clear();
        self.tick += 1;
        let frame = wire::encode_frame(&OrderedInput {
            cid: nonce(&format!("step{}", self.tick)),
            tick_count: self.tick,
            timems: self.now,
            input,
        })
        .unwrap();
        for p in &mut self.procs {
            p.on_receive(frame.clone(), "gate");
        }
        let replies = self.sent.borrow();
        if replies.is_empty() {
            return Vec::new();
        }
        assert_eq!(replies.len(), 2, "both local Procs complete each input");
        if let LocalReply::Err { error, .. } = &replies[0].1 {
            assert!(
                matches!(&replies[1].1, LocalReply::Err { error: second, .. } if second == error)
            );
            assert!(
                self.procs
                    .iter()
                    .all(|p| p.is_stopped() && p.fatal_error() == Some(error))
            );
            return Vec::new();
        }
        let get = |i: usize| match &replies[i].1 {
            LocalReply::Ack {
                outputs: Some(outputs),
                ..
            } => outputs,
            _ => panic!("{:?}", replies[i]),
        };
        let a = get(0);
        let b = get(1);
        assert_eq!(a.len(), b.len());
        let mut outputs = vec![];
        for (bytes, hash) in a.iter().zip(b) {
            assert_eq!(&wire::checksum(bytes), hash.as_ref());
            let o: Envelope<Value> = if bytes.first() == Some(&0x0a) {
                let peer = monsterxt::peer::decode(bytes).unwrap();
                Envelope {
                    to: peer.to,
                    message: wire::decode_payload(&wire::encode_payload(&peer.message).unwrap())
                        .unwrap(),
                }
            } else {
                wire::decode_payload(bytes).unwrap()
            };
            if let Ok(Event::Change { status }) = rmpv::ext::from_value(o.message.clone()) {
                self.status = Some(status)
            }
            outputs.push(o);
        }
        outputs
    }
    pub fn at(&mut self, now: u64) -> Outputs {
        self.now = now;
        self.input(Input::Tick)
    }
    pub fn send(&mut self, from: &str, rpc: Rpc) -> Outputs {
        let run = self.status.as_ref().and_then(|s| s.run.clone());
        self.peer(from, &nonce(from), run, rpc)
    }
    pub fn peer(&mut self, from: &str, ns: &str, run: Option<String>, rpc: Rpc) -> Outputs {
        let payload = monsterxt::peer::encode(
            &self.id,
            RpcEnvelope {
                from: from.into(),
                member_nonce: ns.into(),
                to_nonce: Some(self.nonce.clone()),
                run,
                rpc,
            },
        )
        .unwrap();
        self.input(Input::ClusterMessage {
            frame: wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap(),
        })
    }
    pub fn ack(&mut self, from: &str, request: &Rpc, fields: ReplyFields) -> Outputs {
        self.send(
            from,
            Rpc::Ack {
                cid: request.cid().unwrap().into(),
                term: self.status.as_ref().unwrap().term,
                fields,
            },
        )
    }
    pub fn leader(&mut self) -> Outputs {
        let out = self.at(400);
        let ids = self.nodes[1..].to_vec();
        let q = self.nodes.len() / 2;
        let mut beats = Vec::new();
        for (i, id) in ids.iter().enumerate() {
            let ask = rpc(&out, id, "vote_request");
            let cid = ask.cid().unwrap().to_owned();
            let term = ask.term().unwrap();
            // Seed the candidate's discovery map using its own outstanding request.
            self.peer(
                id,
                &nonce(id),
                None,
                Rpc::Nonce {
                    cid: cid.clone(),
                    requested_nonce: None,
                },
            );
            if i < q {
                beats = self.peer(
                    id,
                    &nonce(id),
                    None,
                    Rpc::Vote {
                        cid,
                        term,
                        vote_granted: true,
                    },
                );
            }
        }
        let run = self.nonce.clone();
        for id in ids {
            let heartbeat = rpc(&beats, &id, "append");
            if rpc_to(&beats, &id, "append").to_nonce.is_none() {
                self.peer(
                    &id,
                    &nonce(&id),
                    Some(run.clone()),
                    Rpc::Nonce {
                        cid: heartbeat.cid().unwrap().into(),
                        requested_nonce: None,
                    },
                );
            }
            self.ack(
                &id,
                &heartbeat,
                ReplyFields {
                    seq: Some(0),
                    ready: Some(true),
                    ..Default::default()
                },
            );
        }
        assert_eq!(self.status.as_ref().unwrap().state, protocol::State::Leader);
        beats
    }
    pub fn append(&mut self, tag: &str) -> Outputs {
        self.input(Input::Append {
            client_id: nonce(tag),
            items: vec![Bytes::from_static(b"test")],
        })
    }
    pub fn commit(&mut self, out: &Outputs) -> Outputs {
        let mut result = Vec::new();
        let followers = self.nodes[1..=self.nodes.len() / 2].to_vec();
        for id in followers {
            let m = rpc(out, &id, "append");
            result.extend(self.ack(
                &id,
                &m,
                ReplyFields {
                    seq: Some(1),
                    ..Default::default()
                },
            ));
        }
        result
    }
    pub fn execute(&mut self, out: &Outputs) -> (Execute, Outputs) {
        let ApplyRequest::Execute { execute } =
            rmpv::ext::from_value(named(out, "execute").unwrap()).unwrap()
        else {
            panic!("not execute")
        };
        let outcomes = vec![Outcome::Fulfilled(Bytes::from_static(b"ok")); execute.items.len()];
        let local_digest =
            protocol::digest_cmd(&execute.run, execute.seq, &MODULE, &RAM, &outcomes).unwrap();
        let receipt = Receipt {
            seq: execute.seq,
            entry_hash: execute.entry_hash,
            local_digest,
        };
        let done = self.input(Input::ApplyResult {
            reply: ApplyReply::Completion(ApplyCompletion {
                cid: execute.cid.clone(),
                tick_count: execute.tick_count,
                receipt,
                outcomes,
                ram_hash: RAM,
            }),
        });
        (execute, done)
    }
    pub fn agreement(&mut self) -> i64 {
        let out = self.append("first");
        let committed = self.commit(&out);
        let (e, _) = self.execute(&committed);
        let digest = self.procs[0]
            .store
            .load()
            .unwrap()
            .applied_local_digest
            .unwrap();
        let mut sync = Vec::new();
        let followers = self.nodes[1..=self.nodes.len() / 2].to_vec();
        for id in followers {
            sync.extend(self.send(
                &id,
                Rpc::MonsterOutcome {
                    cid: nonce("outcome"),
                    cmd_seq: e.seq,
                    digest,
                },
            ));
        }
        self.commit(&sync);
        assert_eq!(self.procs[0].store.load().unwrap().pending_cmd_seq, None);
        e.seq
    }
}
pub mod owners {
    use monsterxt::{
        Bytes, Code, Error, Result,
        apply::{Apply, Guest},
        engine,
        gate::{Gate, GateOptions},
        local::{Received, SendFrame},
        proc::{Options, Proc},
        rpc::Rpc,
        storage::ProcRole,
        wire,
    };
    use std::{
        cell::{Cell, RefCell},
        collections::BTreeMap,
        rc::Rc,
        time::Duration,
    };
    use tokio::{sync::mpsc, task::JoinHandle};
    pub type Filter = Rc<RefCell<Box<dyn FnMut(&str, &str, &Rpc) -> bool>>>;
    pub struct Counter {
        pub ram: Rc<RefCell<Vec<u8>>>,
        pub calls: Rc<RefCell<Vec<(u64, u32)>>>,
        pub delay: Rc<Cell<u64>>,
    }
    impl Guest for Counter {
        fn init(&mut self) -> Result<()> {
            self.ram.borrow_mut().fill(0);
            Ok(())
        }
        async fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> Result<Bytes> {
            self.calls.borrow_mut().push((seq, idx));
            if self.delay.get() > 0 {
                tokio::time::sleep(Duration::from_millis(self.delay.get())).await;
            }
            if input == b"trap" {
                return Err(Error::new(Code::ApplyError, "mock trap"));
            }
            let add = if input.is_empty() {
                0
            } else {
                u64::from_le_bytes(
                    input
                        .try_into()
                        .map_err(|_| Error::new(Code::ArgumentIllegal, "counter input width"))?,
                )
            };
            let mut ram = self.ram.borrow_mut();
            let next = u64::from_le_bytes(ram[..8].try_into().unwrap()).wrapping_add(add);
            ram[..8].copy_from_slice(&next.to_le_bytes());
            Ok(Bytes::copy_from_slice(&ram[..8]))
        }
        fn snapshot(&self) -> Result<Bytes> {
            Ok(Bytes::copy_from_slice(&self.ram.borrow()))
        }
        fn swap(&mut self, image: &[u8]) -> Result<()> {
            *self.ram.borrow_mut() = image.to_vec();
            Ok(())
        }
    }
    pub struct Node {
        pub gate: Gate,
        pub ram: Rc<RefCell<Vec<u8>>>,
        pub calls: Rc<RefCell<Vec<(u64, u32)>>>,
        pub delay: Rc<Cell<u64>>,
        pub tasks: Vec<JoinHandle<()>>,
    }
    pub struct Cluster {
        pub ids: Vec<String>,
        pub nodes: BTreeMap<String, Node>,
        pub options: engine::Options,
        pub filter: Filter,
        pub faults: Rc<RefCell<Vec<(String, Error)>>>,
        routes: Rc<RefCell<BTreeMap<String, Gate>>>,
        pub ram_size: usize,
    }
    impl Cluster {
        pub fn new(count: usize) -> Self {
            Self {
                ids: (0..count)
                    .map(|i| char::from(b'a' + i as u8).to_string())
                    .collect(),
                nodes: BTreeMap::new(),
                options: engine::Options {
                    election_timeout: 100,
                    append_timeout: 500,
                    ..Default::default()
                },
                filter: Rc::new(RefCell::new(Box::new(|_, _, _| true))),
                faults: Rc::new(RefCell::new(Vec::new())),
                routes: Rc::new(RefCell::new(BTreeMap::new())),
                ram_size: 8,
            }
        }
        pub async fn start(&mut self) {
            for id in self.ids.clone() {
                self.add(&id).await;
            }
            self.leader().await;
        }
        pub async fn add(&mut self, id: &str) {
            let mut local = BTreeMap::new();
            let mut receivers = BTreeMap::new();
            for role in ["procA", "procB", "apply"] {
                let (tx, rx) = mpsc::channel(4096);
                local.insert(role.to_string(), tx);
                receivers.insert(role.to_string(), rx);
            }
            let routes = self.routes.clone();
            let from = id.to_string();
            let filter = self.filter.clone();
            let send: SendFrame = Box::new(move |to, frame| {
                let payload = wire::verify_frame(&frame)?;
                if !monsterxt::peer::is_gate_peer(payload) {
                    let envelope = monsterxt::peer::decode(payload)?;
                    if !(filter.borrow_mut())(&from, to, &envelope.message.rpc) {
                        return Ok(());
                    }
                }
                if let Some(gate) = routes.borrow().get(to) {
                    gate.on_receive(frame, None)?
                }
                Ok(())
            });
            let local_send: SendFrame = Box::new(move |to, frame| {
                local
                    .get(to)
                    .unwrap()
                    .try_send(Received {
                        from: "gate".into(),
                        frame,
                    })
                    .map_err(|e| Error::new(Code::SendError, e.to_string()))
            });
            let (gate, mut runner) = Gate::new(
                id,
                self.ids.clone(),
                send,
                local_send,
                GateOptions {
                    tick_interval: Duration::from_millis(2),
                    ..Default::default()
                },
            )
            .unwrap();
            let errors = self.faults.clone();
            let owner = format!("{id}/gate");
            runner
                .diagnostics()
                .on_error(move |error| errors.borrow_mut().push((owner.clone(), error.clone())));
            self.routes
                .borrow_mut()
                .insert(id.to_string(), gate.clone());
            let mut tasks = vec![tokio::task::spawn_local(runner.run())];
            for role in [ProcRole::A, ProcRole::B] {
                let receiver = gate.receiver();
                let local_send: SendFrame = Box::new(move |_, frame| {
                    receiver
                        .try_send((frame, Some(role.as_str().into())))
                        .map_err(|e| Error::new(Code::SendError, e.to_string()))
                });
                let mut proc = Proc::new(
                    role,
                    id,
                    self.ids.clone(),
                    local_send,
                    Options {
                        protocol: self.options.clone(),
                        ..Default::default()
                    },
                )
                .unwrap();
                let errors = self.faults.clone();
                let owner = format!("{id}/{}", role.as_str());
                proc.diagnostics.on_error(move |error| {
                    errors.borrow_mut().push((owner.clone(), error.clone()))
                });
                let rx = receivers.remove(role.as_str()).unwrap();
                tasks.push(tokio::task::spawn_local(async move {
                    let _ = proc.run(rx).await;
                }));
            }
            let ram = Rc::new(RefCell::new(vec![0; self.ram_size]));
            let calls = Rc::new(RefCell::new(Vec::new()));
            let delay = Rc::new(Cell::new(0));
            let mut apply = Apply::new(
                id,
                [1; 16],
                Counter {
                    ram: ram.clone(),
                    calls: calls.clone(),
                    delay: delay.clone(),
                },
            )
            .unwrap();
            let errors = self.faults.clone();
            let owner = format!("{id}/apply");
            apply
                .diagnostics()
                .on_error(move |error| errors.borrow_mut().push((owner.clone(), error.clone())));
            let receiver = gate.receiver();
            let local_send: SendFrame = Box::new(move |_, frame| {
                receiver
                    .try_send((frame, Some("apply".into())))
                    .map_err(|e| Error::new(Code::SendError, e.to_string()))
            });
            let rx = receivers.remove("apply").unwrap();
            tasks.push(tokio::task::spawn_local(async move {
                let _ = apply.run(rx, local_send).await;
            }));
            self.nodes.insert(
                id.to_string(),
                Node {
                    gate: gate.clone(),
                    ram,
                    calls,
                    delay,
                    tasks,
                },
            );
            tokio::time::timeout(Duration::from_secs(5), gate.open())
                .await
                .unwrap()
                .unwrap();
        }
        pub async fn leader(&self) -> String {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                for (id, node) in &self.nodes {
                    if node.gate.is_open()
                        && node.gate.status().state == monsterxt::protocol::State::Leader
                    {
                        return id.clone();
                    }
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "no leader; errors {:?}",
                    self.faults.borrow()
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
        pub async fn stop(&mut self, id: &str) {
            if let Some(node) = self.nodes.remove(id) {
                self.routes.borrow_mut().remove(id);
                let _ = node.gate.close().await;
                for task in node.tasks {
                    task.abort();
                }
            }
        }
        pub async fn close(&mut self) {
            for id in self.nodes.keys().cloned().collect::<Vec<_>>() {
                self.stop(&id).await;
            }
        }
        pub async fn append(&self, id: &str, add: u64) -> (String, i64, u64) {
            let (run, seq, value) = tokio::time::timeout(
                Duration::from_secs(5),
                self.nodes[id]
                    .gate
                    .append(Bytes::copy_from_slice(&add.to_le_bytes())),
            )
            .await
            .unwrap()
            .unwrap();
            (
                run,
                seq,
                u64::from_le_bytes(value.as_ref().try_into().unwrap()),
            )
        }
        pub async fn value(&self, id: &str, expected: u64) {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            loop {
                let value =
                    u64::from_le_bytes(self.nodes[id].ram.borrow()[..8].try_into().unwrap());
                if value == expected {
                    return;
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "{id} value {value}, expected{expected}; {:?}",
                    self.faults.borrow()
                );
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        }
    }
    impl Drop for Cluster {
        fn drop(&mut self) {
            for node in self.nodes.values() {
                for task in &node.tasks {
                    task.abort();
                }
            }
        }
    }
}
