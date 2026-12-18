//! WASM execution owner and independent frozen repair RAM.
use crate::wire::Digest;
use crate::{
    Value,
    diagnostics::{Diagnostics, StopHandle, panic_error},
    error::{Code, Error, Result},
    local::{self, LocalReply, Received, SendFrame, StartupRequest},
    protocol::{
        ApplyCompletion, Execute, Hash, Outcome, Seed, WasmId, digest_checkpoint, digest_cmd,
    },
    repair::types::RepairApplyRequest,
    storage::Receipt,
    wire,
};
use bytes::Bytes;
use futures_util::FutureExt;
use std::{
    cell::RefCell,
    future::Future,
    panic::{AssertUnwindSafe, catch_unwind},
    rc::Rc,
};

/// Guest state is owned by Apply. Snapshots and outputs must own their bytes.
/// Step futures run on the owner thread and need not be Send.
pub trait Guest {
    fn init(&mut self) -> Result<()>;
    /// The CMD sequence is shared by the batch. Its first input has idx zero.
    fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> impl Future<Output = Result<Bytes>>;
    fn snapshot(&self) -> Result<Bytes>;
    /// Byte length of guest linear memory without copying it.
    fn memory_size(&self) -> Result<usize> {
        Ok(self.snapshot()?.len())
    }
    /// Hash the same bytes returned by snapshot. A live guest can hash them in place.
    fn memory_hash(&self) -> Result<Hash> {
        Ok(wire::hash(&self.snapshot()?))
    }
    /// Direct slice of guest linear memory for cooperative chunked hashing during repair.
    fn memory_bytes(&self) -> Option<&[u8]> {
        None
    }
    fn swap(&mut self, image: &[u8]) -> Result<()>;
}

pub struct WasmGuest {
    program: Program,
    reactor: Option<Reactor>,
}
impl WasmGuest {
    pub fn new(program: Program) -> Self {
        Self {
            program,
            reactor: None,
        }
    }
    fn reactor(&self) -> Result<&Reactor> {
        self.reactor
            .as_ref()
            .ok_or_else(|| illegal("guest is not initialized"))
    }
}
impl Guest for WasmGuest {
    fn init(&mut self) -> Result<()> {
        self.reactor = Some(self.program.instantiate(None).map_err(guest_error)?);
        Ok(())
    }
    async fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> Result<Bytes> {
        self.reactor
            .as_mut()
            .ok_or_else(|| illegal("guest is not initialized"))?
            .step(input, seq, idx)
            .map(Bytes::from)
            .map_err(guest_error)
    }
    fn snapshot(&self) -> Result<Bytes> {
        Ok(self.reactor()?.snapshot().memory.into())
    }
    fn memory_size(&self) -> Result<usize> {
        Ok(self.reactor()?.memory_size())
    }
    fn memory_hash(&self) -> Result<Hash> {
        Ok(self.reactor()?.memory_hash())
    }
    fn memory_bytes(&self) -> Option<&[u8]> {
        self.reactor.as_ref().map(Reactor::memory_bytes)
    }
    fn swap(&mut self, image: &[u8]) -> Result<()> {
        self.reactor
            .as_mut()
            .ok_or_else(|| illegal("guest is not initialized"))?
            .swap(image)
            .map_err(guest_error)
    }
}
fn guest_error(error: impl std::fmt::Display) -> Error {
    Error::new(Code::ApplyError, error.to_string())
}
fn illegal(message: &str) -> Error {
    Error::new(Code::MonsterIllegal, message)
}

#[derive(Clone)]
struct PinnedRam {
    run: String,
    seq: i64,
    image: Bytes,
    ram_hash: Hash,
}
struct Staging {
    run: String,
    seq: i64,
    checkpoint_digest: Digest,
    image: Vec<u8>,
    offset: usize,
}

pub struct Apply<G> {
    id: String,
    module_hash: Hash,
    guest: Option<G>,
    seed: Option<Seed>,
    past_hello: bool,
    ready: bool,
    tick_count: i64,
    run: Option<String>,
    seq: i64,
    snapshot: Rc<RefCell<Option<PinnedRam>>>,
    staging: Option<Staging>,
    stop: StopHandle,
    close_result: Option<Result<()>>,
    fatal_error: Option<Error>,
    diagnostics: Diagnostics,
}
impl Apply<WasmGuest> {
    pub fn wasm(id: impl Into<String>, wasm: &[u8]) -> Result<Self> {
        let program = Program::compile(wasm).map_err(guest_error)?;
        let hash = program.module_hash();
        Self::new(id, hash, WasmGuest::new(program))
    }
}
impl<G: Guest> Apply<G> {
    pub fn new(id: impl Into<String>, module_hash: Hash, guest: G) -> Result<Self> {
        crate::wire::validate_widths()?;
        let id = id.into();
        if id.is_empty() {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "id must be non-empty string",
            ));
        }
        Ok(Self {
            id,
            module_hash,
            guest: Some(guest),
            seed: None,
            past_hello: false,
            ready: false,
            tick_count: 0,
            run: None,
            seq: 0,
            snapshot: Rc::new(RefCell::new(None)),
            staging: None,
            stop: StopHandle::default(),
            close_result: None,
            fatal_error: None,
            diagnostics: Diagnostics::default(),
        })
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn is_open(&self) -> bool {
        self.ready && !self.stop.is_stopped()
    }
    pub fn is_stopped(&self) -> bool {
        self.stop.is_stopped()
    }
    pub fn stop_handle(&self) -> StopHandle {
        self.stop.clone()
    }
    pub fn diagnostics(&self) -> &Diagnostics {
        &self.diagnostics
    }
    pub fn fatal_error(&self) -> Option<&Error> {
        self.fatal_error.as_ref()
    }
    pub fn hello(&mut self, seed: Seed) -> Result<()> {
        match self.hello_inner(seed) {
            Ok(()) => Ok(()),
            Err(error) => self.fail(error),
        }
    }
    fn hello_inner(&mut self, seed: Seed) -> Result<()> {
        self.check_running()?;
        if seed == [0; 16] {
            return Err(Error::new(Code::RpcIllegal, "seed must be nonzero"));
        }
        if self.past_hello {
            return Err(illegal("Apply received hello after startup"));
        }
        self.seed = Some(seed);
        Ok(())
    }
    pub fn open(&mut self) -> Result<WasmId> {
        match self.open_inner() {
            Ok(value) => Ok(value),
            Err(error) => self.fail(error),
        }
    }
    fn open_inner(&mut self) -> Result<WasmId> {
        catch_unwind(AssertUnwindSafe(|| {
            self.check_running()?;
            if self.seed.is_none() {
                return Err(illegal("Apply has not received hello"));
            }
            self.past_hello = true;
            if self.ready {
                return Err(illegal("Apply is already open"));
            }
            let guest = self
                .guest
                .as_mut()
                .ok_or_else(|| illegal("Apply is closed"))?;
            guest.init()?;
            let ram_hash = guest.memory_hash()?;
            self.ready = true;
            Ok(WasmId {
                module_hash: self.module_hash,
                ram_hash,
            })
        }))
        .unwrap_or_else(|panic| Err(panic_error(panic).with_code(Code::ApplyError)))
    }
    fn check_running(&self) -> Result<()> {
        if self.stop.is_stopped() {
            Err(self
                .fatal_error
                .clone()
                .unwrap_or_else(|| Error::new(Code::NodeNotOpen, "Apply is stopped")))
        } else {
            Ok(())
        }
    }
    fn fail<T>(&mut self, error: Error) -> Result<T> {
        self.fail_with_reply(error, None, None)
    }
    fn fail_with_reply<T>(
        &mut self,
        error: Error,
        send: Option<&mut SendFrame>,
        reply: Option<LocalReply>,
    ) -> Result<T> {
        let first = !self.stop.is_stopped();
        if first {
            self.fatal_error = Some(error.clone());
        }
        let close_needed = self.close_result.is_none();
        if close_needed {
            self.close_resources();
        }
        // Send best-effort fatal ERR after closing resources and before local error
        // listeners run (a child owner may exit synchronously inside an error listener).
        if first
            && let Some(send) = send
            && let Some(reply) = reply
        {
            let _ = send_reply(send, reply);
        }
        if first {
            self.diagnostics.error(&error);
        }
        if close_needed {
            self.diagnostics.close();
        }
        Err(error)
    }
    pub async fn execute(&mut self, request: Execute) -> Result<ApplyCompletion> {
        match AssertUnwindSafe(self.execute_inner(&request))
            .catch_unwind()
            .await
        {
            Ok(Ok(result)) => Ok(result),
            Ok(Err(error)) => self.fail(error),
            Err(panic) => self.fail(panic_error(panic).with_code(Code::ApplyError)),
        }
    }
    async fn execute_inner(&mut self, request: &Execute) -> Result<ApplyCompletion> {
        self.check_running()?;
        request.validate()?;
        if !self.ready {
            return Err(illegal("Apply is not ready"));
        }
        if request.tick_count <= self.tick_count {
            return Err(illegal("Apply execution tickCount is not advancing"));
        }
        if request.seq <= self.seq {
            return Err(illegal("Apply sequence is not advancing"));
        }
        if self.run.as_ref().is_some_and(|run| run != &request.run) {
            return Err(illegal("Apply run differs"));
        }
        self.run = Some(request.run.clone());
        self.tick_count = request.tick_count;
        let guest = self
            .guest
            .as_mut()
            .ok_or_else(|| illegal("Apply is closed"))?;
        let mut outcomes = Vec::with_capacity(request.items.len());
        let seq = request.seq as u64;
        for (idx, item) in request.items.iter().enumerate() {
            if self.stop.is_stopped() {
                return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
            }
            let idx = u32::try_from(idx).map_err(|_| illegal("batch idx exceeds u32"))?;
            let value = guest
                .step(item, seq, idx)
                .await
                .map_err(|error| error.with_code(Code::ApplyError).context("(apply) "))?;
            if self.stop.is_stopped() {
                return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
            }
            outcomes.push(Outcome::Fulfilled(value));
        }
        const HASH_CHUNK_BYTES: usize = 4 * 1024 * 1024;
        let ram_hash = if self.snapshot.borrow().is_some() {
            tokio::task::yield_now().await;
            if self.stop.is_stopped() {
                return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
            }
            let guest = self
                .guest
                .as_ref()
                .ok_or_else(|| illegal("Apply is closed"))?;
            if let Some(mem) = guest.memory_bytes() {
                let mut hasher = xxhash_rust::xxh3::Xxh3::new();
                for (i, chunk) in mem.chunks(HASH_CHUNK_BYTES).enumerate() {
                    if i > 0 {
                        tokio::task::yield_now().await;
                        if self.stop.is_stopped() {
                            return Err(Error::new(Code::NodeNotOpen, "Apply is stopped"));
                        }
                    }
                    hasher.update(chunk);
                }
                hasher.digest128().to_be_bytes()
            } else {
                guest
                    .memory_hash()
                    .map_err(|error| error.with_code(Code::ApplyError).context("(apply) "))?
            }
        } else {
            guest
                .memory_hash()
                .map_err(|error| error.with_code(Code::ApplyError).context("(apply) "))?
        };
        let receipt = Receipt {
            seq: request.seq,
            entry_hash: request.entry_hash,
            local_digest: digest_cmd(
                &request.run,
                request.seq,
                &self.module_hash,
                &ram_hash,
                &outcomes,
            )?,
        };
        self.seq = request.seq;
        Ok(ApplyCompletion {
            cid: request.cid,
            tick_count: request.tick_count,
            receipt,
            outcomes,
            ram_hash,
        })
    }
    pub fn repair(&mut self, request: RepairApplyRequest) -> Result<LocalReply> {
        match self.repair_run(request) {
            Ok(reply) => Ok(reply),
            Err(error) => self.fail(error),
        }
    }
    fn repair_run(&mut self, request: RepairApplyRequest) -> Result<LocalReply> {
        catch_unwind(AssertUnwindSafe(|| self.repair_inner(request)))
            .unwrap_or_else(|panic| Err(panic_error(panic).with_code(Code::ApplyError)))
    }
    fn repair_inner(&mut self, request: RepairApplyRequest) -> Result<LocalReply> {
        self.check_running()?;
        request.validate()?;
        if !self.ready {
            return Err(illegal("Apply is not ready"));
        }
        if matches!(
            request,
            RepairApplyRequest::RepairRamRead { .. } | RepairApplyRequest::RepairRamRelease { .. }
        ) {
            return frozen_request(&self.snapshot, request);
        }
        let mut reply = LocalReply::ack(request.cid());
        match request {
            RepairApplyRequest::RepairRamPin { run, seq, .. } => {
                if self.run.as_ref().is_some_and(|r| r != &run) {
                    return Err(illegal("RAM checkpoint run differs"));
                }
                self.run = Some(run.clone());
                let mut snapshot = self.snapshot.borrow_mut();
                if !snapshot
                    .as_ref()
                    .is_some_and(|s| s.run == run && s.seq == seq)
                {
                    if seq < self.seq {
                        return Err(illegal("RAM checkpoint is outside current execution"));
                    }
                    let image = self.guest.as_ref().unwrap().snapshot()?;
                    let ram_hash = wire::hash(&image);
                    *snapshot = Some(PinnedRam {
                        run: run.clone(),
                        seq,
                        image,
                        ram_hash,
                    });
                }
                let snapshot = snapshot.as_ref().unwrap();
                if let LocalReply::Ack {
                    run: r,
                    seq: s,
                    module_hash,
                    ram_hash,
                    size,
                    ..
                } = &mut reply
                {
                    *r = Some(run);
                    *s = Some(seq);
                    *module_hash = Some(self.module_hash);
                    *ram_hash = Some(snapshot.ram_hash);
                    *size = Some(snapshot.image.len());
                }
            }
            RepairApplyRequest::RepairRamStage {
                run,
                seq,
                checkpoint_digest,
                size,
                offset,
                data,
                ..
            } => {
                let guest_size = self
                    .guest
                    .as_ref()
                    .ok_or_else(|| illegal("guest is not initialized"))?
                    .memory_size()?;
                if size != guest_size {
                    return Err(illegal("RAM transfer size differs from guest memory size"));
                }
                if offset == 0 {
                    self.staging = None;
                }
                let staging = self.staging.get_or_insert_with(|| Staging {
                    run: run.clone(),
                    seq,
                    checkpoint_digest,
                    image: vec![0; size],
                    offset: 0,
                });
                if staging.run != run
                    || staging.seq != seq
                    || staging.checkpoint_digest != checkpoint_digest
                    || staging.image.len() != size
                    || staging.offset != offset
                    || data.len() > size - staging.offset
                {
                    return Err(illegal("RAM transfer does not continue the staged image"));
                }
                staging.image[offset..offset + data.len()].copy_from_slice(&data);
                staging.offset += data.len();
                if let LocalReply::Ack {
                    run: r,
                    seq: s,
                    offset: o,
                    ..
                } = &mut reply
                {
                    *r = Some(run);
                    *s = Some(seq);
                    *o = Some(offset);
                }
            }
            RepairApplyRequest::RepairRamInstall {
                run,
                seq,
                checkpoint_digest,
                ..
            } => {
                if self.seq != 0 || self.run.as_ref().is_some_and(|r| r != &run) {
                    return Err(illegal(
                        "RAM installation requires a fresh instance for the run",
                    ));
                }
                let staging = self
                    .staging
                    .as_ref()
                    .filter(|s| {
                        s.run == run
                            && s.seq == seq
                            && s.offset == s.image.len()
                            && s.checkpoint_digest == checkpoint_digest
                    })
                    .ok_or_else(|| {
                        illegal("RAM installation requires its complete staged image")
                    })?;
                let guest = self.guest.as_mut().unwrap();
                guest.swap(&staging.image)?;
                let installed = guest.memory_hash()?;
                if digest_checkpoint(&run, seq, &self.module_hash, &installed)? != checkpoint_digest
                {
                    return Err(Error::new(
                        Code::RepairFailed,
                        "installed checkpoint digest differs",
                    ));
                }
                self.run = Some(run.clone());
                self.seq = seq;
                self.staging = None;
                if let LocalReply::Ack {
                    run: r,
                    seq: s,
                    module_hash: m,
                    ram_hash: h,
                    ..
                } = &mut reply
                {
                    *r = Some(run);
                    *s = Some(seq);
                    *m = Some(self.module_hash);
                    *h = Some(installed);
                }
            }
            _ => unreachable!(),
        }
        Ok(reply)
    }
    fn close_resources(&mut self) {
        self.stop.stop();
        self.ready = false;
        self.snapshot.borrow_mut().take();
        self.staging = None;
        self.guest = None;
        self.close_result = Some(Ok(()));
    }
    pub fn close(&mut self) -> Result<()> {
        if let Some(result) = &self.close_result {
            return result.clone();
        }
        self.close_resources();
        self.diagnostics.close();
        Ok(())
    }
    pub async fn run(
        mut self,
        mut received: tokio::sync::mpsc::Receiver<Received>,
        mut send: SendFrame,
    ) -> Result<()> {
        let owner_stop = self.stop.clone();
        loop {
            if self.is_stopped() {
                break;
            }
            let incoming = tokio::select! {
                biased;
                _ = owner_stop.stopped() => None,
                message = received.recv() => message,
            };
            let Some(incoming) = incoming else { break };
            if incoming.from != "gate" {
                let warning = Error::new(
                    Code::RpcIllegal,
                    format!("Apply sender {} is illegal, expected gate", incoming.from),
                );
                emit_warning(
                    &self.stop,
                    &self.diagnostics,
                    &mut self.fatal_error,
                    &warning,
                );
                if self.is_stopped() {
                    let _ = self.close();
                    break;
                }
                continue;
            }
            let request = match parse_request(&incoming.frame) {
                (_, Ok(request)) => request,
                (correlation, Err(error)) => {
                    let reply = correlation
                        .map(|(cid, tick_count)| error_reply(cid, tick_count, error.clone()));
                    let _ = self.fail_with_reply::<()>(error, Some(&mut send), reply);
                    break;
                }
            };
            match request {
                Request::Startup(request) => {
                    let cid = request.cid();
                    let result = match request {
                        StartupRequest::Hello { seed, .. } => {
                            self.hello_inner(seed).map(|()| LocalReply::ack(cid))
                        }
                        StartupRequest::Open { .. } => self.open_inner().map(|id| {
                            let mut reply = LocalReply::ack(cid);
                            if let LocalReply::Ack {
                                module_hash,
                                ram_hash,
                                ..
                            } = &mut reply
                            {
                                *module_hash = Some(id.module_hash);
                                *ram_hash = Some(id.ram_hash);
                            }
                            reply
                        }),
                        StartupRequest::Close { .. } => self.close().map(|()| LocalReply::ack(cid)),
                    };
                    match result {
                        Ok(reply) => {
                            if let Err(error) = send_reply(&mut send, reply) {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) => {
                            let reply = error_reply(cid, None, error.clone());
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                    }
                }
                Request::Repair(request) => {
                    let cid = request.cid();
                    match self.repair_run(request) {
                        Ok(reply) => {
                            if let Err(error) = send_reply(&mut send, reply) {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) => {
                            let reply = error_reply(cid, None, error.clone());
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                    }
                }
                Request::Execute(request) => {
                    let cid = request.cid;
                    let tick_count = request.tick_count;
                    let stop = self.stop.clone();
                    let diagnostics = self.diagnostics.clone();
                    let snapshot = self.snapshot.clone();
                    let mut closes = Vec::new();
                    let mut control_failure = None;
                    let mut channel_closed = false;
                    let result = {
                        // Attempt the execution-error reply before invoking fatal listeners.
                        let execution = AssertUnwindSafe(self.execute_inner(&request))
                            .catch_unwind()
                            .map(|result| {
                                result.unwrap_or_else(|panic| {
                                    Err(panic_error(panic).with_code(Code::ApplyError))
                                })
                            });
                        tokio::pin!(execution);
                        loop {
                            tokio::select! {
                                biased;
                                incoming=received.recv(),if !channel_closed=>{
                                    let Some(incoming)=incoming else {channel_closed=true;stop.stop();continue;};
                                    if incoming.from!="gate" {
                                        if !stop.is_stopped(){emit_warning(&stop,&diagnostics,&mut control_failure,&Error::new(Code::RpcIllegal,"Apply sender must be gate"));}continue;
                                    }
                                    let (correlation, parsed) = parse_request(&incoming.frame);
                                    let result=match parsed {
                                        Ok(Request::Startup(StartupRequest::Close{cid}))=>{stop.stop();closes.push(cid);Ok(())},
                                        Ok(_) if stop.is_stopped()=>Ok(()),
                                        Ok(Request::Repair(request))=>{
                                            let cid=request.cid();
                                            match frozen_request(&snapshot,request) {
                                                Ok(reply)=>send_reply(&mut send,reply),
                                                Err(error)=>{let _=send_reply(&mut send,error_reply(cid,None,error.clone()));Err(error)},
                                            }
                                        },
                                        Ok(request)=>{
                                            let (cid,tick)=request.correlation();let error=illegal("Apply is already executing");
                                            let _=send_reply(&mut send,error_reply(cid,tick,error.clone()));Err(error)
                                        },
                                        Err(error)=>{
                                            if let Some((cid,tick))=correlation {
                                                let _=send_reply(&mut send,error_reply(cid,tick,error.clone()));
                                            }
                                            Err(error)
                                        },
                                    };
                                    if let Err(error)=result {control_fatal(&stop,&diagnostics,&mut control_failure,error);}
                                },
                                result=&mut execution=>break result,
                            }
                        }
                    };
                    if let Some(error) = control_failure {
                        self.fatal_error.get_or_insert(error);
                    }
                    match result {
                        Ok(completion) if !self.is_stopped() => {
                            if let Err(error) =
                                send_reply(&mut send, LocalReply::completion(completion))
                            {
                                let _ = self.fail::<()>(error);
                            }
                        }
                        Err(error) if !self.is_stopped() => {
                            let reply = error_reply(cid, Some(tick_count), error.clone());
                            let _ = self.fail_with_reply::<()>(error, Some(&mut send), Some(reply));
                        }
                        _ => (),
                    }
                    if self.is_stopped() {
                        let _ = self.close();
                        for cid in closes {
                            let _ = send_reply(&mut send, LocalReply::ack(cid));
                        }
                    }
                }
            }
            if self.is_stopped() {
                break;
            }
        }
        let close = self.close();
        self.fatal_error.map_or(close, Err)
    }
}
fn frozen_request(
    snapshot: &Rc<RefCell<Option<PinnedRam>>>,
    request: RepairApplyRequest,
) -> Result<LocalReply> {
    request.validate()?;
    let mut reply = LocalReply::ack(request.cid());
    match request {
        RepairApplyRequest::RepairRamRead {
            run,
            seq,
            offset,
            length,
            ..
        } => {
            let pinned = snapshot.borrow();
            let pinned = pinned
                .as_ref()
                .filter(|s| s.run == run && s.seq == seq)
                .ok_or_else(|| illegal("RAM checkpoint is unavailable"))?;
            if offset > pinned.image.len() || length > pinned.image.len() - offset {
                return Err(illegal("RAM checkpoint range is outside image"));
            }
            if let LocalReply::Ack {
                run: r,
                seq: s,
                offset: o,
                data,
                ..
            } = &mut reply
            {
                *r = Some(run);
                *s = Some(seq);
                *o = Some(offset);
                *data = Some(pinned.image.slice(offset..offset + length));
            }
        }
        RepairApplyRequest::RepairRamRelease { run, seq, .. } => {
            let mut pinned = snapshot.borrow_mut();
            if pinned
                .as_ref()
                .is_some_and(|s| s.run == run && s.seq == seq)
            {
                *pinned = None;
            }
        }
        _ => return Err(illegal("Apply is already executing")),
    }
    Ok(reply)
}
enum Request {
    Startup(StartupRequest),
    Execute(Execute),
    Repair(RepairApplyRequest),
}
impl Request {
    fn correlation(&self) -> (u64, Option<i64>) {
        match self {
            Self::Startup(r) => (r.cid(), None),
            Self::Repair(r) => (r.cid(), None),
            Self::Execute(r) => (r.cid, Some(r.tick_count)),
        }
    }
}
fn parse_request(frame: &[u8]) -> (Option<(u64, Option<i64>)>, Result<Request>) {
    let mut value: Value = match wire::decode_frame(frame) {
        Ok(value) => value,
        Err(error) => return (None, Err(error)),
    };
    if local::field(&value, "to").and_then(Value::as_str) == Some("apply") {
        value = match local::field(&value, "message").cloned() {
            Some(message) => message,
            None => {
                return (
                    None,
                    Err(Error::new(Code::RpcIllegal, "Apply envelope is illegal")),
                );
            }
        };
    }
    let correlation = local::field(&value, "cid")
        .and_then(Value::as_u64)
        .filter(|cid| *cid >= 1)
        .map(|cid| {
            let tick = local::field(&value, "tickCount").and_then(Value::as_i64);
            (cid, tick)
        });
    let parsed = (|| -> Result<Request> {
        let kind = local::kind(&value)?;
        if kind == "execute" {
            let execute: Execute = local::decode_value(value)?;
            execute.validate()?;
            return Ok(Request::Execute(execute));
        }
        if kind.starts_with("repair_") {
            let request: RepairApplyRequest = local::decode_value(value)?;
            request.validate()?;
            return Ok(Request::Repair(request));
        }
        let request: StartupRequest = local::decode_value(value)?;
        request.validate()?;
        Ok(Request::Startup(request))
    })();
    (correlation, parsed)
}
fn error_reply(cid: u64, tick_count: Option<i64>, error: Error) -> LocalReply {
    LocalReply::Err {
        cid,
        tick_count,
        error: error.without_stack(),
    }
}
fn send_reply(send: &mut SendFrame, reply: impl serde::Serialize) -> Result<()> {
    match catch_unwind(AssertUnwindSafe(|| {
        wire::encode_frame(&reply).and_then(|frame| send("gate", frame))
    })) {
        Ok(Ok(())) => Ok(()),
        Ok(Err(error)) => Err(error.with_code(Code::SendError).context("Apply send ")),
        Err(panic) => Err(panic_error(panic).with_code(Code::SendError)),
    }
}
fn emit_warning(
    stop: &StopHandle,
    diagnostics: &Diagnostics,
    failure: &mut Option<Error>,
    warning: &Error,
) {
    diagnostics.warn(warning, |error| {
        if stop.is_stopped() {
            diagnostics.error(&error);
        } else {
            control_fatal(stop, diagnostics, failure, error);
        }
    });
}
fn control_fatal(
    stop: &StopHandle,
    diagnostics: &Diagnostics,
    failure: &mut Option<Error>,
    error: Error,
) {
    if stop.is_stopped() {
        return;
    }
    stop.stop();
    *failure = Some(error.clone());
    diagnostics.error(&error);
}
use wasmtime::{
    Config, Engine, Error as WasmError, Instance, Memory, Module, Result as WasmResult, Store,
    TypedFunc,
};
use xxhash_rust::xxh3::xxh3_128;

/// The exact Wasm artifact shared by the replicas.
#[derive(Clone)]
pub struct Program {
    module: Module,
    hash: [u8; 16],
}

/// A copy of all guest RAM at a step boundary, bound to the module that produced it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Snapshot {
    pub module_hash: [u8; 16],
    pub memory: Vec<u8>,
}

pub struct Reactor {
    store: Store<()>,
    memory: Memory,
    input_buffer: TypedFunc<u32, u32>,
    output_buffer: TypedFunc<(), u32>,
    step: TypedFunc<(u32, u32, u64, u32), u32>,
    module_hash: [u8; 16],
}

impl Program {
    pub fn compile(wasm: &[u8]) -> WasmResult<Self> {
        let mut config = Config::new();
        config
            .wasm_multi_memory(false)
            .wasm_relaxed_simd(false)
            .cranelift_nan_canonicalization(true);
        let engine = Engine::new(&config)?;
        Ok(Self {
            module: Module::from_binary(&engine, wasm)?,
            hash: xxh3_128(wasm).to_be_bytes(),
        })
    }

    /// Initialize a fresh instance, then optionally install a donor's image.
    pub fn instantiate(&self, snapshot: Option<&Snapshot>) -> WasmResult<Reactor> {
        if let Some(image) = snapshot
            && image.module_hash != self.hash
        {
            return Err(WasmError::msg(
                "snapshot belongs to a different Wasm module",
            ));
        }
        let mut store = Store::new(self.module.engine(), ());
        let instance = Instance::new(&mut store, &self.module, &[])?;
        let memory = instance
            .get_memory(&mut store, "memory")
            .ok_or_else(|| WasmError::msg("reactor must export memory"))?;
        let ty = memory.ty(&store);
        if ty.maximum() != Some(ty.minimum()) {
            return Err(WasmError::msg("reactor memory must have a fixed size"));
        }
        let input_buffer = instance.get_typed_func(&mut store, "input_buffer")?;
        let output_buffer = instance.get_typed_func(&mut store, "output_buffer")?;
        let step = instance.get_typed_func(&mut store, "step")?;
        instance
            .get_typed_func::<(), ()>(&mut store, "_initialize")?
            .call(&mut store, ())?;
        if let Some(image) = snapshot {
            if image.memory.len() != memory.data_size(&store) {
                return Err(WasmError::msg(
                    "snapshot length differs from reactor memory size",
                ));
            }
            memory.write(&mut store, 0, &image.memory)?;
        }
        Ok(Reactor {
            store,
            memory,
            input_buffer,
            output_buffer,
            step,
            module_hash: self.hash,
        })
    }
}

impl Reactor {
    /// Apply one input. Discard the instance if the guest traps mid-step.
    pub fn step(&mut self, input: &[u8], seq: u64, idx: u32) -> WasmResult<Vec<u8>> {
        let len = u32::try_from(input.len())?;
        let ptr = self.input_buffer.call(&mut self.store, len)?;
        if ptr == 0 {
            return Err(WasmError::msg("input exceeds guest input capacity"));
        }
        self.memory.write(&mut self.store, ptr as usize, input)?;
        let output_len = self.step.call(&mut self.store, (ptr, len, seq, idx))? as usize;
        let output_ptr = self.output_buffer.call(&mut self.store, ())? as usize;
        let output = self
            .memory
            .data(&self.store)
            .get(output_ptr..)
            .and_then(|bytes| bytes.get(..output_len))
            .ok_or_else(|| WasmError::msg("guest output is outside memory"))?;
        Ok(output.to_vec())
    }

    /// Hash the entire current linear memory directly, without copying it.
    pub fn memory_hash(&self) -> [u8; 16] {
        xxh3_128(self.memory.data(&self.store)).to_be_bytes()
    }

    pub fn memory_bytes(&self) -> &[u8] {
        self.memory.data(&self.store)
    }

    pub fn memory_size(&self) -> usize {
        self.memory.data_size(&self.store)
    }

    pub fn snapshot(&self) -> Snapshot {
        Snapshot {
            module_hash: self.module_hash,
            memory: self.memory.data(&self.store).to_vec(),
        }
    }
}

impl Program {
    pub fn module_hash(&self) -> [u8; 16] {
        self.hash
    }
}
impl Reactor {
    pub fn swap(&mut self, image: &[u8]) -> WasmResult<()> {
        if image.len() != self.memory.data_size(&self.store) {
            return Err(WasmError::msg(
                "snapshot length differs from reactor memory size",
            ));
        }
        self.memory.write(&mut self.store, 0, image)?;
        Ok(())
    }
}
