//! One of the two independent protocol owners. No output escapes an uncommitted input.
use crate::{
    Value,
    diagnostics::{Diagnostics, StopHandle, panic_error},
    engine::{self, Context, Engine, Task},
    error::{Code, Error, Result},
    executor::Executor,
    local::{self, Input, LocalReply, OrderedInput, Received, SendFrame, StartupRequest},
    protocol,
    repair::{db1::RepairDb1, engine::RepairTask, types::RepairInstall},
    rpc::{Diagnostic, GateNotice, Output, OutputMessage},
    startup::{Startup, StartupAction},
    storage::{ProcRole, ProtocolStore},
    wire,
};
use bytes::Bytes;
use std::{
    panic::{AssertUnwindSafe, catch_unwind},
    time::Duration,
};

#[derive(Clone, Debug)]
pub struct Options {
    pub protocol: engine::Options,
    pub local_timeout: Duration,
}
impl Default for Options {
    fn default() -> Self {
        Self {
            protocol: engine::Options::default(),
            local_timeout: Duration::from_millis(500),
        }
    }
}

pub struct Proc {
    pub role: ProcRole,
    pub id: String,
    pub nodes: Vec<String>,
    pub tick_count: i64,
    pub store: ProtocolStore,
    pub diagnostics: Diagnostics,
    pub options: Options,
    max_time_step: u64,
    mono: crate::clock::MonoClock,
    mono_origin: Option<i128>,
    last_mono_ns: Option<u64>,
    mono_tol_ns: i128,
    local_send: SendFrame,
    startup: Option<Startup>,
    engine: Option<Engine>,
    executor: Executor<Task>,
    watchdog: Option<tokio::time::Instant>,
    stop: StopHandle,
    stopped: bool,
    fenced: bool,
    close_error: Option<Error>,
    fatal_error: Option<Error>,
    repair1: RepairDb1,
}

struct InputContext<'a> {
    engine: &'a mut Engine,
    store: &'a mut ProtocolStore,
    repair1: &'a mut RepairDb1,
    outputs: &'a mut Vec<Output>,
    diagnostics: &'a mut Vec<Diagnostic>,
    tick_count: i64,
    mono_ns: u64,
}

impl Proc {
    pub fn new(
        role: ProcRole,
        id: impl Into<String>,
        nodes: Vec<String>,
        local_send: SendFrame,
        options: Options,
    ) -> Result<Self> {
        Self::with_mono(
            role,
            id,
            nodes,
            local_send,
            options,
            crate::clock::default_mono_clock(),
        )
    }

    pub fn with_mono(
        role: ProcRole,
        id: impl Into<String>,
        nodes: Vec<String>,
        local_send: SendFrame,
        options: Options,
        mono: crate::clock::MonoClock,
    ) -> Result<Self> {
        crate::wire::validate_widths()?;
        let id = id.into();
        let (nodes, _) = protocol::membership(&id, nodes, options.protocol.quorum)?;
        options.protocol.validate()?;
        let local_ms = engine::duration_ms(
            options.local_timeout,
            1,
            "localTimeout must be positive milliseconds",
        )?;
        let store = ProtocolStore::new();
        let repair1 = RepairDb1::new();
        let startup = Startup::new(&options.protocol);
        let max_time_step = options
            .protocol
            .election_timeout_ms()
            .saturating_mul(10)
            .max(local_ms.saturating_mul(2));
        let mono_tol_ns = i128::from(local_ms.max(100)).saturating_mul(1_000_000);
        Ok(Self {
            role,
            id,
            nodes,
            tick_count: 0,
            store,
            diagnostics: Diagnostics::default(),
            options,
            max_time_step,
            mono,
            mono_origin: None,
            last_mono_ns: None,
            mono_tol_ns,
            local_send,
            startup: Some(startup),
            engine: None,
            executor: Executor::new(),
            watchdog: None,
            stop: StopHandle::default(),
            stopped: false,
            fenced: false,
            close_error: None,
            fatal_error: None,
            repair1,
        })
    }

    pub fn is_open(&self) -> bool {
        self.startup.is_none() && !self.is_stopped()
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped || self.stop.is_stopped()
    }
    pub fn stop_handle(&self) -> StopHandle {
        self.stop.clone()
    }
    pub fn fatal_error(&self) -> Option<&Error> {
        self.fatal_error.as_ref()
    }
    pub fn watchdog_deadline(&self) -> Option<tokio::time::Instant> {
        self.watchdog
    }

    pub fn close(&mut self) -> Result<()> {
        self.close_with(None)
    }

    fn close_with(&mut self, error: Option<Error>) -> Result<()> {
        if self.stopped {
            return self.close_error.clone().map_or(Ok(()), Err);
        }
        self.stopped = true;
        self.stop.stop();
        self.watchdog = None;
        if let Some(engine) = &mut self.engine {
            engine.stop();
        }
        self.executor.clear();
        self.repair1.close();
        let store_error = self.store.close().err();
        if self.close_error.is_none() {
            self.close_error = store_error;
        }
        if let Some(error) = error {
            self.diagnostics.error(&error);
        }
        if let Some(error) = &self.close_error {
            self.diagnostics.error(error);
            return Err(error.clone());
        }
        self.diagnostics.close();
        Ok(())
    }

    fn fatal(&mut self, error: Error) {
        if self.stopped {
            return;
        }
        self.fatal_error = Some(error.clone());
        let _ = self.close_with(Some(error));
    }

    fn warn(&mut self, error: Error) {
        let diagnostics = self.diagnostics.clone();
        diagnostics.warn(&error, |failure| {
            if self.stopped {
                self.diagnostics.error(&failure);
            } else {
                self.fatal(failure);
            }
        });
        if self.stop.is_stopped() && !self.stopped {
            let _ = self.close();
        }
    }

    fn send_reply(&mut self, reply: LocalReply) {
        let sent = wire::encode_frame(&reply).and_then(|frame| (self.local_send)("gate", frame));
        if let Err(mut error) = sent {
            error.code = Some(Code::SendError);
            error.message = format!("Proc send {}", error.message);
            self.fatal(error);
        }
    }

    fn send_best_effort(&mut self, reply: LocalReply) {
        let _ = wire::encode_frame(&reply).and_then(|frame| (self.local_send)("gate", frame));
    }

    fn startup_request(&mut self, request: StartupRequest) -> Result<()> {
        if request.cid() < 1 {
            return Err(Error::new(Code::RpcIllegal, "Proc request cid is illegal"));
        }
        if matches!(request, StartupRequest::Close { .. }) {
            let cid = request.cid();
            let reply = match self.close() {
                Ok(()) => LocalReply::ack(cid),
                Err(error) => LocalReply::Err {
                    cid,
                    error,
                    tick_count: None,
                },
            };
            self.send_reply(reply);
            return Ok(());
        }
        if self.stopped {
            return Ok(());
        }
        if self.stop.is_stopped() {
            self.close()?;
            return Ok(());
        }
        if self.fenced {
            return Ok(());
        }
        let startup = self
            .startup
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc startup is complete"))?;
        let action = startup.receive(&request, &mut self.store)?;
        let mut reply = LocalReply::ack(request.cid());
        match action {
            StartupAction::Ack => (),
            StartupAction::Hello {
                append_timeout,
                clock_sync_interval,
                repair,
            } => {
                if let LocalReply::Ack {
                    append_timeout: timeout,
                    clock_sync_interval: sync_interval,
                    repair: settings,
                    ..
                } = &mut reply
                {
                    *timeout = Some(append_timeout);
                    *sync_interval = Some(clock_sync_interval);
                    *settings = Some(repair);
                }
            }
        }
        self.send_reply(reply);
        Ok(())
    }

    fn prepare_input(&self, input: &OrderedInput) -> Result<(Task, Option<Error>)> {
        input.validate()?;
        let task = match &input.input {
            Input::Start { frame } => {
                let wasm_id = local::decode_start_frame(frame)?;
                Task::Start {
                    module_hash: wasm_id.module_hash,
                    ram_hash: wasm_id.ram_hash,
                }
            }
            Input::Tick => Task::Tick,
            Input::Sample { data } => Task::Sample { data: data.clone() },
            Input::Append { client_id, items } => Task::Submit {
                client_id: *client_id,
                items: items.clone(),
            },
            Input::Drain { client_id } => Task::Drain {
                client_id: *client_id,
            },
            Input::ApplyResult { frame } => {
                // Gate accepted this checksum already. A failure here is local and terminal.
                let payload = wire::verify_frame(frame)?;
                let reply: LocalReply = wire::decode_payload(payload)
                    .map_err(|error| error.with_code(Code::RpcIllegal))?;
                match reply {
                    LocalReply::Ack {
                        cid,
                        tick_count,
                        receipt,
                        outcomes,
                        ram_hash,
                        ..
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply_result reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply_result reply is illegal",
                            ));
                        }
                        Task::Apply(protocol::ApplyCompletion {
                            cid,
                            tick_count,
                            receipt: receipt.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply receipt missing")
                            })?,
                            outcomes: outcomes.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply outcomes missing")
                            })?,
                            ram_hash: ram_hash.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply RAM hash missing")
                            })?,
                        })
                    }
                    LocalReply::Err {
                        cid,
                        tick_count,
                        error,
                    } => {
                        let tick_count = tick_count.filter(|t| *t >= 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc apply_result reply is illegal")
                        })?;
                        if cid < 1 {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "Proc apply_result reply is illegal",
                            ));
                        }
                        Task::ApplyError {
                            cid,
                            tick_count,
                            error,
                        }
                    }
                }
            }
            Input::Repair(input) => Task::Repair(RepairTask::Input(Box::new(input.decode()?))),
            Input::ClusterMessage { frame } => {
                // Gate accepted this checksum already. A failure here is local and terminal.
                let payload = wire::verify_frame(frame)?;
                let parsed = (|| -> Result<Task> {
                    let envelope = crate::peer::Incoming::parse(frame.slice_ref(payload))?;
                    if envelope.from == self.id || !self.nodes.contains(&envelope.from) {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "Proc cluster sender is illegal",
                        ));
                    }
                    if envelope.to != self.id {
                        return Err(Error::new(
                            Code::RpcIllegal,
                            "Proc cluster destination is illegal",
                        ));
                    }
                    Ok(Task::Peer(Box::new(envelope)))
                })();
                match parsed {
                    Ok(task) => task,
                    Err(error) => return Ok((Task::Tick, Some(error.context("cluster frame: ")))),
                }
            }
        };
        Ok((task, None))
    }

    fn input(&mut self, input: OrderedInput) -> Result<()> {
        let (task, warning) = self.prepare_input(&input)?;
        if self
            .startup
            .as_ref()
            .is_some_and(|startup| !startup.is_opened())
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc startup step is illegal",
            ));
        }
        let starting = matches!(input.input, Input::Start { .. });
        if self.startup.is_some() && !starting {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc runtime has not started",
            ));
        }
        if self.startup.is_none() && starting {
            return Err(Error::new(Code::MonsterIllegal, "Proc startup is complete"));
        }
        if self.tick_count.checked_add(1) != Some(input.tick_count)
            || input.timems < self.executor.timems()
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc input order is illegal",
            ));
        }
        if self.tick_count >= 1 && input.timems - self.executor.timems() > self.max_time_step {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc clock step exceeded bound",
            ));
        }
        if let Some(last_mono) = self.last_mono_ns
            && input.mono_ns < last_mono
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Proc monotonic clock regressed",
            ));
        }
        let local_mono = i128::from((self.mono)());
        let gate_mono = i128::from(input.mono_ns);
        match self.mono_origin {
            None => self.mono_origin = Some(local_mono - gate_mono),
            Some(origin) => {
                let local_elapsed = local_mono - origin;
                if (local_elapsed - gate_mono).abs() > self.mono_tol_ns {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "Gate monotonic clock diverged from Proc clock",
                    ));
                }
            }
        }
        self.last_mono_ns = Some(input.mono_ns);
        if starting {
            let startup = self.startup.as_ref().unwrap();
            self.engine = Some(Engine::new(
                self.id.clone(),
                self.nodes.clone(),
                startup.seed()?,
                self.options.protocol.clone(),
                &self.store,
            )?);
        }
        self.tick_count = input.tick_count;
        self.store
            .db()?
            .prepare_cached("BEGIN IMMEDIATE")?
            .execute([])?;
        let mut outputs = Vec::new();
        let mut diagnostics = Vec::new();
        if let Some(warning) = warning {
            diagnostics.push(Diagnostic::Warn(warning));
        }
        let engine = self
            .engine
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc engine is missing"))?;
        let mut context = InputContext {
            engine,
            store: &mut self.store,
            repair1: &mut self.repair1,
            outputs: &mut outputs,
            diagnostics: &mut diagnostics,
            tick_count: input.tick_count,
            mono_ns: input.mono_ns,
        };
        self.executor.run(
            input.timems,
            task,
            &mut context,
            |context, executor, task| {
                context.engine.dispatch(
                    task,
                    &mut Context {
                        store: context.store,
                        repair1: context.repair1,
                        executor,
                        outputs: context.outputs,
                        diagnostics: context.diagnostics,
                        tick_count: context.tick_count,
                        mono_ns: context.mono_ns,
                    },
                )
            },
            |context, executor| {
                context.engine.change(&mut Context {
                    store: context.store,
                    repair1: context.repair1,
                    executor,
                    outputs: context.outputs,
                    diagnostics: context.diagnostics,
                    tick_count: context.tick_count,
                    mono_ns: context.mono_ns,
                })
            },
        )?;
        // Capture and encode while the transaction still belongs to this input.
        // Encoding failure must roll it back, just like a processing failure.
        let fatal_error = self.engine.as_ref().and_then(Engine::fatal_error).cloned();
        let repair_code = fatal_error.as_ref().and_then(|error| error.code);
        if let Some(code) = repair_code {
            outputs.push(Output {
                to: "gate".into(),
                message: OutputMessage::Notice(GateNotice::Fence { code }),
            });
        }
        let committed_outputs = outputs
            .into_iter()
            .map(|output| {
                let payload = match output.message {
                    OutputMessage::Cluster(message) => crate::peer::encode(&output.to, message)?,
                    OutputMessage::Sample(envelope) => {
                        crate::peer::encode_gate_peer(&envelope)?.to_vec()
                    }
                    _ => wire::encode_payload(&output)?,
                };
                Ok(match self.role {
                    ProcRole::A => payload.into(),
                    ProcRole::B => wire::checksum(&payload),
                })
            })
            .collect::<Result<Vec<_>>>()?;
        self.store.db()?.prepare_cached("COMMIT")?.execute([])?;
        self.engine
            .as_mut()
            .unwrap()
            .after_commit(&mut self.store, &mut self.repair1)?;
        if let Some(error) = fatal_error {
            if repair_code.is_none() {
                self.send_best_effort(LocalReply::Err {
                    cid: input.cid,
                    tick_count: None,
                    error: error.clone().without_stack(),
                });
                self.fatal(error);
                return Ok(());
            }
            // Remain alive for Gate's two-Proc agreement and Supervisor cleanup.
            self.fenced = true;
            self.engine.as_mut().unwrap().stop();
            self.repair1.close();
            self.executor.clear();
            diagnostics.push(Diagnostic::Error(error));
        }
        if starting {
            self.startup = None;
        }
        self.watchdog = Some(tokio::time::Instant::now() + self.options.local_timeout);
        let mut reply = LocalReply::ack(input.cid);
        if let LocalReply::Ack {
            tick_count,
            outputs,
            ..
        } = &mut reply
        {
            *tick_count = Some(input.tick_count);
            *outputs = Some(committed_outputs);
        }
        self.send_reply(reply);
        // Local diagnostics can call user code only after committing and attempting ACK.
        for diagnostic in diagnostics {
            match diagnostic {
                Diagnostic::Warn(error) => self.warn(error),
                Diagnostic::Error(error) => self.diagnostics.error(&error),
            }
            if self.stop.is_stopped() && !self.stopped {
                let _ = self.close();
            }
        }
        Ok(())
    }

    pub fn on_receive(&mut self, frame: Bytes, from: &str) {
        if from != "gate" {
            if !self.is_stopped() {
                self.warn(Error::new(
                    Code::RpcIllegal,
                    format!("Proc sender {from} is illegal, expected gate"),
                ));
            }
            return;
        }
        let mut request_cid = None;
        let processed = catch_unwind(AssertUnwindSafe(|| -> Result<()> {
            let value: Value = wire::decode_frame(&frame)?;
            request_cid = local::field(&value, "cid")
                .and_then(Value::as_u64)
                .filter(|cid| *cid >= 1);
            let kind = local::kind(&value)?;
            if matches!(kind, "hello" | "open" | "close") {
                return self.startup_request(local::decode_value(value)?);
            }
            if self.stopped {
                return Ok(());
            }
            if self.stop.is_stopped() {
                self.close()?;
                return Ok(());
            }
            if self.fenced {
                return Ok(());
            }
            if kind == "repair_install" && self.is_open() {
                let request: RepairInstall = local::decode_value(value)?;
                request.validate()?;
                self.install(&request)?;
                return Ok(());
            }
            self.input(local::decode_value(value)?)
        }));
        match processed {
            Ok(Ok(())) => (),
            Ok(Err(error)) => {
                if !self.stopped {
                    if let Some(cid) = request_cid {
                        self.send_best_effort(LocalReply::Err {
                            cid,
                            tick_count: None,
                            error: error.clone().without_stack(),
                        });
                    }
                    self.fatal(error);
                }
            }
            Err(panic) => {
                let error = panic_error(panic);
                if !self.stopped {
                    if let Some(cid) = request_cid {
                        self.send_best_effort(LocalReply::Err {
                            cid,
                            tick_count: None,
                            error: error.clone().without_stack(),
                        });
                    }
                    self.fatal(error);
                }
            }
        }
    }

    fn install(&mut self, request: &RepairInstall) -> Result<()> {
        let engine = self
            .engine
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc engine is missing"))?;
        let image = engine.accept_install(request, self.executor.timems())?;
        self.store
            .install(&image, &request.run, request.seq, &request.digest)?;
        engine.reload_installed(&self.store, &request.run, request.seq)?;
        self.watchdog = Some(tokio::time::Instant::now() + self.options.local_timeout);
        let mut reply = LocalReply::ack(request.cid);
        if let LocalReply::Ack {
            run, seq, digest, ..
        } = &mut reply
        {
            *run = Some(request.run.clone());
            *seq = Some(request.seq);
            *digest = Some(request.digest);
        }
        self.send_reply(reply);
        Ok(())
    }

    pub fn check_watchdog(&mut self, now: tokio::time::Instant) {
        if self.watchdog.is_some_and(|deadline| deadline <= now) {
            self.fatal(Error::new(Code::LocalTimeout, "Gate communication timeout"));
        }
        if self.stop.is_stopped() && !self.stopped {
            let _ = self.close();
        }
    }

    pub async fn run(mut self, mut received: tokio::sync::mpsc::Receiver<Received>) -> Result<()> {
        let stop = self.stop.clone();
        loop {
            let deadline = self.watchdog;
            tokio::select! {
                _=stop.stopped()=>{self.close()?;break;},
                message=received.recv()=>match message {
                    Some(message)=>self.on_receive(message.frame, &message.from),
                    None=>{self.close()?;break;},
                },
                _=async {match deadline {Some(deadline)=>tokio::time::sleep_until(deadline).await,None=>std::future::pending().await}}=>self.check_watchdog(tokio::time::Instant::now()),
            }
            if self.stopped {
                break;
            }
        }
        self.fatal_error.or(self.close_error).map_or(Ok(()), Err)
    }
}
