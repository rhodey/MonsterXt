//! Gate orders inputs and releases only outputs committed by both Procs.
pub use crate::diagnostics::ListenerId;
use crate::{
    Value,
    clock::{DEFAULT_MAX_SAMPLE_BYTES, DEFAULT_MAX_SAMPLES, GateClock, SampleEntry},
    diagnostics::{ErrorListener, Listeners, emit_error, emit_warn, panic_error},
    error::{Code, Error, Result},
    local::{self, COMPONENTS, Input, LocalReply, OrderedInput, PROCS, SendFrame, StartupRequest},
    protocol::{self, CommandResult, Envelope, Event, Execute, Outcome, State, Status, WasmId},
    repair::types::*,
    rpc::GateNotice,
    wire,
};
use bytes::Bytes;
use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, BTreeSet, VecDeque},
    future::Future,
    ops::ControlFlow,
    panic::{AssertUnwindSafe, catch_unwind},
    pin::Pin,
    rc::Rc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::{mpsc, oneshot},
    time::Instant,
};

const DEFAULT_MAX_INBOX: usize = 1024;

#[derive(Clone, Debug)]
pub struct GateOptions {
    pub tick_interval: Duration,
    pub local_timeout: Duration,
    pub apply_timeout: Option<Duration>,
    pub max_samples: usize,
    pub max_sample_bytes: usize,
}
impl Default for GateOptions {
    fn default() -> Self {
        Self {
            tick_interval: Duration::from_millis(5),
            local_timeout: Duration::from_millis(500),
            apply_timeout: None,
            max_samples: DEFAULT_MAX_SAMPLES,
            max_sample_bytes: DEFAULT_MAX_SAMPLE_BYTES,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum GateEvent {
    Change(Status),
    Commit(i64),
    Cmd {
        cmd_seq: i64,
        cmd_count: usize,
    },
    Sync {
        cmd_seq: i64,
        sync_seq: i64,
        quorum: bool,
        agree: Vec<String>,
        disagree: Vec<String>,
        values: Option<Vec<Bytes>>,
    },
    Clock(String),
    Close,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum EventKind {
    Change,
    Commit,
    Cmd,
    Sync,
    Clock,
    Close,
}
impl GateEvent {
    pub fn kind(&self) -> EventKind {
        match self {
            Self::Change(_) => EventKind::Change,
            Self::Commit(_) => EventKind::Commit,
            Self::Cmd { .. } => EventKind::Cmd,
            Self::Sync { .. } => EventKind::Sync,
            Self::Clock(_) => EventKind::Clock,
            Self::Close => EventKind::Close,
        }
    }
}

/// Admission happens when the operation is created. Dropping it only stops waiting.
pub struct Operation<T>(oneshot::Receiver<Result<T>>);
impl<T> Future for Operation<T> {
    type Output = Result<T>;
    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0)
            .poll(cx)
            .map(|r| r.unwrap_or_else(|_| Err(closed())))
    }
}
impl<T> Operation<T> {
    fn failed(error: Error) -> Self {
        let (tx, rx) = oneshot::channel();
        let _ = tx.send(Err(error));
        Self(rx)
    }
}

type Reply<T> = oneshot::Sender<Result<T>>;
type Listener = Box<dyn FnMut(&GateEvent)>;
type Condition = Box<dyn FnMut(&GateEvent) -> Result<bool>>;
struct View {
    status: Status,
    open: bool,
    stopped: bool,
    closed: bool,
    error: Option<Error>,
    notify: Rc<tokio::sync::Notify>,
}
enum Command {
    Open(Reply<()>),
    Close(Reply<()>),
    Stop,
    Drain(Reply<()>),
    Append(Vec<Bytes>, Instant, Reply<(String, i64, Vec<Bytes>)>),
    Sample(Bytes),
    Wait(EventKind, Condition, Reply<GateEvent>),
    Leader(Reply<()>),
    Fatal(Error),
}
/// Gate mailbox entries contain a local component role or `None` for a cluster frame.
pub type GateMessage = (Bytes, Option<String>);
/// Local handle; event listeners and status access remain on its owner thread.
#[derive(Clone)]
pub struct Gate {
    id: String,
    nodes: Vec<String>,
    commands: mpsc::Sender<Command>,
    incoming: mpsc::Sender<GateMessage>,
    view: Rc<RefCell<View>>,
    clock: Rc<RefCell<GateClock>>,
    clock_start: Rc<Cell<Option<Instant>>>,
    listeners: Listeners<(EventKind, Listener)>,
    warnings: Listeners<ErrorListener>,
    errors: Listeners<ErrorListener>,
    waiters: Rc<RefCell<Vec<EventWait>>>,
    max_waiters: usize,
}
impl Gate {
    pub fn new(
        id: impl Into<String>,
        nodes: Vec<String>,
        send: SendFrame,
        local_send: SendFrame,
        options: GateOptions,
    ) -> Result<(Self, GateRunner)> {
        crate::wire::validate_widths()?;
        let id = id.into();
        let (nodes, _) = protocol::membership(&id, nodes, None)?;
        if options.tick_interval.is_zero()
            || options.local_timeout.is_zero()
            || options
                .apply_timeout
                .is_some_and(|timeout| timeout.is_zero())
        {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "Gate timeouts must be positive",
            ));
        }
        let clock = Rc::new(RefCell::new(GateClock::new(
            id.clone(),
            nodes.clone(),
            options.max_samples,
            options.max_sample_bytes,
        )?));
        let clock_start = Rc::new(Cell::new(None));
        let max_inbox = protocol::env_positive_usize("XT_MAX_INBOX", DEFAULT_MAX_INBOX)?;
        let max_waiters = protocol::env_positive_usize("XT_MAX_WAITERS", 1024)?;
        let send = Rc::new(RefCell::new(send));
        let (commands, command_rx) = mpsc::channel(max_inbox);
        let (incoming, incoming_rx) = mpsc::channel(max_inbox);
        let view = Rc::new(RefCell::new(View {
            status: Status {
                state: State::Follower,
                leader: None,
                term: 0,
                seq: -1,
                commit_seq: -1,
                run: None,
                followers: Vec::new(),
            },
            open: false,
            stopped: false,
            closed: false,
            error: None,
            notify: Rc::new(tokio::sync::Notify::new()),
        }));
        let listeners = Listeners::default();
        let warnings = Listeners::default();
        let errors = Listeners::default();
        let waiters = Rc::new(RefCell::new(Vec::new()));
        let gate = Self {
            id: id.clone(),
            nodes: nodes.clone(),
            commands,
            incoming,
            view: view.clone(),
            clock: clock.clone(),
            clock_start: clock_start.clone(),
            listeners: listeners.clone(),
            warnings: warnings.clone(),
            errors: errors.clone(),
            waiters: waiters.clone(),
            max_waiters,
        };
        let runner = GateRunner {
            id,
            nodes,
            send,
            local_send,
            options,
            view,
            clock,
            commands: command_rx,
            incoming: incoming_rx,
            warnings,
            errors,
            seed: [0; 16],
            append_timeout: Duration::ZERO,
            stage: Stage::Idle,
            hello_done: BTreeSet::new(),
            hello_settings: BTreeMap::new(),
            phase_wait: BTreeSet::new(),
            installation: None,
            requests: BTreeMap::new(),
            queue: VecDeque::new(),
            current: None,
            clients: BTreeMap::new(),
            next_cid: 1,
            next_client_id: 1,
            tick_count: 0,
            timems: 0,
            clock_start,
            tick_queued: false,
            next_tick: None,
            open_waiters: Vec::new(),
            close_waiters: Vec::new(),
            close_result: None,
            close_error: None,
            closing: false,
            drain_result: None,
            drain_waiters: Vec::new(),
            draining: false,
            drain_ready: false,
            shutdown_error: None,
            listeners,
            waiters,
            leader_waiters: Vec::new(),
            max_inbox,
            max_waiters,
        };
        Ok((gate, runner))
    }
    pub fn id(&self) -> &str {
        &self.id
    }
    pub fn nodes(&self) -> &[String] {
        &self.nodes
    }
    pub fn is_open(&self) -> bool {
        self.view.borrow().open
    }
    pub fn is_stopped(&self) -> bool {
        self.view.borrow().stopped
    }
    pub fn status(&self) -> Status {
        self.view.borrow().status.clone()
    }
    pub fn run(&self) -> Option<String> {
        self.view.borrow().status.run.clone()
    }
    pub fn now(&self) -> Result<Option<u64>> {
        let mono_ns = match self.clock_start.get() {
            Some(start) => match Instant::now().checked_duration_since(start) {
                Some(elapsed) => u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
                None => {
                    let error = Error::new(Code::MonsterIllegal, "Gate monotonic clock regressed");
                    let _ = self.commands.try_send(Command::Fatal(error.clone()));
                    return Err(error);
                }
            },
            None => 0,
        };
        match self.clock.borrow_mut().now(mono_ns, self.is_open()) {
            Ok(value) => Ok(value),
            Err(error) => {
                if error.code == Some(Code::MonsterIllegal) {
                    let _ = self.commands.try_send(Command::Fatal(error.clone()));
                }
                Err(error)
            }
        }
    }
    pub fn sample(&self, data: Bytes) -> Result<()> {
        if !self.clock.borrow().is_enabled() {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "clock and sampling are disabled",
            ));
        }
        if !self.is_open() || !self.clock.borrow().has_lease() {
            return Ok(());
        }
        let _ = self.commands.try_send(Command::Sample(data));
        Ok(())
    }
    pub fn samples(&self) -> Result<Option<(String, Vec<SampleEntry>)>> {
        match self.clock.borrow_mut().samples(self.is_open()) {
            Ok(value) => Ok(value),
            Err(error) => {
                if matches!(error.code, Some(Code::MonsterCorrupt | Code::FrameCorrupt)) {
                    let _ = self.commands.try_send(Command::Fatal(error.clone()));
                }
                Err(error)
            }
        }
    }
    pub fn wait_stopped(&self) -> impl Future<Output = Error> + use<> {
        let view = self.view.clone();
        let notify = view.borrow().notify.clone();
        async move {
            loop {
                let notified = notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if let Some(error) = view.borrow().error.clone() {
                    return error;
                }
                notified.await;
            }
        }
    }
    pub fn receiver(&self) -> mpsc::Sender<GateMessage> {
        self.incoming.clone()
    }
    pub fn on_receive(&self, frame: Bytes, from: Option<&str>) -> Result<()> {
        self.incoming
            .try_send((frame, from.map(str::to_owned)))
            .map_err(|_| Error::new(Code::SendError, "Gate input queue is full or stopped"))
    }
    fn operation<T>(&self, make: impl FnOnce(Reply<T>) -> Command) -> Operation<T> {
        let (tx, rx) = oneshot::channel();
        if self.commands.try_send(make(tx)).is_err() {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate API queue is full or stopped",
            ));
        }
        Operation(rx)
    }
    pub fn open(&self) -> Operation<()> {
        self.operation(Command::Open)
    }
    pub fn close(&self) -> Operation<()> {
        let (tx, rx) = oneshot::channel();
        if self.commands.try_send(Command::Close(tx)).is_err() {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate API queue is full or stopped",
            ));
        }
        self.request_stop();
        Operation(rx)
    }
    pub fn drain_cmd(&self) -> Operation<()> {
        self.operation(Command::Drain)
    }
    pub fn stop(&self) -> Result<()> {
        if self.is_stopped() {
            return Ok(());
        }
        self.commands
            .try_send(Command::Stop)
            .map_err(|_| closed())?;
        self.request_stop();
        Ok(())
    }
    fn request_stop(&self) {
        // Admission disables work immediately; owner cleanup remains queued.
        let mut view = self.view.borrow_mut();
        view.open = false;
        view.stopped = true;
        view.error.get_or_insert_with(closed);
        view.notify.notify_waiters();
    }
    pub fn append_batch(&self, items: Vec<Bytes>) -> Operation<(String, i64, Vec<Bytes>)> {
        if items.is_empty() {
            return Operation::failed(Error::new(
                Code::ArgumentIllegal,
                "data must be non-empty array of buffers",
            ));
        }
        let max_bytes = match wire::max_frame_bytes() {
            Ok(limit) => limit,
            Err(error) => return Operation::failed(error),
        };
        if protocol::command_bytes(&items, &self.nodes) > max_bytes {
            return Operation::failed(Error::new(
                Code::ArgumentIllegal,
                "command items are illegal",
            ));
        }
        let admitted = Instant::now();
        self.operation(|reply| Command::Append(items, admitted, reply))
    }
    pub fn append(
        &self,
        item: Bytes,
    ) -> impl Future<Output = Result<(String, i64, Bytes)>> + use<> {
        let operation = self.append_batch(vec![item]);
        async move {
            let (run, cmd_seq, values) = operation.await?;
            match values.into_iter().next() {
                Some(value) => Ok((run, cmd_seq, value)),
                None => Err(Error::new(
                    Code::MonsterIllegal,
                    "command result is missing",
                )),
            }
        }
    }
    pub fn await_leader(&self) -> Operation<()> {
        self.operation(Command::Leader)
    }
    fn clock_ready(&self) -> bool {
        let view = self.view.borrow();
        if view.stopped || !view.open || view.status.leader.is_none() || view.status.run.is_none() {
            return false;
        }
        drop(view);
        let mono_ns = match self.clock_start.get() {
            Some(start) => match Instant::now().checked_duration_since(start) {
                Some(elapsed) => u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
                None => {
                    let _ = self.commands.try_send(Command::Fatal(Error::new(
                        Code::MonsterIllegal,
                        "Gate monotonic clock regressed",
                    )));
                    return false;
                }
            },
            None => 0,
        };
        match self.clock.borrow_mut().now(mono_ns, true) {
            Ok(Some(_)) => true,
            Ok(None) => false,
            Err(error) => {
                if error.code == Some(Code::MonsterIllegal) {
                    let _ = self.commands.try_send(Command::Fatal(error));
                }
                false
            }
        }
    }
    pub fn await_event(
        &self,
        kind: EventKind,
        matches: impl FnMut(&GateEvent) -> Result<bool> + 'static,
    ) -> Operation<GateEvent> {
        if kind == EventKind::Clock && !self.clock.borrow().is_enabled() {
            return Operation::failed(Error::new(
                Code::ArgumentIllegal,
                "clock and sampling are disabled",
            ));
        }
        if kind == EventKind::Close {
            return self.operation(|reply| Command::Wait(kind, Box::new(matches), reply));
        }
        if self.commands.is_closed() || !self.view.borrow().open {
            let error = self.view.borrow().error.clone().unwrap_or_else(closed);
            return Operation::failed(error);
        }
        if kind == EventKind::Clock && self.clock_ready() {
            return self.operation(|reply| Command::Wait(kind, Box::new(matches), reply));
        }
        let (tx, rx) = oneshot::channel();
        let mut waiters = self.waiters.borrow_mut();
        waiters.retain(|wait| !wait.reply.is_closed());
        if waiters.len() >= self.max_waiters {
            return Operation::failed(Error::new(
                Code::SendError,
                "Gate waiter capacity is exhausted",
            ));
        }
        waiters.push(EventWait {
            kind,
            condition: Box::new(matches),
            reply: tx,
        });
        Operation(rx)
    }
    pub fn on(
        &self,
        kind: EventKind,
        listener: impl FnMut(&GateEvent) + 'static,
    ) -> Result<ListenerId> {
        if self.commands.is_closed() {
            return Err(closed());
        }
        Ok(self.listeners.add((kind, Box::new(listener))))
    }
    pub fn on_warn(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.warnings.add(Box::new(listener))
    }
    pub fn on_error(&self, listener: impl FnMut(&Error) + 'static) -> ListenerId {
        self.errors.add(Box::new(listener))
    }
    pub fn off(&self, id: ListenerId) -> bool {
        self.listeners.remove(id) || self.warnings.remove(id) || self.errors.remove(id)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Stage {
    Idle,
    Hello,
    OpenProcs,
    OpenApply,
    Starting,
    Running,
    Stopped,
}
#[derive(Clone)]
enum Purpose {
    Hello,
    Startup,
    Input(i64),
    Apply(Execute),
    RepairApply(RepairApplyRequest),
    InstallProc,
    InstallRam,
    Close,
}
struct Pending {
    purpose: Purpose,
    deadline: Instant,
}
struct Flight {
    input: OrderedInput,
    outputs: [Option<Vec<Bytes>>; 2],
}
struct Client {
    items: usize,
    reply: Option<Reply<(String, i64, Vec<Bytes>)>>,
    drain: bool,
    deadline: Option<Instant>,
}
struct EventWait {
    kind: EventKind,
    condition: Condition,
    reply: Reply<GateEvent>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Component {
    ProcA,
    ProcB,
    Apply,
}
impl Component {
    fn from_name(name: &str) -> Option<Self> {
        match name {
            "procA" => Some(Self::ProcA),
            "procB" => Some(Self::ProcB),
            "apply" => Some(Self::Apply),
            _ => None,
        }
    }
    fn as_str(self) -> &'static str {
        match self {
            Self::ProcA => "procA",
            Self::ProcB => "procB",
            Self::Apply => "apply",
        }
    }
}

#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase")]
struct Installation {
    cid: u64,
    run: String,
    seq: i64,
    db1_hash: wire::Digest,
    checkpoint_digest: wire::Digest,
    #[serde(default)]
    owners: BTreeSet<String>,
}

pub struct GateRunner {
    id: String,
    nodes: Vec<String>,
    send: Rc<RefCell<SendFrame>>,
    local_send: SendFrame,
    options: GateOptions,
    view: Rc<RefCell<View>>,
    clock: Rc<RefCell<GateClock>>,
    commands: mpsc::Receiver<Command>,
    incoming: mpsc::Receiver<GateMessage>,
    warnings: Listeners<ErrorListener>,
    errors: Listeners<ErrorListener>,
    seed: [u8; 16],
    append_timeout: Duration,
    stage: Stage,
    hello_done: BTreeSet<String>,
    hello_settings: BTreeMap<String, (u64, u64, Option<RepairSettings>)>,
    phase_wait: BTreeSet<String>,
    installation: Option<Installation>,
    requests: BTreeMap<(Component, u64), Pending>,
    queue: VecDeque<Input>,
    current: Option<Flight>,
    clients: BTreeMap<u64, Client>,
    next_cid: u64,
    next_client_id: u64,
    tick_count: i64,
    timems: u64,
    clock_start: Rc<Cell<Option<Instant>>>,
    tick_queued: bool,
    next_tick: Option<Instant>,
    open_waiters: Vec<Reply<()>>,
    close_waiters: Vec<Reply<()>>,
    close_result: Option<Result<()>>,
    close_error: Option<Error>,
    closing: bool,
    drain_result: Option<Result<()>>,
    drain_waiters: Vec<Reply<()>>,
    draining: bool,
    drain_ready: bool,
    shutdown_error: Option<Error>,
    listeners: Listeners<(EventKind, Listener)>,
    waiters: Rc<RefCell<Vec<EventWait>>>,
    leader_waiters: Vec<Reply<()>>,
    max_inbox: usize,
    max_waiters: usize,
}
impl GateRunner {
    pub async fn run(mut self) {
        loop {
            self.observe_stop();
            let deadline = self
                .requests
                .values()
                .map(|p| p.deadline)
                .chain(self.clients.values().filter_map(|client| client.deadline))
                .chain(self.next_tick)
                .min()
                .unwrap_or_else(|| Instant::now() + Duration::from_secs(86400));
            let result = tokio::select! {
                message=self.incoming.recv(), if !self.incoming.is_closed()=>match message {Some(m)=>guarded(||self.receive(m)),None=>Ok(())},
                command=self.commands.recv()=>match command {Some(c)=>guarded(||self.command(c)),None=>{self.stop_with(closed());break;}},
                _=tokio::time::sleep_until(deadline)=>guarded(||self.on_time()),
            };
            if let Err(error) = result {
                self.fatal(error);
            }
            self.observe_stop();
            if let Err(error) = guarded(|| self.pump()) {
                self.fatal(error);
            }
        }
    }
    fn error(&self) -> Error {
        self.shutdown_error.clone().unwrap_or_else(closed)
    }
    fn stopped(&self) -> bool {
        self.view.borrow().stopped
    }
    fn observe_stop(&mut self) {
        if self.stopped() && self.stage != Stage::Stopped {
            self.stop_with(closed());
        }
    }
    fn stop_with(&mut self, error: Error) {
        if self.stage == Stage::Stopped {
            return;
        }
        let error = self.view.borrow().error.clone().unwrap_or(error);
        self.shutdown_error = Some(error.clone());
        self.stage = Stage::Stopped;
        {
            let mut v = self.view.borrow_mut();
            v.open = false;
            v.stopped = true;
            v.error = Some(error.clone());
            v.notify.notify_waiters();
        }
        self.next_tick = None;
        self.clock.borrow_mut().reset();
        self.installation = None;
        self.requests.clear();
        self.queue.clear();
        self.current = None;
        for (_, client) in std::mem::take(&mut self.clients) {
            if let Some(reply) = client.reply {
                let _ = reply.send(Err(error.clone()));
            }
        }
        settle(&mut self.open_waiters, Err(error.clone()));
        if self.draining {
            self.drain_result = Some(Err(error.clone()));
        }
        settle(&mut self.drain_waiters, Err(error.clone()));
        for reply in self.leader_waiters.drain(..) {
            let _ = reply.send(Err(error.clone()));
        }
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        let mut close_waits = Vec::new();
        for wait in waits {
            if wait.kind == EventKind::Close {
                close_waits.push(wait);
            } else {
                let _ = wait.reply.send(Err(error.clone()));
            }
        }
        self.waiters.borrow_mut().extend(close_waits);
    }
    fn fatal(&mut self, error: Error) {
        if self.stopped() {
            self.observe_stop();
            return;
        }
        self.stop_with(error.clone());
        emit_error(&self.errors, &error);
    }
    fn warning(&mut self, error: Error) -> Result<()> {
        let listeners = self.warnings.clone();
        let failure = emit_warn(&listeners, &error, |failure| {
            self.observe_stop();
            if self.stopped() {
                emit_error(&self.errors, &failure);
            } else {
                self.fatal(failure);
            }
        });
        self.observe_stop();
        failure.map_or(Ok(()), Err)
    }
    fn command(&mut self, command: Command) -> Result<()> {
        match command {
            Command::Open(reply) => {
                if self.stopped() {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.stage == Stage::Running {
                    let _ = reply.send(Ok(()));
                    return Ok(());
                }
                self.open_waiters.retain(|waiter| !waiter.is_closed());
                if self.open_waiters.len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.open_waiters.push(reply);
                if self.stage != Stage::Idle {
                    return Ok(());
                }
                loop {
                    getrandom::fill(&mut self.seed)
                        .map_err(|e| Error::new(Code::FsError, e.to_string()))?;
                    if self.seed != [0; 16] {
                        break;
                    }
                }
                self.stage = Stage::Hello;
                for to in COMPONENTS {
                    self.hello(to)?;
                }
            }
            Command::Stop => self.stop_with(closed()),
            Command::Close(reply) => {
                self.close_waiters.retain(|waiter| !waiter.is_closed());
                if self.close_waiters.len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.close_waiters.push(reply);
                self.begin_close()?;
            }
            Command::Drain(reply) => {
                if self.draining {
                    if let Some(result) = self.drain_result.clone() {
                        let _ = reply.send(result);
                    } else {
                        self.drain_waiters.retain(|waiter| !waiter.is_closed());
                        if self.drain_waiters.len() >= self.max_waiters {
                            let _ = reply.send(Err(Error::new(
                                Code::SendError,
                                "Gate waiter capacity is exhausted",
                            )));
                            return Ok(());
                        }
                        self.drain_waiters.push(reply);
                    }
                    return Ok(());
                }
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.queue.len() >= self.max_inbox || self.clients.len() >= self.max_inbox {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate command capacity is exhausted",
                    )));
                    return Ok(());
                }
                self.draining = true;
                self.drain_waiters.push(reply);
                let client_id = self.next_client_id();
                self.clients.insert(
                    client_id,
                    Client {
                        items: 0,
                        reply: None,
                        drain: true,
                        deadline: None,
                    },
                );
                self.enqueue(Input::Drain { client_id })?;
            }
            Command::Append(items, admitted, reply) => {
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                if self.draining {
                    let _ = reply.send(Err(Error::new(Code::Draining, "node draining")));
                    return Ok(());
                }
                if self.queue.len() >= self.max_inbox || self.clients.len() >= self.max_inbox {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate command capacity is exhausted",
                    )));
                    return Ok(());
                }
                let client_id = self.next_client_id();
                if self.clients.contains_key(&client_id) {
                    let _ =
                        reply.send(Err(Error::new(Code::MonsterIllegal, "duplicate client id")));
                    return Ok(());
                }
                self.clients.insert(
                    client_id,
                    Client {
                        items: items.len(),
                        reply: Some(reply),
                        drain: false,
                        deadline: Some(admitted + self.append_timeout),
                    },
                );
                self.enqueue(Input::Append { client_id, items })?;
            }
            Command::Sample(data) => {
                if !self.view.borrow().open || !self.clock.borrow().has_lease() {
                    return Ok(());
                }
                if self.queue.len() >= self.max_inbox {
                    self.warning(Error::application("sample queue full; dropped sample"))?;
                    return Ok(());
                }
                self.enqueue(Input::Sample { data })?;
            }
            Command::Wait(kind, condition, reply) => {
                if kind != EventKind::Close && !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                    return Ok(());
                }
                self.waiters
                    .borrow_mut()
                    .retain(|wait| !wait.reply.is_closed());
                if self.waiters.borrow().len() >= self.max_waiters {
                    let _ = reply.send(Err(Error::new(
                        Code::SendError,
                        "Gate waiter capacity is exhausted",
                    )));
                    return Ok(());
                }
                let wait = EventWait {
                    kind,
                    condition,
                    reply,
                };
                if kind == EventKind::Close && self.view.borrow().closed {
                    // This registration observes the completed close; it is not
                    // another close event for earlier unsatisfied predicates.
                    if let Some(wait) = self.resolve_waiter(wait, &GateEvent::Close) {
                        self.waiters.borrow_mut().push(wait);
                    }
                } else if kind == EventKind::Close && matches!(self.close_result, Some(Err(_))) {
                    let _ = wait.reply.send(
                        self.close_result
                            .clone()
                            .unwrap()
                            .map(|()| GateEvent::Close),
                    );
                } else if kind == EventKind::Clock
                    && let Some(run) = self.ready_clock_run()?
                {
                    if let Some(wait) = self.resolve_waiter(wait, &GateEvent::Clock(run)) {
                        self.waiters.borrow_mut().push(wait);
                    }
                } else {
                    self.waiters.borrow_mut().push(wait);
                }
            }
            Command::Leader(reply) => {
                if !self.view.borrow().open {
                    let _ = reply.send(Err(self.error()));
                } else if leader_ready(&self.view.borrow().status) {
                    let _ = reply.send(Ok(()));
                } else {
                    self.leader_waiters.retain(|waiter| !waiter.is_closed());
                    if self.leader_waiters.len() >= self.max_waiters {
                        let _ = reply.send(Err(Error::new(
                            Code::SendError,
                            "Gate waiter capacity is exhausted",
                        )));
                        return Ok(());
                    }
                    self.leader_waiters.push(reply);
                }
            }
            Command::Fatal(error) => return Err(error),
        }
        Ok(())
    }
    fn evict_droppable(&mut self) -> bool {
        if let Some(index) = self
            .queue
            .iter()
            .position(|entry| matches!(entry, Input::ClusterMessage { .. } | Input::Sample { .. }))
        {
            self.queue.remove(index);
            return true;
        }
        if let Some(index) = self
            .queue
            .iter()
            .position(|entry| matches!(entry, Input::Tick))
        {
            self.queue.remove(index);
            self.tick_queued = false;
            return true;
        }
        false
    }
    fn enqueue(&mut self, input: Input) -> Result<()> {
        if self.queue.len() >= self.max_inbox {
            if matches!(input, Input::ClusterMessage { .. }) {
                return Ok(());
            }
            if matches!(input, Input::Sample { .. }) {
                self.warning(Error::application("sample queue full; dropped sample"))?;
                return Ok(());
            }
            if matches!(input, Input::Tick) {
                self.tick_queued = false;
                return Ok(());
            }
            if !self.evict_droppable() {
                return Err(Error::new(
                    Code::SendError,
                    "Gate ordered input capacity is exhausted",
                ));
            }
        }
        self.queue.push_back(input);
        Ok(())
    }
    fn next_local_cid(&mut self) -> u64 {
        let cid = self.next_cid;
        self.next_cid = if cid == u64::MAX { 1 } else { cid + 2 };
        cid
    }
    fn next_client_id(&mut self) -> u64 {
        let id = self.next_client_id;
        self.next_client_id = if id == u64::MAX { 1 } else { id + 1 };
        id
    }
    fn request(&mut self, to: Component, cid: u64, purpose: Purpose, frame: Bytes) -> Result<()> {
        if self.stopped() && !matches!(purpose, Purpose::Close) {
            return Err(self.error());
        }
        let key = (to, cid);
        if self.requests.contains_key(&key) {
            return Err(Error::new(
                Code::MonsterIllegal,
                "duplicate local request cid",
            ));
        }
        let timeout = if matches!(purpose, Purpose::Apply(_) | Purpose::InstallRam) {
            self.options
                .apply_timeout
                .expect("startup resolves Apply timeout")
        } else {
            self.options.local_timeout
        };
        self.requests.insert(
            key,
            Pending {
                purpose,
                deadline: Instant::now() + timeout,
            },
        );
        if let Err(error) = guarded(|| (self.local_send)(to.as_str(), frame)) {
            self.requests.remove(&key);
            return Err(error.with_code(Code::SendError).context("localSend "));
        }
        Ok(())
    }
    fn hello(&mut self, to: &str) -> Result<()> {
        let component = Component::from_name(to)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
        let cid = self.next_local_cid();
        let frame = wire::encode_frame(&StartupRequest::Hello {
            cid,
            seed: self.seed,
        })?;
        self.request(component, cid, Purpose::Hello, frame)
    }
    fn startup(&mut self, stage: Stage, targets: &[&str]) -> Result<()> {
        self.stage = stage;
        self.phase_wait = targets.iter().map(|s| (*s).to_owned()).collect();
        for to in targets {
            let component = Component::from_name(to)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
            let cid = self.next_local_cid();
            let message = StartupRequest::Open { cid };
            self.request(
                component,
                cid,
                Purpose::Startup,
                wire::encode_frame(&message)?,
            )?;
        }
        Ok(())
    }
    fn startup_reply(&mut self, from: &str, wasm_id: Option<WasmId>, frame: Bytes) -> Result<()> {
        self.phase_wait.remove(from);
        if !self.phase_wait.is_empty() {
            return Ok(());
        }
        match self.stage {
            Stage::OpenProcs => self.startup(Stage::OpenApply, &["apply"]),
            Stage::OpenApply => {
                wasm_id.ok_or_else(|| {
                    Error::new(Code::RpcIllegal, "Apply open WASM identity missing")
                })?;
                if self.queue.len() >= self.max_inbox && !self.evict_droppable() {
                    return Err(Error::new(
                        Code::SendError,
                        "Gate ordered input capacity is exhausted",
                    ));
                }
                self.stage = Stage::Starting;
                self.view.borrow_mut().open = true;
                self.queue.push_front(Input::Start { frame });
                Ok(())
            }
            _ => Err(Error::new(
                Code::MonsterIllegal,
                "unexpected startup completion",
            )),
        }
    }
    fn begin_close(&mut self) -> Result<()> {
        if let Some(result) = self.close_result.clone() {
            settle(&mut self.close_waiters, result);
            return Ok(());
        }
        if self.closing {
            return Ok(());
        }
        self.closing = true;
        // Stop before creating close requests; fatal stop itself never creates them.
        let drain_waiters = std::mem::take(&mut self.drain_waiters);
        self.stop_with(closed());
        self.drain_waiters = drain_waiters;
        if self.drain_ready || !self.drain_waiters.is_empty() {
            self.drain_result = None;
        }
        let owners: Vec<_> = self.hello_done.iter().cloned().collect();
        for to in owners {
            let component = Component::from_name(&to)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "local target is illegal"))?;
            let cid = self.next_local_cid();
            let frame = wire::encode_frame(&StartupRequest::Close { cid })?;
            if let Err(error) = self.request(component, cid, Purpose::Close, frame) {
                self.close_error.get_or_insert(error);
            }
        }
        self.finish_close();
        Ok(())
    }
    fn finish_close(&mut self) {
        if self
            .requests
            .values()
            .any(|r| matches!(r.purpose, Purpose::Close))
        {
            return;
        }
        let result = self
            .close_result
            .get_or_insert_with(|| self.close_error.clone().map_or(Ok(()), Err))
            .clone();
        if self.draining {
            self.drain_result = Some(result.clone());
        }
        if result.is_ok() && !self.view.borrow().closed {
            self.view.borrow_mut().closed = true;
            let _ = self.emit(GateEvent::Close);
        }
        if let Err(error) = &result {
            self.fail_close_waits(error.clone());
        }
        settle(&mut self.close_waiters, result.clone());
        settle(&mut self.drain_waiters, result);
    }
    fn fail_close_waits(&mut self, error: Error) {
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        let mut kept = Vec::new();
        for wait in waits {
            if wait.kind == EventKind::Close {
                let _ = wait.reply.send(Err(error.clone()));
            } else {
                kept.push(wait);
            }
        }
        self.waiters.borrow_mut().extend(kept);
    }
    fn on_time(&mut self) -> Result<()> {
        let now = Instant::now();
        let expired_clients: Vec<_> = self
            .clients
            .iter()
            .filter(|(_, client)| client.deadline.is_some_and(|deadline| deadline <= now))
            .map(|(id, _)| *id)
            .collect();
        for id in expired_clients {
            if let Some(client) = self.clients.remove(&id)
                && let Some(reply) = client.reply
            {
                let _ = reply.send(Err(Error::new(Code::AppendTimeout, "append timeout")));
            }
        }
        let expired: Vec<_> = self
            .requests
            .iter()
            .filter(|(_, p)| p.deadline <= now)
            .map(|(k, _)| *k)
            .collect();
        for key in expired {
            let Some(request) = self.requests.remove(&key) else {
                continue;
            };
            let error = Error::new(
                if matches!(request.purpose, Purpose::Apply(_)) {
                    Code::ApplyTimeout
                } else {
                    Code::LocalTimeout
                },
                format!("{} request timeout", key.0.as_str()),
            );
            match request.purpose {
                Purpose::Hello if !self.stopped() => self.hello(key.0.as_str())?,
                Purpose::Close => {
                    self.close_error.get_or_insert(error);
                    self.finish_close();
                }
                _ => return Err(error),
            }
        }
        if self.next_tick.is_some_and(|deadline| deadline <= now) && !self.stopped() {
            if !self.tick_queued && self.queue.len() < self.max_inbox {
                self.enqueue(Input::Tick)?;
                self.tick_queued = true;
            }
            self.next_tick = Some(now + self.options.tick_interval);
        }
        Ok(())
    }
    fn next_mono(&mut self) -> Result<(u64, u64)> {
        self.next_mono_at(Instant::now())
    }
    fn next_mono_at(&mut self, now_instant: Instant) -> Result<(u64, u64)> {
        let clock_start = match self.clock_start.get() {
            Some(start) => start,
            None => {
                if self.tick_count != 1 {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "Gate monotonic clock start is missing",
                    ));
                }
                self.clock_start.set(Some(now_instant));
                now_instant
            }
        };
        let elapsed = now_instant
            .checked_duration_since(clock_start)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Gate monotonic clock regressed"))?;
        let mono_ns = u64::try_from(elapsed.as_nanos())
            .ok()
            .filter(|n| *n <= i64::MAX as u64)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "clock exhausted"))?;
        let now = mono_ns / 1_000_000;
        if now < self.timems {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Gate monotonic clock regressed",
            ));
        }
        let append_ms = u64::try_from(self.append_timeout.as_millis()).unwrap_or(u64::MAX);
        let local_ms = u64::try_from(self.options.local_timeout.as_millis()).unwrap_or(u64::MAX);
        let max_step = append_ms.saturating_mul(10).max(local_ms.saturating_mul(2));
        if self.tick_count > 1 && now - self.timems > max_step {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Gate clock step exceeded bound",
            ));
        }
        self.timems = now;
        Ok((now, mono_ns))
    }
    fn pump(&mut self) -> Result<()> {
        if self.stopped() || !self.view.borrow().open || self.current.is_some() {
            return Ok(());
        }
        let Some(input) = self.queue.pop_front() else {
            return Ok(());
        };
        if matches!(input, Input::Tick) {
            self.tick_queued = false;
        }
        self.tick_count = self
            .tick_count
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "tick count exhausted"))?;
        let (timems, mono_ns) = self.next_mono()?;
        let input = OrderedInput {
            cid: self.next_local_cid(),
            tick_count: self.tick_count,
            timems,
            mono_ns,
            input,
        };
        let frame = wire::encode_frame(&input)?;
        self.current = Some(Flight {
            input: input.clone(),
            outputs: [None, None],
        });
        for to in [Component::ProcA, Component::ProcB] {
            self.request(
                to,
                input.cid,
                Purpose::Input(input.tick_count),
                frame.clone(),
            )?;
        }
        Ok(())
    }
    fn receive(&mut self, (frame, from): GateMessage) -> Result<()> {
        if let Some(role) = from {
            return self.receive_local(frame, role);
        }
        if self.stopped() || self.stage == Stage::Idle {
            return Ok(());
        }
        let payload = match wire::verify_frame(&frame) {
            Ok(payload) => payload,
            Err(error) => return self.warning(error.context("cluster frame: ")),
        };
        if crate::peer::is_gate_peer(payload) {
            let warning = self
                .clock
                .borrow_mut()
                .push_frame(frame.clone(), payload, false);
            if let Some(error) = warning {
                self.warning(error)?;
            }
            return Ok(());
        }
        if self.queue.len() < self.max_inbox {
            self.enqueue(Input::ClusterMessage { frame })?;
        }
        Ok(())
    }
    fn receive_local(&mut self, frame: Bytes, from: String) -> Result<()> {
        let Some(component) = Component::from_name(&from) else {
            return self.warning(Error::new(
                Code::RpcIllegal,
                "local reply has invalid sender",
            ));
        };
        if (self.stage == Stage::Idle && !self.stopped())
            || (self.stopped() && self.requests.is_empty())
        {
            return Ok(());
        }
        let payload = wire::verify_frame(&frame)?;
        let envelope: local::LocalEnvelope<'_> = wire::decode_payload(payload)?;
        let kind = envelope
            .kind
            .ok_or_else(|| Error::new(Code::RpcIllegal, "message type is illegal"))?;
        if !matches!(kind, "ack" | "err") {
            return Err(Error::new(Code::RpcIllegal, "local reply type is illegal"));
        }
        let cid = envelope
            .cid
            .filter(|cid| *cid >= 1)
            .ok_or_else(|| Error::new(Code::RpcIllegal, "local reply cid is illegal"))?;
        let key = (component, cid);
        let Some(pending) = self.requests.get(&key) else {
            return Ok(());
        };
        let purpose = pending.purpose.clone();
        if let Purpose::RepairApply(request) = &purpose {
            let input = match request {
                RepairApplyRequest::RepairRamPin { .. } => {
                    RepairInput::RepairRamPinResult { frame }
                }
                RepairApplyRequest::RepairRamRead { .. } => {
                    RepairInput::RepairRamReadResult { frame }
                }
                RepairApplyRequest::RepairRamRelease { .. } => {
                    RepairInput::RepairRamReleaseResult { frame }
                }
                RepairApplyRequest::RepairRamStage { .. } => {
                    RepairInput::RepairRamStageResult { frame }
                }
                RepairApplyRequest::RepairRamInstall { .. } => {
                    RepairInput::RepairInstallResult { frame }
                }
            };
            self.requests.remove(&key);
            return self.enqueue(Input::Repair(input));
        }
        if let Purpose::Apply(request) = purpose {
            let header: local::ApplyHeader =
                wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
            match header {
                local::ApplyHeader::Ack { tick_count } => {
                    if tick_count != Some(request.tick_count) {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    return self.enqueue(Input::ApplyResult { frame });
                }
                local::ApplyHeader::Err { tick_count } => {
                    let tick = tick_count.ok_or_else(|| {
                        Error::new(Code::RpcIllegal, "Apply error tickCount missing")
                    })?;
                    if tick != request.tick_count {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Apply completion tickCount is illegal",
                        ));
                    }
                    self.requests.remove(&key);
                    return self.enqueue(Input::ApplyResult { frame });
                }
            }
        }
        if matches!(purpose, Purpose::InstallProc | Purpose::InstallRam) {
            let value: Value = wire::decode_payload(payload)?;
            if kind == "err" {
                let error: Error =
                    local::decode_value(local::field(&value, "error").unwrap_or(&value).clone())?;
                self.requests.remove(&key);
                return Err(error);
            }
            self.requests.remove(&key);
            return match purpose {
                Purpose::InstallProc => self.install_proc_reply(&from, value),
                Purpose::InstallRam => self.install_ram_reply(value, frame),
                _ => unreachable!(),
            };
        }
        let reply: LocalReply =
            wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
        self.requests.remove(&key);
        match reply {
            LocalReply::Err { error, .. } => {
                if matches!(purpose, Purpose::Close) {
                    self.close_error.get_or_insert(error);
                    self.finish_close();
                    return Ok(());
                }
                Err(error)
            }
            LocalReply::Ack {
                tick_count,
                outputs,
                append_timeout,
                clock_sync_interval,
                repair,
                module_hash,
                ram_hash,
                ..
            } => match purpose {
                Purpose::Hello => {
                    if PROCS.contains(&from.as_str()) {
                        let timeout = append_timeout.filter(|v| *v > 0).ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc hello appendTimeout missing")
                        })?;
                        let sync_interval = clock_sync_interval.ok_or_else(|| {
                            Error::new(Code::RpcIllegal, "Proc hello clockSyncInterval missing")
                        })?;
                        self.hello_settings
                            .insert(from.clone(), (timeout, sync_interval, repair));
                    }
                    self.hello_done.insert(from);
                    if self.hello_done.len() == COMPONENTS.len() {
                        let settings = self.hello_settings.get("procA").unwrap().clone();
                        if self.hello_settings.values().any(|other| other != &settings) {
                            return Err(Error::new(
                                Code::LocalDisagree,
                                "local startup settings disagree",
                            ));
                        }
                        self.append_timeout = Duration::from_millis(settings.0);
                        self.clock.borrow_mut().set_enabled(settings.1 > 0);
                        self.options
                            .apply_timeout
                            .get_or_insert(self.append_timeout.saturating_mul(2));
                        self.startup(Stage::OpenProcs, &PROCS)?;
                    }
                    Ok(())
                }
                Purpose::Startup => {
                    let wasm_id = if from == "apply" {
                        Some(WasmId {
                            module_hash: module_hash.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply moduleHash missing")
                            })?,
                            ram_hash: ram_hash.ok_or_else(|| {
                                Error::new(Code::RpcIllegal, "Apply ramHash missing")
                            })?,
                        })
                    } else {
                        None
                    };
                    self.startup_reply(&from, wasm_id, frame)
                }
                Purpose::Input(tick) => {
                    if tick_count != Some(tick)
                        || outputs.is_none()
                        || from != "procA"
                            && outputs
                                .as_ref()
                                .unwrap()
                                .iter()
                                .any(|p| p.len() != wire::frame_bytes())
                    {
                        return Err(Error::new(
                            Code::MonsterIllegal,
                            "Proc completion is illegal",
                        ));
                    }
                    self.input_reply(&from, outputs.unwrap())
                }
                Purpose::Close => {
                    self.finish_close();
                    Ok(())
                }
                Purpose::Apply(_)
                | Purpose::InstallProc
                | Purpose::InstallRam
                | Purpose::RepairApply(_) => unreachable!(),
            },
        }
    }

    fn begin_install(&mut self, value: Value) -> Result<()> {
        let install: Installation = local::decode_value(value)?;
        let request = RepairInstall {
            cid: install.cid,
            run: install.run.clone(),
            seq: install.seq,
            digest: install.db1_hash,
        };
        request.validate()?;
        let mut message: Value = wire::decode_payload(&wire::encode_payload(&request)?)?;
        if let Value::Map(fields) = &mut message {
            fields.push(("type".into(), "repair_install".into()));
        }
        let frame = wire::encode_frame(&message)?;
        self.installation = Some(install);
        for role in [Component::ProcA, Component::ProcB] {
            self.request(role, request.cid, Purpose::InstallProc, frame.clone())?;
        }
        Ok(())
    }

    fn install_proc_reply(&mut self, from: &str, value: Value) -> Result<()> {
        let reply: RepairInstall = local::decode_value(value)?;
        let work = self
            .installation
            .as_mut()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "repair installation is missing"))?;
        if reply.run != work.run || reply.seq != work.seq || reply.digest != work.db1_hash {
            return Err(Error::new(
                Code::MonsterIllegal,
                "DB1 install completion does not match request",
            ));
        }
        work.owners.insert(from.to_owned());
        if work.owners.len() < PROCS.len() {
            return Ok(());
        }
        let cid = work.cid;
        let message = Value::Map(vec![
            ("type".into(), "repair_ram_install".into()),
            ("cid".into(), cid.into()),
            ("run".into(), work.run.clone().into()),
            ("seq".into(), work.seq.into()),
            (
                "checkpointDigest".into(),
                Value::Binary(work.checkpoint_digest.as_slice().to_vec()),
            ),
        ]);
        self.request(
            Component::Apply,
            cid,
            Purpose::InstallRam,
            wire::encode_frame(&message)?,
        )
    }

    fn install_ram_reply(&mut self, value: Value, frame: Bytes) -> Result<()> {
        let work = self
            .installation
            .take()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "repair installation is missing"))?;
        let wasm_id: WasmId = local::decode_value(value.clone())?;
        if local::field(&value, "run").and_then(Value::as_str) != Some(work.run.as_str())
            || local::field(&value, "seq").and_then(Value::as_i64) != Some(work.seq)
            || protocol::digest_checkpoint(
                &work.run,
                work.seq,
                &wasm_id.module_hash,
                &wasm_id.ram_hash,
            )? != work.checkpoint_digest
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "installed RAM differs from repair checkpoint",
            ));
        }
        self.enqueue(Input::Repair(RepairInput::RepairInstallResult { frame }))
    }

    fn input_reply(&mut self, from: &str, outputs: Vec<Bytes>) -> Result<()> {
        let Some(flight) = &mut self.current else {
            return Err(Error::new(
                Code::MonsterIllegal,
                "unexpected Proc completion",
            ));
        };
        let index = PROCS.iter().position(|p| *p == from).unwrap();
        flight.outputs[index] = Some(outputs);
        if flight.outputs.iter().any(Option::is_none) {
            return Ok(());
        }
        let flight = self.current.take().unwrap();
        let [a, b] = flight.outputs.map(Option::unwrap);
        if a.len() != b.len() {
            return Err(Error::new(Code::LocalDisagree, "Proc outputs disagree"));
        }
        for (payload, b) in a.iter().zip(&b) {
            if wire::hash(payload)[..wire::frame_bytes()] != b[..] {
                return Err(Error::new(Code::LocalDisagree, "Proc outputs disagree"));
            }
        }
        for (payload, hash) in a.into_iter().zip(b) {
            if self.stopped() {
                break;
            }
            self.release(payload, hash)?;
        }
        if matches!(flight.input.input, Input::Start { .. }) && !self.stopped() {
            self.stage = Stage::Running;
            self.next_tick = Some(Instant::now() + self.options.tick_interval);
            settle(&mut self.open_waiters, Ok(()));
        }
        if self.drain_ready {
            self.drain_ready = false;
            self.begin_close()?;
        }
        Ok(())
    }
    fn send_cluster(&mut self, to: &str, frame: Bytes) -> Result<()> {
        let result = catch_unwind(AssertUnwindSafe(|| (self.send.borrow_mut())(to, frame)));
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => self.warning(error.with_code(Code::SendError).context("send ")),
            Err(panic) => Err(panic_error(panic).with_code(Code::SendError)),
        }
    }
    fn release(&mut self, payload: Bytes, hash: Bytes) -> Result<()> {
        if crate::peer::is_gate_peer(&payload) {
            let envelope = crate::peer::decode_gate_peer(&payload)?;
            let frame = wire::frame_payload(&payload, &hash)?;
            if envelope.to == self.id {
                let warning = self.clock.borrow_mut().push_frame(frame, &payload, true);
                if let Some(error) = warning {
                    self.warning(error)?;
                }
                return Ok(());
            }
            if !self.nodes.iter().any(|node| node == &envelope.to) {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "output has invalid destination",
                ));
            }
            return self.send_cluster(&envelope.to, frame);
        }
        if let Some(to) = crate::peer::destination(&payload)? {
            if to == self.id || !self.nodes.iter().any(|node| node == to) {
                return Err(Error::new(
                    Code::RpcIllegal,
                    "output has invalid destination",
                ));
            }
            let frame = wire::frame_payload(&payload, &hash)?;
            return self.send_cluster(to, frame);
        }
        let envelope: Envelope<Value> = wire::decode_payload(&payload)?;
        let kind = local::kind(&envelope.message)?.to_owned();
        if envelope.to == "apply" {
            if kind.starts_with("repair_") {
                let request: RepairApplyRequest = local::decode_value(envelope.message)?;
                request.validate()?;
                let cid = request.cid();
                return self.request(
                    Component::Apply,
                    cid,
                    Purpose::RepairApply(request),
                    wire::frame_payload(&payload, &hash)?,
                );
            }
            if kind != "execute" {
                return Err(Error::new(Code::RpcIllegal, "Apply request is not execute"));
            }
            let request: Execute = local::decode_value(envelope.message)?;
            request.validate()?;
            self.request(
                Component::Apply,
                request.cid,
                Purpose::Apply(request),
                wire::frame_payload(&payload, &hash)?,
            )
        } else if envelope.to == "gate" {
            if kind == "repair_install" {
                self.begin_install(envelope.message)
            } else if kind == "fence" {
                let GateNotice::Fence { code } = local::decode_value(envelope.message)? else {
                    return Err(Error::new(Code::RpcIllegal, "fence notice is illegal"));
                };
                Err(Error::new(code, "member requires restart"))
            } else if kind == "clock_lease" {
                let GateNotice::ClockLease(lease) = local::decode_value(envelope.message)? else {
                    return Err(Error::new(Code::RpcIllegal, "clock lease is illegal"));
                };
                let ready_run = self.clock.borrow_mut().apply_lease(lease)?;
                if let Some(ready_run) = ready_run {
                    self.emit_clock(ready_run)?;
                }
                Ok(())
            } else if kind == "clock_clear" {
                self.clock.borrow_mut().clear_lease();
                Ok(())
            } else if kind == "ack" || kind == "err" {
                self.client_result(envelope.message)
            } else {
                let event: Event = local::decode_value(envelope.message)?;
                event.validate(&self.nodes, &self.id)?;
                let status = event.status().clone();
                self.view.borrow_mut().status = status.clone();
                self.clock.borrow_mut().on_status(&status);
                let event = match event {
                    Event::Change { status } => GateEvent::Change(status),
                    Event::Commit { seq, .. } => GateEvent::Commit(seq),
                    Event::Cmd {
                        cmd_seq, cmd_count, ..
                    } => GateEvent::Cmd { cmd_seq, cmd_count },
                    Event::Sync {
                        cmd_seq,
                        sync_seq,
                        quorum,
                        agree,
                        disagree,
                        values,
                        ..
                    } => GateEvent::Sync {
                        cmd_seq,
                        sync_seq,
                        quorum,
                        agree,
                        disagree,
                        values,
                    },
                };
                let is_change = matches!(event, GateEvent::Change(_));
                self.emit(event)?;
                if !is_change {
                    return Ok(());
                }
                let status = self.view.borrow().status.clone();
                let waiters = std::mem::take(&mut self.leader_waiters);
                for reply in waiters {
                    if leader_ready(&status) {
                        let _ = reply.send(Ok(()));
                    } else {
                        self.leader_waiters.push(reply);
                    }
                }
                Ok(())
            }
        } else {
            Err(Error::new(
                Code::RpcIllegal,
                "output has invalid destination",
            ))
        }
    }

    fn client_result(&mut self, value: Value) -> Result<()> {
        let client_id = local::field(&value, "clientId")
            .and_then(Value::as_u64)
            .filter(|id| *id >= 1)
            .ok_or_else(|| Error::new(Code::RpcIllegal, "client ack_err clientId is illegal"))?;
        let Some(client) = self.clients.get(&client_id) else {
            return Ok(());
        };
        // Malformed agreed output is fatal. Keep the caller pending until the
        // validated result can settle it, or shutdown rejects all pending work.
        let result = if local::kind(&value)? == "err" {
            Err(local::decode_value::<Error>(value)?)
        } else if client.drain {
            Ok(None)
        } else {
            let result: CommandResult = local::decode_value(value)?;
            result.validate(client.items)?;
            let values = result
                .results
                .into_iter()
                .map(|Outcome::Fulfilled(bytes)| bytes)
                .collect();
            Ok(Some((result.run, result.cmd_seq, values)))
        };
        let mut client = self
            .clients
            .remove(&client_id)
            .expect("validated client exists");
        if client.drain {
            if let Err(error) = result {
                self.drain_result = Some(Err(error.clone()));
                settle(&mut self.drain_waiters, Err(error));
            } else {
                self.drain_ready = true;
            }
        } else if let Some(reply) = client.reply.take() {
            let _ = reply.send(result.and_then(|r| {
                r.ok_or_else(|| Error::new(Code::MonsterIllegal, "command result missing"))
            }));
        }
        Ok(())
    }
    fn resolve_waiters(&mut self, event: &GateEvent) {
        let waits = std::mem::take(&mut *self.waiters.borrow_mut());
        for wait in waits {
            if wait.reply.is_closed() {
                continue;
            }
            if wait.kind != EventKind::Close && self.stopped() {
                let _ = wait.reply.send(Err(self.error()));
                continue;
            }
            if wait.kind != event.kind() {
                self.waiters.borrow_mut().push(wait);
                continue;
            }
            if let Some(wait) = self.resolve_waiter(wait, event) {
                self.waiters.borrow_mut().push(wait);
            }
        }
    }
    fn resolve_waiter(&mut self, mut wait: EventWait, event: &GateEvent) -> Option<EventWait> {
        if wait.reply.is_closed() {
            return None;
        }
        let result = guarded(|| (wait.condition)(event));
        self.observe_stop();
        if wait.kind != EventKind::Close && self.stopped() {
            let _ = wait.reply.send(Err(self.error()));
            return None;
        }
        match result {
            Ok(true) => {
                let _ = wait.reply.send(Ok(event.clone()));
                None
            }
            Err(error) => {
                let _ = wait.reply.send(Err(error));
                None
            }
            Ok(false) => Some(wait),
        }
    }
    fn ready_clock_run(&self) -> Result<Option<String>> {
        if self.stopped() || !self.view.borrow().open {
            return Ok(None);
        }
        let run = {
            let view = self.view.borrow();
            let Some(_) = view.status.leader.as_ref() else {
                return Ok(None);
            };
            let Some(run) = view.status.run.clone() else {
                return Ok(None);
            };
            run
        };
        let mono_ns = match self.clock_start.get() {
            Some(start) => match Instant::now().checked_duration_since(start) {
                Some(elapsed) => u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX),
                None => {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "Gate monotonic clock regressed",
                    ));
                }
            },
            None => 0,
        };
        match self.clock.borrow_mut().now(mono_ns, true) {
            Ok(Some(_)) => Ok(Some(run)),
            Ok(None) => Ok(None),
            Err(error) if error.code == Some(Code::MonsterIllegal) => Err(error),
            Err(_) => Ok(None),
        }
    }
    fn emit_clock(&mut self, run: String) -> Result<()> {
        if self.ready_clock_run()?.as_deref() != Some(run.as_str()) {
            return Ok(());
        }
        self.emit(GateEvent::Clock(run))
    }
    fn emit(&mut self, event: GateEvent) -> Result<()> {
        self.listeners.clone().emit(|(kind, listener)| {
            if *kind != event.kind() {
                return ControlFlow::Continue(());
            }
            let result = catch_unwind(AssertUnwindSafe(|| listener(&event)));
            self.observe_stop();
            if let Err(panic) = result {
                let error = panic_error(panic);
                if self.stopped() {
                    emit_error(&self.errors, &error);
                } else {
                    self.fatal(error);
                }
            }
            ControlFlow::Continue(())
        });
        self.resolve_waiters(&event);
        Ok(())
    }
}
fn guarded<T>(action: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(action)).unwrap_or_else(|panic| Err(panic_error(panic)))
}
fn closed() -> Error {
    Error::new(Code::NodeNotOpen, "node not open")
}
fn settle<T: Clone>(waiters: &mut Vec<Reply<T>>, result: Result<T>) {
    for waiter in waiters.drain(..) {
        let _ = waiter.send(result.clone());
    }
}
fn leader_ready(status: &Status) -> bool {
    status.state == State::Leader || (status.state == State::Follower && status.leader.is_some())
}

impl Drop for GateRunner {
    fn drop(&mut self) {
        // An aborted owner task must not leave its public handle looking alive.
        self.stop_with(closed());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn next_timems_rejects_regression_and_oversized_step() {
        let (_gate, mut runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions {
                local_timeout: Duration::from_millis(200),
                ..GateOptions::default()
            },
        )
        .unwrap();
        runner.append_timeout = Duration::from_millis(100);
        let start = Instant::now();
        runner.tick_count = 1;
        assert_eq!(runner.next_mono_at(start).unwrap(), (0, 0));
        runner.tick_count = 2;
        assert_eq!(
            runner
                .next_mono_at(start + Duration::from_millis(50))
                .unwrap(),
            (50, 50_000_000)
        );

        // Upper-bit SEU in timems must fail immediately on the next input rather than sticking.
        runner.timems |= 1u64 << 40;
        runner.tick_count = 3;
        let err = runner
            .next_mono_at(start + Duration::from_millis(60))
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));

        // Corrupt clock_start ahead of now must fail via checked_duration_since.
        runner.timems = 50;
        runner
            .clock_start
            .set(Some(start + Duration::from_millis(100)));
        runner.tick_count = 4;
        let err = runner.next_mono_at(start).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));

        // Oversized forward step (> max(10 * append_timeout, 2 * local_timeout) = 1000ms) fails.
        runner.clock_start.set(Some(start));
        runner.timems = 50;
        runner.tick_count = 5;
        let err = runner
            .next_mono_at(start + Duration::from_millis(1051))
            .unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterIllegal));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn await_event_enforces_max_waiters_for_non_close_events() {
        let (mut gate, _runner) = Gate::new(
            "a",
            vec!["a".into(), "b".into(), "c".into()],
            Box::new(|_, _| Ok(())),
            Box::new(|_, _| Ok(())),
            GateOptions::default(),
        )
        .unwrap();
        gate.max_waiters = 2;
        gate.view.borrow_mut().open = true;
        let first = gate.await_event(EventKind::Change, |_| Ok(false));
        let _second = gate.await_event(EventKind::Commit, |_| Ok(false));
        let err = gate
            .await_event(EventKind::Cmd, |_| Ok(false))
            .await
            .unwrap_err();
        assert_eq!(err.code, Some(Code::SendError));
        assert_eq!(err.message, "Gate waiter capacity is exhausted");
        drop(first);
        let _replacement = gate.await_event(EventKind::Sync, |_| Ok(false));
        assert_eq!(gate.waiters.borrow().len(), 2);
    }
}
