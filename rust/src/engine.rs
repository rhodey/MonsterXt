//! Synchronous protocol state owned by one Proc. All work borrows the Proc's
//! executor, transaction, and output buffers for one ordered input.
use crate::wire::Digest;
use crate::{
    clock::{DEFAULT_CLOCK_SYNC_INTERVAL, ProcClock},
    error::{Code, Error, Result},
    executor::{Executor, TimerId},
    log::LogRow,
    protocol::{self, ApplyCompletion, CommandResult, Hash, Outcome, State, Status},
    random::Random,
    repair::{
        db1::RepairDb1,
        engine::{RepairState, RepairTask},
        types::RepairOptions,
    },
    rpc::{ClientReply, Diagnostic, Output, OutputMessage, ReplyFields, Rpc},
    storage::ProtocolStore,
};
use bytes::Bytes;
use std::{
    collections::{BTreeMap, BTreeSet, VecDeque},
    time::Duration,
};

pub(crate) fn duration_ms(value: Duration, min_ms: u64, message: &str) -> Result<u64> {
    if !value.subsec_nanos().is_multiple_of(1_000_000) {
        return Err(Error::new(Code::ArgumentIllegal, message));
    }
    u64::try_from(value.as_millis())
        .ok()
        .filter(|&ms| ms >= min_ms && ms <= i64::MAX as u64)
        .ok_or_else(|| Error::new(Code::ArgumentIllegal, message))
}

pub(crate) fn to_ms(value: Duration) -> u64 {
    u64::try_from(value.as_millis()).unwrap_or(u64::MAX)
}

#[derive(Clone, Debug)]
pub struct Options {
    pub election_timeout: Duration,
    pub append_timeout: Duration,
    pub rpc_max: usize,
    pub rpc_max_bytes: usize,
    pub quorum: Option<usize>,
    pub keep: Option<Retention>,
    pub repair: RepairOptions,
    pub clock_sync_interval: Duration,
}
#[derive(Clone, Copy, Debug)]
pub struct Retention {
    pub target: i64,
    pub trigger: i64,
}
impl Default for Retention {
    fn default() -> Self {
        Self {
            target: 1_000,
            trigger: 1_500,
        }
    }
}
const DEFAULT_RPL_MAX: usize = 1024;
const DEFAULT_RPL_MAX_BYTES: usize = 32 * 1024 * 1024;

impl Default for Options {
    fn default() -> Self {
        Self {
            election_timeout: Duration::from_millis(100),
            append_timeout: Duration::from_millis(300),
            rpc_max: DEFAULT_RPL_MAX,
            rpc_max_bytes: DEFAULT_RPL_MAX_BYTES,
            quorum: None,
            keep: Some(Retention::default()),
            repair: RepairOptions::default(),
            clock_sync_interval: DEFAULT_CLOCK_SYNC_INTERVAL,
        }
    }
}
impl Options {
    pub(crate) fn election_timeout_ms(&self) -> u64 {
        to_ms(self.election_timeout)
    }
    pub(crate) fn append_timeout_ms(&self) -> u64 {
        to_ms(self.append_timeout)
    }
    pub(crate) fn repair_timeout_ms(&self) -> u64 {
        to_ms(self.repair.timeout)
    }
    pub(crate) fn clock_sync_interval_ms(&self) -> u64 {
        to_ms(self.clock_sync_interval)
    }
    pub fn validate(&self) -> Result<()> {
        self.repair.validate()?;
        duration_ms(self.election_timeout, 10, "electionTimeout is illegal")?;
        duration_ms(self.append_timeout, 1, "appendTimeout is illegal")?;
        if !self.clock_sync_interval.is_zero() {
            duration_ms(self.clock_sync_interval, 1, "clockSyncInterval is illegal")?;
        }
        if self.rpc_max == 0 || self.rpc_max > i64::MAX as usize {
            return Err(Error::new(Code::ArgumentIllegal, "rpcMax is illegal"));
        }
        if self.rpc_max_bytes == 0 {
            return Err(Error::new(Code::ArgumentIllegal, "rpcMaxBytes is illegal"));
        }
        if self
            .keep
            .is_some_and(|k| k.target != 0 && (k.target < 2 || k.target >= k.trigger))
        {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "keepTarget must be >= 2 and < keepTrigger",
            ));
        }
        Ok(())
    }
}

pub struct Context<'a> {
    pub store: &'a mut ProtocolStore,
    pub repair1: &'a mut RepairDb1,
    pub executor: &'a mut Executor<Task>,
    pub outputs: &'a mut Vec<Output>,
    pub diagnostics: &'a mut Vec<Diagnostic>,
    pub tick_count: i64,
    pub mono_ns: u64,
}

#[derive(Clone, Debug)]
pub enum Task {
    Start {
        module_hash: Hash,
        ram_hash: Hash,
    },
    Tick,
    Sample {
        data: Bytes,
    },
    ClockProbe,
    Receive {
        from: String,
        message: crate::Value,
    },
    Peer(Box<crate::peer::Incoming>),
    Submit {
        client_id: u64,
        items: Vec<Bytes>,
    },
    Drain {
        client_id: u64,
    },
    Apply(ApplyCompletion),
    ApplyError {
        cid: u64,
        tick_count: i64,
        error: Error,
    },
    Repair(RepairTask),
    Election,
    Heartbeat,
    NotifyCommit {
        seq: i64,
    },
    ApplyReady,
    PumpLeader,
    Decide,
    AskOutcomes,
    DecisionTimeout {
        id: u64,
    },
    VoteRetry,
    ReadyChanged,
    Resend {
        to: String,
        id: u64,
        cid: u64,
    },
    Replicate {
        to: String,
        id: u64,
    },
    RetryReplicate {
        to: String,
        id: u64,
    },
    RequestTimeout {
        cid: u64,
    },
    RequestComplete {
        request: Box<PendingRequest>,
        error: Option<Error>,
        reply: Option<Box<Rpc>>,
    },
    AppendTimeout {
        id: u64,
    },
    AppendComplete {
        kind: AppendKind,
        error: Option<Error>,
    },
    RetryNoop {
        term: i64,
    },
}

#[derive(Clone, Debug)]
pub enum RequestKind {
    Heartbeat {
        to: String,
        id: u64,
        term: i64,
        cid: u64,
    },
    Replication {
        to: String,
        id: u64,
        term: i64,
        begin: i64,
        seq_p: i64,
        matched: i64,
    },
    Repair(RepairTask),
    Forward {
        request: CommandRequest,
    },
}
#[derive(Clone, Debug)]
pub struct PendingRequest {
    pub(crate) to: String,
    pub(crate) timer: TimerId,
    pub(crate) kind: RequestKind,
    pub(crate) timeout: Error,
    pub(crate) message: Rpc,
}
#[derive(Clone, Debug)]
pub enum AppendKind {
    Command { id: u64 },
    RepairBegin { id: u64 },
    Noop { term: i64 },
}
#[derive(Clone, Debug)]
pub(crate) enum CallTarget {
    Local(u64),
    Remote { to: String, cid: u64 },
}
#[derive(Clone, Debug)]
pub struct CommandRequest {
    pub(crate) target: CallTarget,
    pub(crate) items: Vec<Bytes>,
    pub(crate) replied: bool,
}
#[derive(Clone, Debug)]
pub(crate) struct AppendWaiter {
    pub seq: i64,
    pub timer: TimerId,
    pub kind: AppendKind,
}
#[derive(Clone, Debug)]
pub(crate) struct Replication {
    pub id: u64,
    pub term: i64,
    pub next_index: i64,
    pub match_index: i64,
    pub cid: Option<u64>,
    pub retry_timer: Option<TimerId>,
    pub cancelled: bool,
    pub heartbeat_cids: BTreeSet<u64>,
}
#[derive(Clone, Debug, PartialEq)]
pub(crate) enum Phase {
    Cmd,
    Decision,
    Sync,
}
#[derive(Clone, Debug)]
pub(crate) struct LeaderCommand {
    pub id: u64,
    pub term: i64,
    pub request: Option<CommandRequest>,
    pub cmd_seq: i64,
    pub outcomes: Option<Vec<Outcome>>,
    pub phase: Phase,
    pub sync_seq: Option<i64>,
}
#[derive(Clone, Debug)]
pub(crate) struct PendingCommand {
    pub seq: i64,
    pub digest: Digest,
    pub values: Option<Vec<Bytes>>,
}
#[derive(Clone, Debug)]
pub(crate) struct PendingApply {
    pub cid: u64,
    pub run: String,
    pub seq: i64,
    pub hash: Digest,
    pub tick_count: i64,
    pub count: usize,
}

pub struct Engine {
    pub id: String,
    pub nodes: Vec<String>,
    pub quorum: usize,
    pub state: State,
    pub leader: Option<String>,
    pub term: i64,
    pub commit_seq: i64,
    pub commit_term: i64,
    pub run: Option<String>,
    pub ready: bool,
    pub repair_needed: bool,
    pub run_active: bool,
    pub(crate) module_hash: Hash,
    pub(crate) ram_hash: Hash,
    pub(crate) admitted: BTreeSet<String>,
    pub(crate) vote_cid: Option<u64>,
    pub(crate) vote_timer: Option<TimerId>,
    pub(crate) decision_timer: Option<TimerId>,
    pub(crate) failed_reports: BTreeSet<String>,
    pub applied_seq: i64,
    pub(crate) opts: Options,
    pub(crate) random: Random,
    pub(crate) next_cid: u64,
    pub(crate) next_local_cid: u64,
    pub(crate) voted_for: Option<String>,
    pub(crate) requests: BTreeMap<u64, PendingRequest>,
    pub(crate) replication: BTreeMap<String, Replication>,
    pub(crate) append_waiters: BTreeMap<u64, AppendWaiter>,
    pub(crate) pongs: BTreeMap<String, u64>,
    pub(crate) votes: BTreeSet<String>,
    pub(crate) election_timer: Option<TimerId>,
    pub(crate) heartbeat_timer: Option<TimerId>,
    pub(crate) last_change: Option<Status>,
    pub(crate) stopped: bool,
    pub(crate) next_operation: u64,
    pub(crate) repair_state: i64,
    pub(crate) pending_command: Option<PendingCommand>,
    pub(crate) pending_apply: Option<PendingApply>,
    pub(crate) reports: BTreeMap<String, Digest>,
    pub(crate) commands: VecDeque<CommandRequest>,
    pub(crate) leader_command: Option<LeaderCommand>,
    pub(crate) report_timer: Option<TimerId>,
    pub(crate) draining: bool,
    pub(crate) drain_requests: Vec<u64>,
    pub(crate) fatal_error: Option<Error>,
    pub(crate) max_commands: usize,
    pub(crate) max_requests: usize,
    pub(crate) repair: RepairState,
    pub(crate) clock: ProcClock,
}

impl Engine {
    pub fn new(
        id: String,
        nodes: Vec<String>,
        seed: [u8; 16],
        mut opts: Options,
        store: &ProtocolStore,
    ) -> Result<Self> {
        opts.validate()?;
        let max_commands = protocol::env_positive_usize("XT_MAX_COMMANDS", 1024)?;
        let max_requests = protocol::env_positive_usize("XT_MAX_REQUESTS", 1024)?;
        opts.keep = opts.keep.filter(|keep| keep.target != 0);

        let (nodes, quorum) = protocol::membership(&id, nodes, opts.quorum)?;
        let clock = ProcClock::new(
            id.clone(),
            quorum,
            opts.election_timeout_ms(),
            opts.clock_sync_interval_ms(),
        );
        let meta = store.load()?;
        let commit_seq = meta.applied_seq;
        let pending_command = meta.pending_cmd_seq.map(|seq| PendingCommand {
            seq,
            digest: meta.applied_local_digest.expect("validated metadata"),
            values: None,
        });
        let mut random = Random::new(seed)?;
        let next_cid = random.int(1, u32::MAX as u64)?;
        Ok(Self {
            id,
            nodes,
            quorum,
            state: State::Follower,
            leader: None,
            term: store.log.election.term,
            voted_for: store.log.election.voted_for.clone(),
            commit_seq,
            commit_term: -1,
            run: None,
            ready: false,
            run_active: false,
            repair_needed: false,
            module_hash: [0; 16],
            ram_hash: [0; 16],
            admitted: Default::default(),
            vote_timer: None,
            vote_cid: None,
            decision_timer: None,
            failed_reports: Default::default(),
            applied_seq: commit_seq,
            opts,
            random,
            next_cid,
            next_local_cid: 2,
            requests: BTreeMap::new(),
            replication: BTreeMap::new(),
            append_waiters: BTreeMap::new(),
            pongs: BTreeMap::new(),
            votes: BTreeSet::new(),
            election_timer: None,
            heartbeat_timer: None,
            last_change: None,
            stopped: false,
            next_operation: 0,
            repair_state: meta.repair_state,
            pending_command,
            pending_apply: None,
            reports: BTreeMap::new(),
            commands: VecDeque::new(),
            leader_command: None,
            report_timer: None,
            draining: false,
            drain_requests: Vec::new(),
            fatal_error: None,
            max_commands,
            max_requests,
            repair: RepairState::default(),
            clock,
        })
    }
    pub fn fatal_error(&self) -> Option<&Error> {
        self.fatal_error.as_ref()
    }
    pub fn is_stopped(&self) -> bool {
        self.stopped
    }
    pub fn stop(&mut self) {
        self.stopped = true;
        self.requests.clear();
        self.append_waiters.clear();
        self.replication.clear();
        self.repair = RepairState::default();
        self.clock.clear_on_stop();
    }
    pub(crate) fn next_rpc_cid(&mut self) -> u64 {
        let cid = self.next_cid;
        self.next_cid = if cid == u64::MAX { 1 } else { cid + 1 };
        cid
    }
    pub(crate) fn next_local_cid(&mut self) -> u64 {
        let cid = self.next_local_cid;
        self.next_local_cid = if cid >= u64::MAX - 1 { 2 } else { cid + 2 };
        cid
    }
    pub(crate) fn operation(&mut self) -> Result<u64> {
        self.next_operation = self
            .next_operation
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "operation identifier overflow"))?;
        Ok(self.next_operation)
    }
    pub(crate) fn retryms(&self) -> u64 {
        self.opts.election_timeout_ms().div_ceil(10).max(2)
    }
    pub(crate) fn rpc_timeout(&self) -> u64 {
        let timeout = self.opts.election_timeout_ms();
        (timeout / 10) * 3 + ((timeout % 10) * 3).div_ceil(10)
    }
    pub(crate) fn entry(&self, ctx: &Context<'_>, seq: i64) -> Result<Option<LogRow>> {
        if seq < 0 || seq > ctx.store.log.seq || seq < ctx.store.log.begin {
            return Ok(None);
        }
        Ok(ctx.store.log.range(seq, seq, 1)?.into_iter().next())
    }
    pub fn followers(&self, now: u64) -> Vec<String> {
        if self.state != State::Leader {
            return Vec::new();
        }
        self.nodes
            .iter()
            .filter(|id| {
                *id != &self.id
                    && self
                        .pongs
                        .get(*id)
                        .is_some_and(|at| now.saturating_sub(*at) < self.opts.election_timeout_ms())
            })
            .cloned()
            .collect()
    }
    pub fn status(&self, ctx: &Context<'_>) -> Status {
        Status {
            state: self.state.clone(),
            leader: self.leader.clone(),
            term: self.term,
            seq: ctx.store.log.seq,
            commit_seq: self.commit_seq,
            run: self.run.clone(),
            followers: self.followers(ctx.executor.timems()),
        }
    }
    pub fn change(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let status = self.status(ctx);
        if self.last_change.as_ref() != Some(&status) {
            ctx.outputs.push(Output {
                to: "gate".into(),
                message: OutputMessage::Event(protocol::Event::Change {
                    status: status.clone(),
                }),
            });
            self.last_change = Some(status.clone());
            if !self.stopped && self.fatal_error.is_none() {
                let actions =
                    self.clock
                        .on_status(&status, ctx.mono_ns, ctx.executor, Task::ClockProbe)?;
                self.apply_clock_actions(ctx, actions);
            }
        }
        Ok(())
    }
    pub(crate) fn event(&self, ctx: &mut Context<'_>, event: protocol::Event) {
        ctx.outputs.push(Output {
            to: "gate".into(),
            message: OutputMessage::Event(event),
        });
    }
    pub(crate) fn warn(&self, ctx: &mut Context<'_>, error: Error) {
        ctx.diagnostics.push(Diagnostic::Warn(error));
    }
    pub(crate) fn rpc_error(
        &mut self,
        ctx: &mut Context<'_>,
        to: String,
        cid: u64,
        mut error: Error,
        log_seq: Option<i64>,
    ) {
        error.stack = None;
        self.send(
            ctx,
            to,
            Rpc::Err {
                cid,
                term: self.term,
                error,
                log_seq,
            },
        );
    }
    pub(crate) fn reply(
        &mut self,
        ctx: &mut Context<'_>,
        request: &mut CommandRequest,
        error: Option<Error>,
        seq: i64,
        outcomes: Option<Vec<Outcome>>,
    ) {
        if request.replied {
            return;
        }
        request.replied = true;
        match &request.target {
            CallTarget::Local(client_id) => {
                let reply = match error {
                    Some(mut error) => {
                        error.stack = None;
                        ClientReply::Err {
                            client_id: *client_id,
                            error,
                        }
                    }
                    None => ClientReply::Ack {
                        client_id: *client_id,
                        result: Some(CommandResult {
                            run: self.run.clone().expect("active run"),
                            cmd_seq: seq,
                            results: outcomes.unwrap_or_default(),
                        }),
                    },
                };
                ctx.outputs.push(Output {
                    to: "gate".into(),
                    message: OutputMessage::Client(reply),
                });
            }
            CallTarget::Remote { to, cid } => {
                if let Some(error) = error {
                    self.rpc_error(ctx, to.clone(), *cid, error, None);
                } else {
                    self.send(
                        ctx,
                        to.clone(),
                        Rpc::Ack {
                            cid: *cid,
                            term: self.term,
                            fields: ReplyFields {
                                cmd_seq: Some(seq),
                                results: outcomes,
                                ..Default::default()
                            },
                        },
                    );
                }
            }
        }
    }
    pub fn dispatch(&mut self, task: Task, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped || self.fatal_error.is_some() {
            return Ok(());
        }
        match task {
            Task::Start {
                module_hash,
                ram_hash,
            } => self.start(ctx, module_hash, ram_hash),
            Task::Tick => Ok(()),
            Task::Sample { data } => {
                if let Some(envelope) = self.clock.stamp_sample(data, ctx.mono_ns)? {
                    ctx.outputs.push(Output {
                        to: envelope.to.clone(),
                        message: OutputMessage::Sample(envelope),
                    });
                }
                Ok(())
            }
            Task::ClockProbe => {
                if let Some(action) =
                    self.clock
                        .probe(ctx.mono_ns, ctx.executor, Task::ClockProbe)?
                {
                    self.apply_clock_actions(ctx, vec![action]);
                }
                Ok(())
            }
            Task::Receive { from, message } => {
                if from == self.id
                    || !self.nodes.contains(&from)
                    || crate::rpc::field(&message, "from").and_then(crate::Value::as_str)
                        != Some(&from)
                {
                    return Ok(());
                }
                match crate::peer::Incoming::named(&self.id, from, message) {
                    Ok(packet) => self.receive(ctx, packet),
                    Err(error) => {
                        self.warn(ctx, error);
                        Ok(())
                    }
                }
            }
            Task::Peer(packet) => self.receive(ctx, *packet),
            Task::Submit { client_id, items } => self.submit(ctx, client_id, items),
            Task::Drain { client_id } => self.drain(ctx, client_id),
            Task::Apply(reply) => self.receive_apply(ctx, reply),
            Task::ApplyError {
                cid,
                tick_count,
                error,
            } => self.receive_apply_error(ctx, cid, tick_count, error),
            Task::Repair(task) => self.repair_task(ctx, task),
            Task::Election => {
                self.vote_self(ctx)?;
                self.reset_election(ctx)?;
                Ok(())
            }
            Task::Heartbeat => self.heartbeat(ctx),
            Task::NotifyCommit { seq } => self.notify_commit(ctx, seq),
            Task::ApplyReady => self.apply_ready(ctx),
            Task::PumpLeader => self.pump_leader(ctx),
            Task::Decide => self.decide(ctx),
            Task::AskOutcomes => {
                self.ask_outcomes(ctx);
                Ok(())
            }
            Task::DecisionTimeout { id } => {
                if self
                    .leader_command
                    .as_ref()
                    .is_some_and(|c| c.id == id && c.phase == Phase::Decision)
                {
                    self.fatal(
                        ctx,
                        Error::new(Code::RepairOutcomeTimeout, "command outcome timeout"),
                    );
                }
                Ok(())
            }
            Task::VoteRetry => {
                self.ask_votes(ctx);
                Ok(())
            }
            Task::ReadyChanged => self.ready_changed(ctx),
            Task::Resend { to, id, cid } => {
                if self
                    .replication
                    .get(&to)
                    .is_some_and(|s| s.id == id && s.cid == Some(cid))
                    && let Some(req) = self.requests.get(&cid)
                {
                    self.send(ctx, to, req.message.clone());
                }
                Ok(())
            }
            Task::Replicate { to, id } => self.replicate(ctx, &to, id),
            Task::RetryReplicate { to, id } => {
                if let Some(state) = self.replication.get_mut(&to).filter(|s| s.id == id) {
                    state.retry_timer = None;
                }
                self.replicate(ctx, &to, id)
            }
            Task::RequestTimeout { cid } => {
                if let Some(request) = self.requests.remove(&cid) {
                    let error = request.timeout.clone();
                    self.request_complete(ctx, request, Some(error), None)?;
                }
                Ok(())
            }
            Task::RequestComplete {
                request,
                error,
                reply,
            } => self.request_complete(ctx, *request, error, reply.map(|rpc| *rpc)),
            Task::AppendTimeout { id } => {
                self.finish_append(
                    ctx,
                    id,
                    Some(Error::new(Code::AppendTimeout, "quorum append timeout")),
                );
                Ok(())
            }
            Task::AppendComplete { kind, error } => self.append_complete(ctx, kind, error),
            Task::RetryNoop { term } => {
                if self.state == State::Leader && self.term == term {
                    self.append_noop(ctx)?;
                }
                Ok(())
            }
        }
    }
}
