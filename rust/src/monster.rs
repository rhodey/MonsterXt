//! Command execution and outcome agreement layered on the ordered Raft log.
use crate::wire::Digest;
use crate::{
    engine::*,
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, Entry, Event, Execute, Hash, State, command_bytes},
    rpc::{ApplyRequest, ClientReply, Output, OutputMessage, Rpc},
    storage, wire,
};
use bytes::Bytes;
use rusqlite::{Params, params};

pub(crate) const REPAIR_NONE: i64 = 0;
const REPAIR_NO_REPL: i64 = Code::RepairNoRepl.number();
const REPAIR_NO_QUORUM: i64 = Code::RepairNoQuorum.number();
const REPAIR_OUTSIDE: i64 = Code::RepairOutside.number();

impl Engine {
    pub(crate) fn apply_clock_actions(
        &mut self,
        ctx: &mut Context<'_>,
        actions: Vec<crate::clock::ClockAction>,
    ) {
        use crate::clock::ClockAction;
        for action in actions {
            match action {
                ClockAction::Send(to, rpc) => self.send(ctx, to, rpc),
                ClockAction::Lease(lease) => ctx.outputs.push(Output {
                    to: "gate".into(),
                    message: OutputMessage::Notice(crate::rpc::GateNotice::ClockLease(lease)),
                }),
                ClockAction::Clear => ctx.outputs.push(Output {
                    to: "gate".into(),
                    message: OutputMessage::Notice(crate::rpc::GateNotice::ClockClear),
                }),
                ClockAction::Fatal(error) => self.fatal(ctx, error),
            }
        }
    }
    fn repair_error(&self, state: Option<i64>) -> Error {
        Error::new(
            Code::from_number(state.unwrap_or(self.repair_state)),
            "repair required",
        )
    }
    fn available(&self) -> Result<()> {
        if self.repair_state != REPAIR_NONE {
            return Err(self.repair_error(None));
        }
        if self.repair_needed {
            return Err(Error::new(Code::NoLeader, "node needs repair"));
        }
        if self.draining {
            return Err(Error::new(Code::Draining, "commands are draining"));
        }
        Ok(())
    }
    pub(crate) fn fatal(&mut self, ctx: &mut Context<'_>, error: Error) {
        if self.fatal_error.is_none() {
            self.fatal_error = Some(error);
            ctx.executor.clear();
        }
    }
    pub(crate) fn write_one(
        &self,
        ctx: &Context<'_>,
        sql: &str,
        args: impl Params,
        context: &str,
    ) -> Result<()> {
        let count = ctx
            .store
            .db()?
            .prepare_cached(sql)?
            .execute(args)
            .map_err(|e| Error::from(e).context(format!("DB1 {context} ")))?;
        if count != 1 {
            return Err(Error::new(
                Code::SqliteError,
                format!("DB1 {context} update count not one"),
            ));
        }
        Ok(())
    }
    pub(crate) fn advance_applied(
        &mut self,
        ctx: &mut Context<'_>,
        seq: i64,
        hash: Digest,
    ) -> Result<()> {
        self.write_one(
            ctx,
            "UPDATE monsterft_meta SET applied_seq=?, applied_entry_hash=? WHERE id=1",
            params![seq, hash.as_slice()],
            "advance applied",
        )?;
        self.applied_seq = seq;
        Ok(())
    }
    fn prune(&self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(keep) = self.opts.keep else {
            return Ok(());
        };
        if ctx.store.log.begin < 0
            || self.pending_command.is_some()
            || i128::from(self.applied_seq) - i128::from(ctx.store.log.begin) + 1
                < i128::from(keep.trigger)
        {
            return Ok(());
        }
        ctx.store
            .db()?
            .prepare_cached("DELETE FROM raft_log WHERE seq < ?")?
            .execute([self.applied_seq - keep.target + 1])?;
        ctx.store.log.read_head()?;
        Ok(())
    }
    pub(crate) fn start(
        &mut self,
        ctx: &mut Context<'_>,
        module_hash: Hash,
        ram_hash: Hash,
    ) -> Result<()> {
        if self.repair_state != REPAIR_NONE {
            self.fatal(ctx, self.repair_error(None));
            return Ok(());
        }
        self.module_hash = module_hash;
        self.ram_hash = ram_hash;
        self.prune(ctx)?;
        self.reset_election(ctx)
    }
    pub(crate) fn protocol_failure(
        &mut self,
        ctx: &mut Context<'_>,
        id: u64,
        error: Error,
    ) -> Result<()> {
        if self.leader_command.as_ref().is_none_or(|c| c.id != id) {
            return Ok(());
        }
        let mut command = self.leader_command.take().expect("identity checked");
        if command.request.as_ref().is_none_or(|r| r.replied) {
            self.warn(ctx, error.clone());
        }
        if let Some(request) = &mut command.request {
            self.reply(ctx, request, Some(error), -1, None);
        }
        let step_down = self.state == State::Leader && self.term == command.term;
        self.leader_command = Some(command);
        if step_down {
            self.follower(ctx, None, true)?
        }
        Ok(())
    }
    pub(crate) fn replication_cancelled(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        self.write_one(
            ctx,
            "UPDATE monsterft_meta SET repair_state=? WHERE id=1",
            [REPAIR_NO_REPL],
            "write repair",
        )?;
        self.repair_state = REPAIR_NO_REPL;
        self.fatal(ctx, self.repair_error(None));
        Ok(())
    }
    fn next_command(&mut self) -> Option<CommandRequest> {
        if self.draining || self.repair.blocks_commands() {
            return None;
        }
        self.commands.pop_front()
    }
    fn finish_drain(&mut self, ctx: &mut Context<'_>) -> bool {
        if !self.draining || self.pending_apply.is_some() || self.pending_command.is_some() {
            return false;
        }
        for client_id in std::mem::take(&mut self.drain_requests) {
            ctx.outputs.push(Output {
                to: "gate".into(),
                message: OutputMessage::Client(ClientReply::Ack {
                    client_id,
                    result: None,
                }),
            });
        }
        true
    }
    pub(crate) fn drain(&mut self, ctx: &mut Context<'_>, client_id: u64) -> Result<()> {
        self.draining = true;

        self.drain_requests.push(client_id);
        while let Some(mut request) = self.commands.pop_front() {
            self.reply(
                ctx,
                &mut request,
                Some(Error::new(Code::Draining, "commands are draining")),
                -1,
                None,
            );
        }
        self.finish_drain(ctx);
        Ok(())
    }
    fn execute(&mut self, ctx: &mut Context<'_>, seq: i64, hash: Digest, items: Vec<Bytes>) {
        let cid = self.next_local_cid();
        let run = self.run.clone().expect("active run");
        self.reports.clear();
        self.failed_reports.clear();
        self.pending_apply = Some(PendingApply {
            cid,
            run: run.clone(),
            seq,
            hash,
            tick_count: ctx.tick_count,
            count: items.len(),
        });
        ctx.outputs.push(Output {
            to: "apply".into(),
            message: OutputMessage::Apply(ApplyRequest::Execute {
                execute: Execute {
                    cid,
                    tick_count: ctx.tick_count,
                    run,
                    seq,
                    entry_hash: hash,
                    items,
                },
            }),
        });
    }
    fn apply_sync(
        &mut self,
        ctx: &mut Context<'_>,
        entry: Entry,
        seq: i64,
        hash: Digest,
    ) -> Result<()> {
        entry.validate(&self.nodes, self.quorum, seq)?;
        let Entry::Sync {
            cmd_seq,
            quorum,
            ref agree,
            ref disagree,
            digest,
        } = entry
        else {
            return Err(Error::new(Code::MonsterCorrupt, "decision is not SYNC"));
        };
        let (pending_seq, repair) = {
            let command = self
                .pending_command
                .as_ref()
                .filter(|c| c.seq == cmd_seq)
                .ok_or_else(|| Error::new(Code::MonsterCorrupt, "SYNC entry is missing CMD"))?;
            let repair = if !quorum {
                REPAIR_NO_QUORUM
            } else {
                let matches = digest == command.digest;
                if agree.contains(&self.id) && !matches {
                    return Err(Error::new(
                        Code::MonsterCorrupt,
                        "SYNC agree contradicts local digest",
                    ));
                }
                if disagree.contains(&self.id) && matches {
                    return Err(Error::new(
                        Code::MonsterCorrupt,
                        "SYNC disagree contradicts local digest",
                    ));
                }
                if matches { REPAIR_NONE } else { REPAIR_OUTSIDE }
            };
            (command.seq, repair)
        };
        self.write_one(ctx, "UPDATE monsterft_meta SET pending_cmd_seq=NULL,applied_seq=?,applied_entry_hash=?,repair_state=? WHERE id=1 AND pending_cmd_seq=?",params![seq,hash.as_slice(),repair,pending_seq],"write CMD decision")?;
        let command = self.pending_command.take().unwrap();
        let values = if repair == REPAIR_NONE {
            command.values
        } else {
            None
        };
        self.applied_seq = seq;
        self.repair_state = repair;
        self.reports.clear();
        self.failed_reports.clear();
        self.event(
            ctx,
            Event::Sync {
                status: self.status(ctx),
                cmd_seq,
                sync_seq: seq,
                quorum,
                agree: agree.clone(),
                disagree: disagree.clone(),
                values,
            },
        );
        if repair != REPAIR_NONE {
            self.fatal(ctx, self.repair_error(None));
        }
        Ok(())
    }
    fn remember_report(&mut self, ctx: &mut Context<'_>, from: String, digest: Digest) {
        if !self.failed_reports.contains(&from) {
            self.reports.entry(from).or_insert(digest);
        }
        if self
            .leader_command
            .as_ref()
            .is_some_and(|c| c.phase == Phase::Decision)
        {
            ctx.executor.enqueue(Task::Decide);
        }
    }
    fn announce_outcome(&mut self, ctx: &mut Context<'_>) {
        let Some((seq, digest)) = self.pending_command.as_ref().map(|c| (c.seq, c.digest)) else {
            return;
        };
        if self.state == State::Leader {
            self.remember_report(ctx, self.id.clone(), digest);
        } else if let Some(leader) = &self.leader {
            self.send(
                ctx,
                leader.clone(),
                Rpc::MonsterOutcome {
                    cmd_seq: seq,
                    digest,
                },
            );
        }
    }
    fn append_command(
        &mut self,
        ctx: &mut Context<'_>,
        request: CommandRequest,
        sync: Option<Entry>,
    ) -> Result<()> {
        let mut entries = Vec::new();
        if let Some(sync) = sync {
            entries.push(wire::encode_payload(&sync)?);
        }
        let id = self.operation()?;
        let previous_seq = ctx
            .store
            .log
            .seq
            .checked_add(entries.len() as i64)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "CMD sequence overflow"))?;
        let match_index = self
            .nodes
            .iter()
            .map(|node| {
                if node == &self.id {
                    previous_seq
                } else {
                    self.replication.get(node).map_or(-1, |s| s.match_index)
                }
            })
            .collect();
        entries.push(wire::encode_payload(&Entry::Cmd {
            items: request.items.clone(),
            match_index,
        })?);
        self.leader_command = Some(LeaderCommand {
            id,
            term: self.term,
            request: Some(request),
            cmd_seq: -1,
            outcomes: None,
            phase: Phase::Cmd,
            sync_seq: None,
        });
        self.run_active = true;
        let seq = self.append_entries(ctx, entries, AppendKind::Command { id })?;
        self.leader_command
            .as_mut()
            .expect("command assigned synchronously")
            .cmd_seq = seq;
        Ok(())
    }
    pub(crate) fn decide(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(command) = self.leader_command.as_ref() else {
            return Ok(());
        };
        if command.phase != Phase::Decision
            || self.state != State::Leader
            || self.term != command.term
        {
            return Ok(());
        }
        let cmd_seq = command.cmd_seq;
        let digest = self
            .pending_command
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "decision has no pending CMD"))?
            .digest;
        let agree: Vec<_> = self
            .reports
            .iter()
            .filter(|(_, h)| **h == digest)
            .map(|(id, _)| id.clone())
            .collect();
        if agree.len() < self.quorum {
            let missing = self.nodes.len() - self.reports.len() - self.failed_reports.len();
            if agree.len() + missing < self.quorum {
                self.fatal(ctx, self.repair_error(Some(REPAIR_NO_QUORUM)));
            }
            return Ok(());
        }
        for timer in [self.report_timer.take(), self.decision_timer.take()]
            .into_iter()
            .flatten()
        {
            ctx.executor.cancel(timer)
        }
        let mut disagree: Vec<_> = self
            .reports
            .iter()
            .filter(|(_, h)| **h != digest)
            .map(|(id, _)| id.clone())
            .chain(self.failed_reports.iter().cloned())
            .collect();
        disagree.sort();
        let sync = Entry::Sync {
            cmd_seq,
            quorum: true,
            digest,
            agree,
            disagree,
        };
        let mut command = self.leader_command.take().unwrap();
        if let Some(request) = &mut command.request {
            self.reply(ctx, request, None, cmd_seq, command.outcomes.take());
        }
        self.leader_command = Some(command);
        if let Some(command) = self.next_command() {
            return self.append_command(ctx, command, Some(sync));
        }
        let command = self.leader_command.as_mut().unwrap();
        command.phase = Phase::Sync;
        command.sync_seq = None;
        let id = command.id;
        let seq = self.append_entries(
            ctx,
            vec![wire::encode_payload(&sync)?],
            AppendKind::Command { id },
        )?;
        self.leader_command.as_mut().unwrap().sync_seq = Some(seq);
        Ok(())
    }
    pub(crate) fn ask_outcomes(&mut self, ctx: &mut Context<'_>) {
        if self.state != State::Leader {
            return;
        }
        let Some(command) = self
            .leader_command
            .as_ref()
            .filter(|c| c.phase == Phase::Decision)
        else {
            return;
        };
        let seq = command.cmd_seq;
        for to in self.nodes.clone() {
            if to != self.id && !self.reports.contains_key(&to) {
                self.send(ctx, to.clone(), Rpc::MonsterOutcomeRequest { cmd_seq: seq });
            }
        }
    }
    fn await_decision(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let digest = self
            .pending_command
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "decision has no pending CMD"))?
            .digest;
        self.remember_report(ctx, self.id.clone(), digest);
        self.decide(ctx)?;
        let Some(command) = self
            .leader_command
            .as_ref()
            .filter(|c| c.phase == Phase::Decision)
        else {
            return Ok(());
        };
        // An inherited CMD has no caller; its followers may have already announced.
        let id = command.id;
        if command.request.is_none() {
            self.ask_outcomes(ctx);
        }
        if let Some(timer) = self.report_timer.take() {
            ctx.executor.cancel(timer);
        }
        self.decision_timer = Some(ctx.executor.after(
            self.opts.append_timeout_ms(),
            Task::DecisionTimeout { id },
            0,
        )?);
        self.report_timer = Some(ctx.executor.after(
            self.retryms(),
            Task::AskOutcomes,
            self.retryms(),
        )?);
        Ok(())
    }
    pub(crate) fn leader_changed(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        self.repair_leader_changed(ctx)?;

        if self.state != State::Leader
            || self
                .leader_command
                .as_ref()
                .is_some_and(|c| c.term != self.term)
        {
            for timer in [self.report_timer.take(), self.decision_timer.take()]
                .into_iter()
                .flatten()
            {
                ctx.executor.cancel(timer);
            }
            let error = Error::new(Code::NotLeader, "node not leader");
            if let Some(mut command) = self.leader_command.take()
                && let Some(request) = &mut command.request
            {
                self.reply(ctx, request, Some(error.clone()), -1, None);
            }
            while let Some(mut request) = self.commands.pop_front() {
                self.reply(ctx, &mut request, Some(error.clone()), -1, None);
            }
            return Ok(());
        }
        ctx.executor.enqueue(Task::PumpLeader);
        Ok(())
    }
    pub(crate) fn pump_leader(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped
            || self.state != State::Leader
            || !self.ready
            || self.repair_needed
            || self.fatal_error.is_some()
            || self.commit_term != self.term
        {
            return Ok(());
        }
        if self.pump_repair(ctx)? {
            return Ok(());
        }
        self.pump_commands(ctx)
    }
    pub(crate) fn pump_commands(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped || self.fatal_error.is_some() || self.state != State::Leader {
            return Ok(());
        }
        if !self.run_active && self.admitted.len() < self.quorum {
            return Ok(());
        }
        if let Some(command) = self.leader_command.as_mut() {
            if command.term != self.term {
                return Ok(());
            }
            if command.phase == Phase::Cmd
                && self
                    .pending_command
                    .as_ref()
                    .is_some_and(|p| p.seq == command.cmd_seq)
            {
                command.phase = Phase::Decision;
                self.await_decision(ctx)?;
            } else if command.phase == Phase::Sync
                && command.sync_seq.is_some_and(|seq| self.applied_seq >= seq)
            {
                self.leader_command = None;
                self.pump_leader(ctx)?;
            }
            return Ok(());
        }
        if self.applied_seq < self.commit_seq || self.pending_apply.is_some() {
            return Ok(());
        }
        if self.repair_state != REPAIR_NONE {
            while let Some(mut request) = self.commands.pop_front() {
                self.reply(ctx, &mut request, Some(self.repair_error(None)), -1, None);
            }
            return Ok(());
        }
        if let Some(pending) = &self.pending_command {
            let seq = pending.seq;
            let id = self.operation()?;
            self.leader_command = Some(LeaderCommand {
                id,
                term: self.term,
                request: None,
                cmd_seq: seq,
                outcomes: None,
                phase: Phase::Decision,
                sync_seq: None,
            });
            self.await_decision(ctx)?;
            return Ok(());
        }
        if self.finish_drain(ctx) {
            return Ok(());
        }
        if let Some(command) = self.next_command() {
            self.append_command(ctx, command, None)?;
        }
        Ok(())
    }
    pub(crate) fn apply_ready(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.stopped
            || self.fatal_error.is_some()
            || self.pending_apply.is_some()
            || !self.ready
            || self.repair_needed
            || self.repair.ram_pin.is_some()
        {
            return Ok(());
        }
        while self.applied_seq < self.commit_seq {
            let seq = self
                .applied_seq
                .checked_add(1)
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "applied sequence overflow"))?;
            let record = self.entry(ctx, seq)?.ok_or_else(|| {
                Error::new(Code::MonsterCorrupt, format!("apply entry {seq} not found"))
            })?;
            let hash = crate::protocol::digest_entry(
                self.run.as_deref().expect("active run"),
                seq,
                &record.entry,
            )?;
            if record.entry.is_empty() {
                self.advance_applied(ctx, seq, hash)?;
            } else {
                let entry: Entry = wire::decode_payload(&record.entry)
                    .map_err(|e| e.with_code(Code::MonsterCorrupt))?;
                if let Entry::RepairBegin {
                    target,
                    repair_nonce,
                } = &entry
                {
                    entry.validate(&self.nodes, self.quorum, seq)?;
                    return self.apply_repair_begin(ctx, seq, hash, target, repair_nonce);
                }
                if matches!(entry, Entry::Cmd { .. }) {
                    self.repair.report = None;
                    if self.draining {
                        self.finish_drain(ctx);
                        return Ok(());
                    }
                    if self.repair_state != REPAIR_NONE {
                        self.fatal(ctx, self.repair_error(None));
                        return Ok(());
                    }
                    entry.validate(&self.nodes, self.quorum, seq)?;
                    if self.pending_command.is_some() {
                        return Err(Error::new(
                            Code::MonsterCorrupt,
                            "CMD entry while another CMD is pending",
                        ));
                    }
                    let Entry::Cmd { items, .. } = entry else {
                        unreachable!()
                    };
                    self.execute(ctx, seq, hash, items);
                    return Ok(());
                }
                self.apply_sync(ctx, entry, seq, hash)?;
                if self.fatal_error.is_some() {
                    return Ok(());
                }
            }
            self.prune(ctx)?;
            if self.finish_drain(ctx) {
                return Ok(());
            }
        }
        self.pump_leader(ctx)?;
        self.finish_drain(ctx);
        Ok(())
    }
    pub(crate) fn receive_apply_error(
        &mut self,
        ctx: &mut Context<'_>,
        cid: u64,
        tick_count: i64,
        error: Error,
    ) -> Result<()> {
        let pending = self
            .pending_apply
            .as_ref()
            .filter(|pending| pending.cid == cid && pending.tick_count == tick_count)
            .ok_or_else(|| {
                Error::new(Code::MonsterIllegal, "Apply reply has no matching request")
            })?;
        if self.state != State::Leader
            && let Some(leader) = self.leader.clone()
        {
            let rpc = Rpc::MonsterTrap {
                cmd_seq: pending.seq,
            };
            self.send(ctx, leader, rpc);
        }
        self.fatal(ctx, error);
        Ok(())
    }
    pub(crate) fn receive_apply(
        &mut self,
        ctx: &mut Context<'_>,
        reply: ApplyCompletion,
    ) -> Result<()> {
        let pending = self
            .pending_apply
            .as_ref()
            .filter(|p| p.cid == reply.cid && p.tick_count == reply.tick_count)
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Apply reply has no matching request"))?
            .clone();
        reply.receipt.validate()?;
        if reply.receipt.seq != pending.seq {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply receipt sequence does not match execution",
            ));
        }
        if reply.receipt.entry_hash != pending.hash {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply receipt entry hash does not match execution",
            ));
        }
        if reply.outcomes.len() != pending.count {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply outcome count does not match execution",
            ));
        }
        let expected = crate::protocol::digest_cmd(
            &pending.run,
            reply.receipt.seq,
            &self.module_hash,
            &reply.ram_hash,
            &reply.outcomes,
        )?;
        if reply.receipt.local_digest != expected {
            return Err(Error::new(
                Code::MonsterIllegal,
                "Apply receipt digest does not match execution outcomes",
            ));
        }
        self.ram_hash = reply.ram_hash;
        storage::copy_apply_into(ctx.store.db()?, &reply.receipt)?;
        self.applied_seq = reply.receipt.seq;
        self.pending_apply = None;
        if reply.receipt.seq > 0 {
            let digest = reply.receipt.local_digest;
            let values: Vec<Bytes> = reply.outcomes.iter().map(|o| o.value().clone()).collect();
            self.pending_command = Some(PendingCommand {
                seq: reply.receipt.seq,
                digest,
                values: Some(values),
            });
            if let Some(command) = self
                .leader_command
                .as_mut()
                .filter(|c| c.cmd_seq == reply.receipt.seq)
            {
                command.outcomes = Some(reply.outcomes);
            }
            self.event(
                ctx,
                Event::Cmd {
                    status: self.status(ctx),
                    cmd_seq: reply.receipt.seq,
                    cmd_count: pending.count,
                },
            );
            self.announce_outcome(ctx);
        }
        self.prune(ctx)?;
        self.apply_ready(ctx)
    }
    pub(crate) fn submit(
        &mut self,
        ctx: &mut Context<'_>,
        client_id: u64,
        items: Vec<Bytes>,
    ) -> Result<()> {
        let mut request = CommandRequest {
            target: CallTarget::Local(client_id),
            items,
            replied: false,
        };
        let max_bytes = wire::max_frame_bytes()?;
        let validation = self.available().and_then(|()| {
            if command_bytes(&request.items, &self.nodes) > max_bytes {
                Err(Error::new(Code::RpcIllegal, "command items are illegal"))
            } else if self.state != State::Leader && self.leader.is_none() {
                Err(Error::new(Code::NoLeader, "forward no leader"))
            } else {
                Ok(())
            }
        });
        if let Err(error) = validation {
            self.reply(ctx, &mut request, Some(error), -1, None);
            return Ok(());
        }
        if self.state == State::Leader {
            if self.commands.len() >= self.max_commands {
                self.reply(
                    ctx,
                    &mut request,
                    Some(Error::new(Code::SendError, "leader command queue is full")),
                    -1,
                    None,
                );
                return Ok(());
            }
            self.commands.push_back(request);
            self.pump_leader(ctx)?;
        } else {
            let forwarded = self
                .requests
                .values()
                .filter(|r| matches!(r.kind, RequestKind::Forward { .. }))
                .count();
            if forwarded >= self.max_requests {
                self.reply(
                    ctx,
                    &mut request,
                    Some(Error::new(
                        Code::SendError,
                        "forwarded command request queue is full",
                    )),
                    -1,
                    None,
                );
                return Ok(());
            }
            let to = self.leader.clone().expect("leader checked");
            let cid = self.next_rpc_cid();
            let message = Rpc::FwdCmd {
                cid,
                term: self.term,
                items: request.items.clone(),
            };
            self.request(
                ctx,
                to,
                message,
                self.opts.append_timeout_ms(),
                RequestKind::Forward { request },
                Error::new(Code::AppendTimeout, "fwd_cmd timeout"),
            )?;
        }
        Ok(())
    }
    pub(crate) fn receive_monster(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        message: Rpc,
    ) -> Result<()> {
        match message {
            Rpc::FwdCmd { cid, term, items } => {
                let mut request = CommandRequest {
                    target: CallTarget::Remote { to: from, cid },
                    items,
                    replied: false,
                };
                let max_bytes = wire::max_frame_bytes()?;
                let validation = if command_bytes(&request.items, &self.nodes) > max_bytes {
                    Err(Error::new(Code::RpcIllegal, "forward CMD illegal"))
                } else if self.state != State::Leader {
                    Err(Error::new(Code::NotLeader, "node not leader"))
                } else if term != self.term {
                    Err(Error::new(Code::TermDiff, "node term different"))
                } else {
                    self.available().and_then(|()| {
                        if self.commands.len() >= self.max_commands {
                            Err(Error::new(Code::SendError, "leader command queue is full"))
                        } else {
                            Ok(())
                        }
                    })
                };
                if let Err(error) = validation {
                    self.reply(ctx, &mut request, Some(error.clone()), -1, None);
                    self.warn(ctx, error);
                    return Ok(());
                }
                self.commands.push_back(request);
                self.pump_leader(ctx)?;
            }
            Rpc::MonsterOutcomeRequest { cmd_seq } => {
                if let Some(command) = self.pending_command.as_ref().filter(|c| c.seq == cmd_seq) {
                    self.send(
                        ctx,
                        from,
                        Rpc::MonsterOutcome {
                            cmd_seq,
                            digest: command.digest,
                        },
                    );
                }
            }
            Rpc::MonsterOutcome { cmd_seq, digest } => {
                if self.state == State::Leader
                    && (self
                        .pending_command
                        .as_ref()
                        .is_some_and(|c| c.seq == cmd_seq)
                        || self
                            .pending_apply
                            .as_ref()
                            .is_some_and(|c| c.seq == cmd_seq))
                {
                    self.remember_report(ctx, from, digest);
                }
            }
            Rpc::MonsterTrap { cmd_seq } => {
                if self.state == State::Leader
                    && self
                        .leader_command
                        .as_ref()
                        .is_some_and(|c| c.cmd_seq == cmd_seq)
                    && !self.reports.contains_key(&from)
                {
                    self.failed_reports.insert(from);
                    self.decide(ctx)?;
                }
            }
            other => self.receive_repair(ctx, from, other)?,
        }
        Ok(())
    }
}
