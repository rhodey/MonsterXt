//! The leader's committed checkpoint and the first hash report from each member.
use crate::wire::Digest;
use crate::{
    engine::{AppendKind, Context, Engine, RequestKind, Task},
    error::{Code, Error, Result},
    executor::TimerId,
    local::LocalReply,
    protocol::{Entry, State, digest_checkpoint},
    repair::{
        db1::RepairDb1,
        target::{Target, TargetOp},
        types::{DecodedRepairInput, RepairApplyRequest},
    },
    rpc::{ApplyRequest, Output, OutputMessage, RepairSource, ReplyFields, Rpc},
    storage::ProtocolStore,
};
use std::collections::{BTreeMap, BTreeSet, VecDeque};

const MAX_REPAIR_RETIRED: usize = 128;
const MAX_RAM_READS: usize = 4;

#[derive(Default)]
struct RetiredNonces {
    order: VecDeque<String>,
    set: BTreeSet<String>,
}
impl RetiredNonces {
    fn contains(&self, nonce: &str) -> bool {
        self.set.contains(nonce)
    }
    fn insert(&mut self, nonce: String) {
        if self.set.contains(&nonce) {
            return;
        }
        while self.order.len() >= MAX_REPAIR_RETIRED {
            if let Some(oldest) = self.order.pop_front() {
                self.set.remove(&oldest);
            }
        }
        self.set.insert(nonce.clone());
        self.order.push_back(nonce);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum DonorPhase {
    Queued,
    Vote,
    Copy,
}
pub(crate) struct Donor {
    pub id: u64,
    target: String,
    nonce: String,
    phase: DonorPhase,
    seq: Option<i64>,
    image: Option<(Digest, usize)>,
    reports: BTreeMap<String, Digest>,
    timer: TimerId,
}
pub(crate) struct Report {
    leader: String,
    term: i64,
    run: String,
    seq: i64,
    checkpoint_digest: Digest,
}
struct RamRead {
    from: String,
    cid: u64,
    seq: i64,
    start: usize,
    count: usize,
}
#[derive(Default)]
pub(crate) struct RepairState {
    pub donor: Option<Donor>,
    pub target: Option<Target>,
    pub installed: Option<(String, String, i64, String)>,
    pub report: Option<Report>,
    pub ram_pin: Option<(u64, i64)>,
    capture: Option<(String, i64)>,
    retired: BTreeMap<String, RetiredNonces>,
    completed: BTreeMap<String, (String, i64)>,
    reads: BTreeMap<u64, RamRead>,
}
impl RepairState {
    pub fn blocks_commands(&self) -> bool {
        self.donor
            .as_ref()
            .is_some_and(|donor| donor.phase != DonorPhase::Copy)
    }
}
#[derive(Clone, Debug)]
pub enum RepairTask {
    Input(Box<DecodedRepairInput>),
    Report { seq: i64 },
    DonorTimeout { id: u64 },
    TargetTimeout { id: u64 },
    Target { id: u64, op: TargetOp },
}
impl Engine {
    pub(crate) fn send_apply(&self, ctx: &mut Context<'_>, request: RepairApplyRequest) {
        ctx.outputs.push(Output {
            to: "apply".into(),
            message: OutputMessage::Apply(ApplyRequest::Repair(request)),
        });
    }
    pub fn after_commit(&mut self, store: &mut ProtocolStore, db1: &mut RepairDb1) -> Result<()> {
        if let Some((run, seq)) = self.repair.capture.take() {
            db1.pin(store, &run, seq)?;
        }
        Ok(())
    }
    pub(crate) fn pump_repair(&mut self, ctx: &mut Context<'_>) -> Result<bool> {
        let Some(donor) = &mut self.repair.donor else {
            return Ok(false);
        };
        if self.repair_state != crate::monster::REPAIR_NONE
            || donor.phase == DonorPhase::Copy
            || self.leader_command.is_some()
            || self.pending_command.is_some()
            || self.pending_apply.is_some()
        {
            return Ok(false);
        }
        if donor.phase == DonorPhase::Queued
            && self.commit_term == self.term
            && self.applied_seq == self.commit_seq
            && ctx.store.log.seq == self.commit_seq
        {
            donor.phase = DonorPhase::Vote;
            let entry = Entry::RepairBegin {
                target: donor.target.clone(),
                repair_nonce: donor.nonce.clone(),
            }
            .encode()?;
            let id = donor.id;
            let seq = self.append_entries(ctx, vec![entry], AppendKind::RepairBegin { id })?;
            self.repair.donor.as_mut().unwrap().seq = Some(seq);
        }
        Ok(true)
    }
    pub(crate) fn apply_repair_begin(
        &mut self,
        ctx: &mut Context<'_>,
        seq: i64,
        hash: Digest,
        target: &str,
        nonce: &str,
    ) -> Result<()> {
        if seq == 0 {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "repair boundary precedes run",
            ));
        }
        if self.pending_command.is_some() {
            return Err(Error::new(
                Code::MonsterCorrupt,
                "repair boundary while a CMD is pending",
            ));
        }
        self.advance_applied(ctx, seq, hash)?;
        let run = self.run.clone().expect("active run");
        if self.state == State::Leader {
            if !self.repair.donor.as_ref().is_some_and(|donor| {
                donor.seq == Some(seq) && donor.target == target && donor.nonce == nonce
            }) {
                // Inherited repair_begin marker from a previous leader on this run; no-op.
                ctx.executor.enqueue(Task::ApplyReady);
                return Ok(());
            }
            self.repair.capture = Some((run.clone(), seq));
            let cid = self.next_local_cid();
            self.repair.ram_pin = Some((cid, seq));
            self.send_apply(ctx, RepairApplyRequest::RepairRamPin { cid, run, seq });
        } else if let Some(leader) = self.leader.clone() {
            self.repair.report = Some(Report {
                seq,
                leader,
                term: self.term,
                checkpoint_digest: digest_checkpoint(&run, seq, &self.module_hash, &self.ram_hash)?,
                run,
            });
            self.report_to_leader(ctx, seq)?;
            ctx.executor.enqueue(Task::ApplyReady);
        }
        Ok(())
    }
    fn report_to_leader(&mut self, ctx: &mut Context<'_>, seq: i64) -> Result<()> {
        let Some((leader, checkpoint_digest)) = self
            .repair
            .report
            .as_ref()
            .filter(|report| {
                report.seq == seq
                    && Some(&report.leader) == self.leader.as_ref()
                    && Some(&report.run) == self.run.as_ref()
                    && report.term == self.term
            })
            .map(|report| (report.leader.clone(), report.checkpoint_digest))
        else {
            return Ok(());
        };
        let rpc = Rpc::RepairReport {
            cid: self.next_rpc_cid(),
            seq,
            checkpoint_digest,
        };
        self.request(
            ctx,
            leader,
            rpc,
            self.rpc_timeout(),
            RequestKind::Repair(RepairTask::Report { seq }),
            Error::new(Code::RpcTimeout, "repair report timeout"),
        )?;
        Ok(())
    }
    fn choose_image(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|donor| donor.phase == DonorPhase::Vote)
        else {
            return Ok(());
        };
        let Some((image, _)) = &donor.image else {
            return Ok(());
        };
        let agree = donor.reports.values().filter(|v| *v == image).count();
        if agree >= self.quorum {
            donor.phase = DonorPhase::Copy;
            self.pump_leader(ctx)?;
        } else if agree + self.nodes.len() - 1 - donor.reports.len() < self.quorum {
            self.fatal(
                ctx,
                Error::new(Code::RepairNoQuorum, "repair image cannot obtain quorum"),
            );
        }
        Ok(())
    }
    fn admit_repair(&mut self, ctx: &mut Context<'_>, from: &str, nonce: &str) -> Result<()> {
        if self.state != State::Leader || !self.ready || !self.run_active {
            return Err(Error::new(Code::NotLeader, "repair donor is unavailable"));
        }
        if self
            .repair
            .retired
            .get(from)
            .is_some_and(|set| set.contains(nonce))
        {
            return Err(Error::new(Code::RepairFailed, "repair startup is retired"));
        }
        if let Some(donor) = &self.repair.donor {
            if donor.target != from || donor.nonce != nonce {
                return Err(Error::new(Code::RepairBusy, "another repair is active"));
            }
            return Ok(());
        }
        let id = self.operation()?;
        let timer = ctx.executor.after(
            self.opts.repair_timeout_ms(),
            Task::Repair(RepairTask::DonorTimeout { id }),
            0,
        )?;
        self.repair.donor = Some(Donor {
            id,
            target: from.into(),
            nonce: nonce.into(),
            seq: None,
            image: None,
            phase: DonorPhase::Queued,
            timer,
            reports: Default::default(),
        });
        self.admitted.remove(from);
        if let Some(state) = self.replication.get_mut(from) {
            if let Some(timer) = state.retry_timer.take() {
                ctx.executor.cancel(timer);
            }
            for cid in state
                .cid
                .take()
                .into_iter()
                .chain(std::mem::take(&mut state.heartbeat_cids))
            {
                if let Some(w) = self.requests.remove(&cid) {
                    ctx.executor.cancel(w.timer);
                }
            }
            state.cancelled = false;
            state.match_index = -1;
            state.next_index = ctx.store.log.seq + 1;
        }
        self.pump_leader(ctx)
    }
    fn repair_status(&self, ctx: &Context<'_>) -> Result<ReplyFields> {
        let donor = self.repair.donor.as_ref().expect("donor selected");
        let mut reply = ReplyFields {
            seq: donor.seq,
            ready: Some(donor.phase == DonorPhase::Copy),
            ..Default::default()
        };
        if donor.phase == DonorPhase::Copy {
            let info = ctx.repair1.info()?;
            let (image, len) = donor.image.as_ref().expect("approved image");
            reply.checkpoint_digest = Some(*image);
            reply.ram_size = Some(*len);
            reply.db1_pages = Some(info.page_count);
            reply.db1_hash = Some(info.digest);
            reply.repair_pages = Some(self.opts.repair.pages);
        }
        Ok(reply)
    }
    fn require_donor(&self, from: &str, nonce: &str, seq: Option<i64>) -> Result<&Donor> {
        self.repair
            .donor
            .as_ref()
            .filter(|donor| {
                self.state == State::Leader
                    && donor.target == from
                    && donor.nonce == nonce
                    && (seq.is_none() || seq == donor.seq)
            })
            .ok_or_else(|| Error::new(Code::RepairFailed, "repair attempt is unavailable"))
    }
    fn end_repair(&mut self, ctx: &mut Context<'_>, installed: bool) {
        let Some(donor) = self.repair.donor.take() else {
            return;
        };
        self.repair
            .retired
            .entry(donor.target.clone())
            .or_default()
            .insert(donor.nonce.clone());
        ctx.executor.cancel(donor.timer);
        if let Some(seq) = donor.seq {
            let run = self.run.clone().expect("active run");
            ctx.repair1.release(&run, seq);
            let cid = self.next_local_cid();
            self.send_apply(ctx, RepairApplyRequest::RepairRamRelease { cid, run, seq });
            if installed {
                self.repair
                    .completed
                    .insert(donor.target.clone(), (donor.nonce.clone(), seq));
                self.admitted.insert(donor.target.clone());
                if let Some(state) = self.replication.get_mut(&donor.target) {
                    if let Some(cid) = state.cid.take()
                        && let Some(w) = self.requests.remove(&cid)
                    {
                        ctx.executor.cancel(w.timer);
                    }
                    if let Some(t) = state.retry_timer.take() {
                        ctx.executor.cancel(t);
                    }
                    state.cancelled = false;
                    state.match_index = seq;
                    state.next_index = seq + 1;
                    ctx.executor.enqueue(Task::Replicate {
                        to: donor.target,
                        id: state.id,
                    });
                }
            }
        }
        self.repair.reads.clear();
    }
    pub(crate) fn repair_leader_changed(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.repair.donor.is_some() && self.state != State::Leader {
            self.end_repair(ctx, false);
        }
        Ok(())
    }
    pub(crate) fn receive_repair(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        rpc: Rpc,
    ) -> Result<()> {
        let cid = rpc.cid();
        match self.service_repair(ctx, &from, cid, rpc) {
            Ok(Some(fields)) => {
                if let Some(cid) = cid {
                    self.send(
                        ctx,
                        from,
                        Rpc::Ack {
                            cid,
                            term: self.term,
                            fields,
                        },
                    );
                }
            }
            Ok(None) => {}
            Err(e)
                if matches!(
                    e.code,
                    Some(
                        Code::RpcIllegal | Code::NotLeader | Code::RepairBusy | Code::RepairFailed
                    )
                ) =>
            {
                if let Some(cid) = cid {
                    self.rpc_error(ctx, from, cid, e.clone(), None);
                }
                self.warn(ctx, e);
            }
            Err(e) => return Err(e),
        }
        Ok(())
    }
    fn service_repair(
        &mut self,
        ctx: &mut Context<'_>,
        from: &str,
        remote_cid: Option<u64>,
        rpc: Rpc,
    ) -> Result<Option<ReplyFields>> {
        let mut fields = ReplyFields::default();
        match rpc {
            Rpc::RepairReport {
                seq,
                checkpoint_digest,
                ..
            } => {
                let Some(donor) = self.repair.donor.as_mut().filter(|donor| {
                    self.state == State::Leader && donor.seq == Some(seq) && donor.target != from
                }) else {
                    return Err(Error::new(
                        Code::RepairFailed,
                        "repair report belongs to an inactive attempt",
                    ));
                };
                if let std::collections::btree_map::Entry::Vacant(slot) =
                    donor.reports.entry(from.to_owned())
                {
                    slot.insert(checkpoint_digest);
                    self.choose_image(ctx)?;
                }
            }
            Rpc::RepairRequest { repair_nonce, .. } => {
                self.admit_repair(ctx, from, &repair_nonce)?;
                fields = self.repair_status(ctx)?;
            }
            Rpc::RepairStatus {
                seq, repair_nonce, ..
            } => {
                self.require_donor(from, &repair_nonce, seq)?;
                fields = self.repair_status(ctx)?;
            }
            Rpc::RepairInstalled {
                seq, repair_nonce, ..
            } => {
                if !self
                    .repair
                    .completed
                    .get(from)
                    .is_some_and(|(n, s)| n == &repair_nonce && *s == seq)
                {
                    if self.require_donor(from, &repair_nonce, Some(seq))?.phase != DonorPhase::Copy
                    {
                        return Err(Error::new(
                            Code::RepairFailed,
                            "repair image has not obtained quorum",
                        ));
                    }
                    self.end_repair(ctx, true);
                }
                fields.seq = Some(seq);
            }
            Rpc::RepairCancel { seq, repair_nonce } => {
                let donor = self.require_donor(from, &repair_nonce, seq)?;
                let fatal = donor.seq.is_some() && donor.phase != DonorPhase::Copy;
                self.end_repair(ctx, false);
                if fatal {
                    self.fatal(
                        ctx,
                        Error::new(Code::RepairTimeout, "repair cancelled before quorum"),
                    );
                }
                return Ok(None);
            }
            Rpc::RepairRead {
                seq,
                source,
                start,
                count,
                repair_nonce,
                ..
            } => {
                if self.require_donor(from, &repair_nonce, Some(seq))?.phase != DonorPhase::Copy {
                    return Err(Error::new(Code::RepairFailed, "repair image is not ready"));
                }
                match source {
                    RepairSource::Db1 => {
                        if start > u32::MAX as usize || count > self.opts.repair.pages as usize {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "DB1 repair group is too large",
                            ));
                        }
                        let group = ctx.repair1.read(start as u32, count as u32)?;
                        fields = ReplyFields {
                            seq: Some(seq),
                            start: Some(start),
                            pages: Some(group.pages),
                            page_count: Some(group.page_count),
                            digest: group.digest,
                            ..Default::default()
                        };
                    }
                    RepairSource::Ram => {
                        if count > (self.opts.repair.pages as usize).saturating_mul(4096) {
                            return Err(Error::new(
                                Code::RpcIllegal,
                                "RAM repair group is too large",
                            ));
                        }
                        if self.repair.reads.len() >= MAX_RAM_READS {
                            return Err(Error::new(
                                Code::RepairBusy,
                                "too many concurrent RAM reads",
                            ));
                        }
                        let cid = self.next_local_cid();
                        let run = self.run.clone().expect("active run");
                        self.repair.reads.insert(
                            cid,
                            RamRead {
                                from: from.into(),
                                cid: remote_cid.expect("repair_read has cid"),
                                seq,
                                start,
                                count,
                            },
                        );
                        self.send_apply(
                            ctx,
                            RepairApplyRequest::RepairRamRead {
                                cid,
                                run,
                                seq,
                                offset: start,
                                length: count,
                            },
                        );
                        return Ok(None);
                    }
                }
            }
            _ => return Err(Error::new(Code::RpcIllegal, "unknown peer request")),
        }
        Ok(Some(fields))
    }
    fn ram_pin_result(&mut self, ctx: &mut Context<'_>, reply: LocalReply) -> Result<()> {
        let Some((_, pending)) = self
            .repair
            .ram_pin
            .as_ref()
            .filter(|(cid, _)| *cid == reply.cid())
        else {
            return Ok(());
        };
        let pending = *pending;
        self.repair.ram_pin = None;
        if let LocalReply::Err { error, .. } = reply {
            self.fatal(ctx, error);
            return Ok(());
        }
        let Some(donor) = self
            .repair
            .donor
            .as_mut()
            .filter(|donor| donor.seq == Some(pending))
        else {
            return Ok(());
        };
        let LocalReply::Ack {
            run: Some(run),
            seq: Some(seq),
            size: Some(size),
            module_hash: Some(module_hash),
            ram_hash: Some(ram_hash),
            ..
        } = reply
        else {
            return Err(Error::new(
                Code::RpcIllegal,
                "repair RAM pin result is illegal",
            ));
        };
        if Some(&run) != self.run.as_ref() || seq != pending {
            return Err(Error::new(
                Code::MonsterIllegal,
                "repair RAM pin result differs",
            ));
        }
        let image = digest_checkpoint(&run, seq, &module_hash, &ram_hash)?;
        donor.image = Some((image, size));
        donor.reports.insert(self.id.clone(), image);
        self.choose_image(ctx)?;
        self.apply_ready(ctx)
    }
    fn ram_read_result(&mut self, ctx: &mut Context<'_>, reply: LocalReply) -> Result<()> {
        let Some(read) = self.repair.reads.remove(&reply.cid()) else {
            return Ok(());
        };
        match reply {
            LocalReply::Err { error, .. } => self.rpc_error(ctx, read.from, read.cid, error, None),
            LocalReply::Ack {
                run,
                seq: Some(seq),
                offset: Some(start),
                data: Some(data),
                ..
            } if run == self.run
                && seq == read.seq
                && start == read.start
                && data.len() == read.count =>
            {
                self.send(
                    ctx,
                    read.from,
                    Rpc::Ack {
                        cid: read.cid,
                        term: self.term,
                        fields: ReplyFields {
                            seq: Some(seq),
                            start: Some(start),
                            data: Some(data),
                            ..Default::default()
                        },
                    },
                );
            }
            _ => {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "RAM read completion differs",
                ));
            }
        }
        Ok(())
    }
    pub(crate) fn repair_task(&mut self, ctx: &mut Context<'_>, task: RepairTask) -> Result<()> {
        match task {
            RepairTask::TargetTimeout { id } => self.target_timeout(ctx, id)?,
            RepairTask::Target { id, op } => self.target_request(ctx, id, op)?,
            RepairTask::Report { seq } => self.report_to_leader(ctx, seq)?,
            RepairTask::DonorTimeout { id } => {
                if let Some(donor) = self.repair.donor.as_ref().filter(|donor| donor.id == id) {
                    let fatal = donor.seq.is_some() && donor.phase != DonorPhase::Copy;
                    self.end_repair(ctx, false);
                    let error = Error::new(Code::RepairTimeout, "repair deadline expired");
                    if fatal {
                        self.fatal(ctx, error);
                    } else {
                        self.warn(ctx, error);
                        self.pump_leader(ctx)?;
                    }
                }
            }
            RepairTask::Input(input) => match *input {
                DecodedRepairInput::RepairInstallResult { reply } => {
                    self.on_installed(ctx, reply)?
                }
                DecodedRepairInput::RepairRamPinResult { reply } => {
                    self.ram_pin_result(ctx, reply)?
                }
                DecodedRepairInput::RepairRamReadResult { reply } => {
                    self.ram_read_result(ctx, reply)?
                }
                DecodedRepairInput::RepairRamStageResult { reply } => {
                    self.ram_staged(ctx, reply)?
                }
                DecodedRepairInput::RepairRamReleaseResult { reply } => {
                    if let LocalReply::Err { error, .. } = reply {
                        self.fatal(ctx, error);
                    }
                }
            },
        }
        Ok(())
    }
    pub(crate) fn repair_response(
        &mut self,
        ctx: &mut Context<'_>,
        task: RepairTask,
        error: Option<Error>,
        reply: Option<Rpc>,
    ) -> Result<()> {
        match task {
            RepairTask::Report { seq } => {
                if let Some(error) = error
                    && self.repair.report.as_ref().is_some_and(|report| {
                        report.seq == seq
                            && Some(&report.leader) == self.leader.as_ref()
                            && report.term == self.term
                            && Some(&report.run) == self.run.as_ref()
                    })
                {
                    if matches!(error.code, Some(Code::RpcTimeout | Code::SendError)) {
                        ctx.executor.after(
                            self.retryms(),
                            Task::Repair(RepairTask::Report { seq }),
                            0,
                        )?;
                    } else {
                        self.warn(ctx, error);
                        self.repair.report = None;
                    }
                }
            }
            RepairTask::Target { id, op } => self.target_response(ctx, id, op, error, reply)?,
            _ => {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "unexpected repair continuation",
                ));
            }
        }
        Ok(())
    }
}
