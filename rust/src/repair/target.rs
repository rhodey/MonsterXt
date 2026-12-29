//! Target-side continuations keep transfer, local installation and confirmation
//! under one deadline. The Apply owner stages the frozen RAM image.
use crate::wire::Digest;
use crate::{
    Value,
    engine::{Context, Engine, RequestKind, Task},
    error::{Code, Error, Result},
    executor::TimerId,
    local::LocalReply,
    repair::{
        engine::RepairTask,
        types::{RepairApplyRequest, RepairIdentity, RepairInstall},
    },
    rpc::{Output, OutputMessage, RepairSource, ReplyFields, Rpc},
    storage::ProtocolStore,
};
use bytes::Bytes;
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetOp {
    Request,
    Status,
    Db1,
    Ram,
    Confirm,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TargetPhase {
    Transfer,
    Install,
    Confirm,
}
struct Inventory {
    checkpoint_digest: Digest,
    db1_hash: Digest,
    db1_pages: u32,
    ram_size: usize,
    repair_pages: u32,
}
impl Inventory {
    fn read(fields: ReplyFields, pages: u32) -> Result<(i64, Self)> {
        let invalid = || Error::new(Code::RpcIllegal, "repair inventory is illegal");
        let seq = fields.seq.filter(|s| *s >= 0).ok_or_else(invalid)?;
        Ok((
            seq,
            Self {
                checkpoint_digest: fields.checkpoint_digest.ok_or_else(invalid)?,
                db1_hash: fields.db1_hash.ok_or_else(invalid)?,
                db1_pages: fields.db1_pages.filter(|n| *n > 0).ok_or_else(invalid)?,
                ram_size: fields.ram_size.ok_or_else(invalid)?,
                repair_pages: fields
                    .repair_pages
                    .filter(|n| *n > 0)
                    .ok_or_else(invalid)?
                    .min(pages),
            },
        ))
    }
}
pub(crate) struct Target {
    id: u64,
    leader: String,
    run: String,
    nonce: String,
    seq: Option<i64>,
    deadline: u64,
    last_contact: u64,
    timer: TimerId,
    request: Option<u64>,
    retry: Option<TimerId>,
    phase: TargetPhase,
    inventory: Option<Inventory>,
    pages: Vec<Bytes>,
    page: usize,
    offset: usize,
    stage: Option<(u64, usize, usize)>,
    install_cid: Option<u64>,
}
impl Target {
    fn bounds(&self, op: TargetOp) -> (usize, usize) {
        let inventory = self.inventory.as_ref().expect("target inventory");
        match op {
            TargetOp::Db1 => (
                self.page,
                (inventory.db1_pages as usize - self.page + 1).min(inventory.repair_pages as usize),
            ),
            TargetOp::Ram => (
                self.offset,
                (inventory.ram_size - self.offset)
                    .min((inventory.repair_pages as usize).saturating_mul(4096)),
            ),
            _ => unreachable!("only data reads have bounds"),
        }
    }
}
impl Engine {
    pub(crate) fn target_donor_live(&self, now: u64) -> bool {
        self.repair.target.as_ref().is_some_and(|target| {
            now.saturating_sub(target.last_contact) < self.opts.election_timeout_ms()
        })
    }
    pub(crate) fn start_target(
        &mut self,
        ctx: &mut Context<'_>,
        leader: String,
        run: String,
    ) -> Result<()> {
        if let Some(existing) = self.repair.target.as_mut() {
            if existing.leader == leader && existing.run == run {
                existing.last_contact = ctx.executor.timems();
                return Ok(());
            }
            if existing.phase != TargetPhase::Transfer {
                return Ok(());
            }
            let old = self.repair.target.take().unwrap();
            ctx.executor.cancel(old.timer);
            if let Some(retry) = old.retry {
                ctx.executor.cancel(retry);
            }
            if let Some(cid) = old.request
                && let Some(w) = self.requests.remove(&cid)
            {
                ctx.executor.cancel(w.timer);
            }
        }
        if let Some((seq, repair_nonce)) = self
            .repair
            .installed
            .as_ref()
            .filter(|(prev, r, _, _)| prev == &leader && r == &run)
            .map(|(_, _, seq, nonce)| (*seq, nonce.clone()))
        {
            let rpc = Rpc::RepairInstalled {
                cid: self.next_rpc_cid(),
                seq,
                repair_nonce,
            };
            self.send(ctx, leader, rpc);
            return Ok(());
        }
        let id = self.operation()?;
        let timeout = self.opts.repair_timeout_ms();
        let timer =
            ctx.executor
                .after(timeout, Task::Repair(RepairTask::TargetTimeout { id }), 0)?;
        let nonce = self.random.nonce();
        let now = ctx.executor.timems();
        self.repair.target = Some(Target {
            id,
            leader,
            run,
            nonce,
            seq: None,
            deadline: now + timeout,
            last_contact: now,
            timer,
            request: None,
            retry: None,
            phase: TargetPhase::Transfer,
            inventory: None,
            pages: Vec::new(),
            page: 1,
            offset: 0,
            stage: None,
            install_cid: None,
        });
        self.repair_needed = true;
        if let Some(timer) = self.election_timer.take() {
            ctx.executor.cancel(timer);
        }
        self.target_request(ctx, id, TargetOp::Request)
    }
    pub(crate) fn target_request(
        &mut self,
        ctx: &mut Context<'_>,
        id: u64,
        op: TargetOp,
    ) -> Result<()> {
        let cid = self.next_rpc_cid();
        let Some(target) = self.repair.target.as_mut().filter(|target| target.id == id) else {
            return Ok(());
        };
        target.retry = None;
        let repair_nonce = target.nonce.clone();
        let rpc = match op {
            TargetOp::Request => Rpc::RepairRequest { cid, repair_nonce },
            TargetOp::Status => Rpc::RepairStatus {
                cid,
                seq: target.seq,
                repair_nonce,
            },
            TargetOp::Confirm => Rpc::RepairInstalled {
                cid,
                seq: target.seq.expect("installed checkpoint"),
                repair_nonce,
            },
            read => {
                let (start, count) = target.bounds(read);
                Rpc::RepairRead {
                    cid,
                    seq: target.seq.expect("target checkpoint"),
                    source: if read == TargetOp::Db1 {
                        RepairSource::Db1
                    } else {
                        RepairSource::Ram
                    },
                    start,
                    count,
                    repair_nonce,
                }
            }
        };
        target.request = Some(cid);
        let leader = target.leader.clone();
        let remaining = target.deadline.saturating_sub(ctx.executor.timems()).max(1);
        let rpc_budget = self
            .opts
            .append_timeout_ms()
            .max(self.rpc_timeout())
            .min(remaining);
        self.request(
            ctx,
            leader,
            rpc,
            rpc_budget,
            RequestKind::Repair(RepairTask::Target { id, op }),
            Error::new(Code::RpcTimeout, "repair request timeout"),
        )?;
        Ok(())
    }
    fn retry_target(&mut self, ctx: &mut Context<'_>, id: u64, op: TargetOp) -> Result<()> {
        let delay = self.retryms();
        if let Some(target) = self.repair.target.as_mut().filter(|target| target.id == id) {
            target.retry = Some(ctx.executor.after(
                delay,
                Task::Repair(RepairTask::Target { id, op }),
                0,
            )?);
        }
        Ok(())
    }
    pub(crate) fn target_response(
        &mut self,
        ctx: &mut Context<'_>,
        id: u64,
        op: TargetOp,
        error: Option<Error>,
        reply: Option<Rpc>,
    ) -> Result<()> {
        match self.target_response_inner(ctx, id, op, error, reply) {
            Ok(()) => Ok(()),
            Err(err) if err.code == Some(Code::RpcIllegal) => {
                self.warn(ctx, err);
                self.retry_target(ctx, id, op)
            }
            Err(err) => Err(err),
        }
    }
    fn target_response_inner(
        &mut self,
        ctx: &mut Context<'_>,
        id: u64,
        op: TargetOp,
        error: Option<Error>,
        reply: Option<Rpc>,
    ) -> Result<()> {
        let Some(target) = self.repair.target.as_mut().filter(|target| target.id == id) else {
            return Ok(());
        };
        target.request = None;
        if error.is_some() {
            return self.retry_target(ctx, id, op);
        }
        let Some(Rpc::Ack { fields, .. }) = reply else {
            return Err(Error::new(Code::RpcIllegal, "repair ACK is illegal"));
        };
        target.last_contact = ctx.executor.timems();
        match op {
            TargetOp::Request => {
                if fields.seq.is_some_and(|s| s < 0) {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "repair request reply is illegal",
                    ));
                }
                target.seq = fields.seq;
                self.target_request(ctx, id, TargetOp::Status)
            }
            TargetOp::Status => {
                if fields.ready != Some(true) {
                    return self.retry_target(ctx, id, op);
                }
                let (seq, inventory) = Inventory::read(fields, self.opts.repair.pages)?;
                if target.seq.is_some_and(|expected| expected != seq) {
                    return Err(Error::new(Code::RpcIllegal, "repair inventory is illegal"));
                }
                target.seq = Some(seq);
                target.inventory = Some(inventory);
                self.target_request(ctx, id, TargetOp::Db1)
            }
            TargetOp::Db1 => {
                let (start, count) = target.bounds(op);
                if fields.seq != target.seq
                    || fields.start != Some(start)
                    || fields.pages.as_ref().is_none_or(|p| p.len() != count)
                {
                    return Err(Error::new(Code::RpcIllegal, "DB1 repair group is illegal"));
                }
                target.pages.extend(fields.pages.unwrap());
                target.page += count;
                if target.page <= target.inventory.as_ref().unwrap().db1_pages as usize {
                    self.target_request(ctx, id, op)
                } else if target.inventory.as_ref().unwrap().ram_size == 0 {
                    self.stage_ram(ctx, Bytes::new());
                    Ok(())
                } else {
                    self.target_request(ctx, id, TargetOp::Ram)
                }
            }
            TargetOp::Ram => {
                let (start, count) = target.bounds(op);
                if fields.seq != target.seq
                    || fields.start != Some(start)
                    || fields.data.as_ref().is_none_or(|d| d.len() != count)
                {
                    return Err(Error::new(Code::RpcIllegal, "RAM repair group is illegal"));
                }
                self.stage_ram(ctx, fields.data.unwrap());
                Ok(())
            }
            TargetOp::Confirm => {
                let target = self.repair.target.take().unwrap();
                ctx.executor.cancel(target.timer);
                self.repair.installed = Some((
                    target.leader,
                    target.run,
                    target.seq.expect("installed sequence"),
                    target.nonce,
                ));
                self.repair_needed = false;
                self.reset_election(ctx)?;
                self.apply_ready(ctx)
            }
        }
    }
    fn stage_ram(&mut self, ctx: &mut Context<'_>, data: Bytes) {
        let cid = self.next_local_cid();
        let target = self.repair.target.as_mut().unwrap();
        let inventory = target.inventory.as_ref().unwrap();
        target.stage = Some((cid, target.offset, data.len()));
        let req = RepairApplyRequest::RepairRamStage {
            cid,
            run: target.run.clone(),
            seq: target.seq.unwrap(),
            size: inventory.ram_size,
            offset: target.offset,
            checkpoint_digest: inventory.checkpoint_digest,
            data,
        };
        self.send_apply(ctx, req);
    }
    pub(crate) fn ram_staged(&mut self, ctx: &mut Context<'_>, reply: LocalReply) -> Result<()> {
        let Some(target) = self.repair.target.as_mut() else {
            return Ok(());
        };
        let Some((_, start, count)) = target.stage.as_ref().filter(|s| s.0 == reply.cid()) else {
            return Ok(());
        };
        match reply {
            LocalReply::Err { error, .. } => return Err(error),
            LocalReply::Ack {
                run, seq, offset, ..
            } if run.as_ref() == Some(&target.run)
                && seq == target.seq
                && offset == Some(*start) => {}
            _ => {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "RAM staging completion differs",
                ));
            }
        }
        target.offset += count;
        target.stage = None;
        let id = target.id;
        let inventory = target.inventory.as_ref().unwrap();
        if target.offset < inventory.ram_size {
            return self.target_request(ctx, id, TargetOp::Ram);
        }
        let cid = self.next_local_cid();
        let target = self.repair.target.as_mut().unwrap();
        let inventory = target.inventory.as_ref().unwrap();
        target.phase = TargetPhase::Install;
        target.install_cid = Some(cid);
        ctx.outputs.push(Output {
            to: "gate".into(),
            message: OutputMessage::Repair(Value::Map(vec![
                ("type".into(), "repair_install".into()),
                ("cid".into(), cid.into()),
                ("run".into(), target.run.clone().into()),
                ("seq".into(), target.seq.unwrap().into()),
                (
                    "db1Hash".into(),
                    Value::Binary(inventory.db1_hash.as_slice().to_vec()),
                ),
                (
                    "checkpointDigest".into(),
                    Value::Binary(inventory.checkpoint_digest.as_slice().to_vec()),
                ),
            ])),
        });
        Ok(())
    }
    fn installing(&mut self, cid: u64, run: &str, seq: i64, now: u64) -> Result<&mut Target> {
        self.repair
            .target
            .as_mut()
            .filter(|target| {
                target.phase == TargetPhase::Install
                    && target.install_cid == Some(cid)
                    && target.run == run
                    && target.seq == Some(seq)
                    && now < target.deadline
            })
            .ok_or_else(|| {
                Error::new(
                    Code::MonsterIllegal,
                    "repair installation is no longer active",
                )
            })
    }
    pub fn accept_install(&mut self, request: &RepairInstall, now: u64) -> Result<Bytes> {
        let target = self.installing(request.cid, &request.run, request.seq, now)?;
        let bytes = std::mem::take(&mut target.pages).concat();
        Ok(bytes.into())
    }
    pub fn reload_installed(&mut self, store: &ProtocolStore, run: &str, seq: i64) -> Result<()> {
        if self
            .repair
            .target
            .as_ref()
            .is_none_or(|target| target.inventory.is_none())
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "missing installation inventory",
            ));
        }
        self.run = Some(run.into());
        self.term = store.log.election.term;
        self.voted_for = store.log.election.voted_for.clone();
        self.applied_seq = seq;
        self.commit_seq = seq;
        self.commit_term = store.log.term_at(seq)?.unwrap_or(0);
        self.pending_apply = None;
        self.pending_command = None;
        self.repair_state = 0;
        self.ready = true;
        self.run_active = true;
        Ok(())
    }
    pub(crate) fn on_installed(
        &mut self,
        ctx: &mut Context<'_>,
        reply: RepairIdentity,
    ) -> Result<()> {
        let expected_digest = self
            .installing(reply.cid, &reply.run, reply.seq, ctx.executor.timems())?
            .inventory
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "missing installation inventory"))?
            .checkpoint_digest;
        if reply.module_hash != self.module_hash
            || crate::protocol::digest_checkpoint(
                &reply.run,
                reply.seq,
                &reply.module_hash,
                &reply.ram_hash,
            )? != expected_digest
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "installed RAM differs from repair checkpoint",
            ));
        }
        let target = self.installing(reply.cid, &reply.run, reply.seq, ctx.executor.timems())?;
        target.phase = TargetPhase::Confirm;
        let id = target.id;
        self.ram_hash = reply.ram_hash;
        self.target_request(ctx, id, TargetOp::Confirm)
    }
    pub(crate) fn target_timeout(&mut self, ctx: &mut Context<'_>, id: u64) -> Result<()> {
        if self
            .repair
            .target
            .as_ref()
            .is_none_or(|target| target.id != id)
        {
            return Ok(());
        }
        let target = self.repair.target.take().unwrap();
        let rpc = Rpc::RepairCancel {
            seq: target.seq,
            repair_nonce: target.nonce,
        };
        self.send(ctx, target.leader, rpc);
        if let Some(retry) = target.retry {
            ctx.executor.cancel(retry)
        }
        if let Some(cid) = target.request
            && let Some(w) = self.requests.remove(&cid)
        {
            ctx.executor.cancel(w.timer)
        }
        self.fatal(ctx, Error::new(Code::RepairTimeout, "repair timeout"));
        Ok(())
    }
}
