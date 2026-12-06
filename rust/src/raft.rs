//! Raft transitions and request continuations, preserving the JS operation order.
use crate::{
    engine::*,
    error::{Code, Error, Result},
    log::LogEntry,
    peer::Kind,
    protocol::{Event, State},
    rpc::{Output, OutputMessage, ReplyFields, Rpc, RpcEnvelope},
};
use std::collections::BTreeSet;

impl Engine {
    pub(crate) fn reset_election(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if let Some(timer) = self.election_timer.take() {
            ctx.executor.cancel(timer);
        }
        if self.state == State::Leader || self.repair_needed {
            return Ok(());
        }
        let jitter = self
            .random
            .int(0, (self.opts.election_timeout / 5).saturating_sub(1))?;
        let delay = self
            .opts
            .election_timeout
            .checked_add(jitter)
            .ok_or_else(|| Error::new(Code::RaftIllegal, "election deadline overflow"))?;
        self.election_timer = Some(ctx.executor.after(delay, Task::Election, 0)?);
        Ok(())
    }
    fn cancel_leadership(&mut self, ctx: &mut Context<'_>, error: Error) {
        if let Some(timer) = self.vote_timer.take() {
            ctx.executor.cancel(timer);
        }
        if let Some(timer) = self.heartbeat_timer.take() {
            ctx.executor.cancel(timer);
        }
        for (_, state) in std::mem::take(&mut self.replication) {
            if let Some(timer) = state.retry_timer {
                ctx.executor.cancel(timer);
            }
            for cid in state.cid.into_iter().chain(state.heartbeat_cids) {
                if let Some(waiting) = self.requests.remove(&cid) {
                    ctx.executor.cancel(waiting.timer);
                }
            }
        }
        let ids: Vec<_> = self.append_waiters.keys().copied().collect();
        for id in ids {
            self.finish_append(ctx, id, Some(error.clone()));
        }
    }
    pub(crate) fn follower(
        &mut self,
        ctx: &mut Context<'_>,
        leader: Option<String>,
        reset: bool,
    ) -> Result<()> {
        let led = self.state == State::Leader;
        self.state = State::Follower;
        self.leader = leader;
        self.cancel_leadership(ctx, Error::new(Code::NotLeader, "node not leader"));
        self.pongs.clear();
        self.votes.clear();
        if reset {
            self.reset_election(ctx)?;
        }
        self.leader_changed(ctx)?;
        if led && self.run.is_some() {
            self.fatal(ctx, Error::new(Code::NotLeader, "leader lost its run"));
        }
        Ok(())
    }
    pub(crate) fn advance_term(
        &mut self,
        ctx: &mut Context<'_>,
        term: i64,
        leader: Option<String>,
        reset: bool,
    ) -> Result<bool> {
        if term <= self.term {
            return Ok(false);
        }
        self.term = term;
        self.voted_for = None;
        ctx.store.log.election(term, None)?;
        self.follower(ctx, leader, reset)?;
        Ok(true)
    }
    pub(crate) fn vote_self(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        let term = self
            .term
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::RaftIllegal, "election term exhausted"))?;
        self.cancel_leadership(ctx, Error::new(Code::NotLeader, "node not leader"));
        self.term = term;
        self.state = State::Candidate;
        self.leader = None;
        self.voted_for = Some(self.id.clone());
        self.votes = BTreeSet::from([self.id.clone()]);
        self.pongs.clear();
        ctx.store.log.election(term, Some(self.id.clone()))?;
        self.leader_changed(ctx)?;
        self.vote_cid = Some(self.random.cid());
        self.ask_votes(ctx);
        let interval = self.rpc_timeout();
        self.vote_timer = Some(ctx.executor.after(interval, Task::VoteRetry, interval)?);
        Ok(())
    }
    pub(crate) fn ask_votes(&mut self, ctx: &mut Context<'_>) {
        if self.state != State::Candidate {
            return;
        }
        let cid = self.vote_cid.clone().expect("candidate vote");
        for to in self.nodes.clone() {
            if to != self.id {
                self.send(
                    ctx,
                    to,
                    Rpc::VoteRequest {
                        cid: cid.clone(),
                        term: self.term,
                    },
                );
            }
        }
    }
    fn vote_request(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        cid: String,
        term: i64,
    ) -> Result<()> {
        let mut granted = false;
        if term >= self.term {
            self.advance_term(ctx, term, None, self.state == State::Leader)?;
            granted =
                self.fatal_error.is_none() && self.voted_for.as_ref().is_none_or(|v| v == &from);
            if granted {
                if self.state != State::Follower {
                    self.follower(ctx, None, true)?;
                }
                self.voted_for = Some(from.clone());
                ctx.store.log.election(self.term, Some(from.clone()))?;
                self.reset_election(ctx)?;
            }
        }
        self.send(
            ctx,
            from,
            Rpc::Vote {
                cid,
                term: self.term,
                vote_granted: granted,
            },
        );
        Ok(())
    }
    fn vote_reply(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        cid: String,
        term: i64,
        granted: bool,
    ) -> Result<()> {
        if self.advance_term(ctx, term, None, true)?
            || self.state != State::Candidate
            || term != self.term
            || !granted
            || Some(&cid) != self.vote_cid.as_ref()
        {
            return Ok(());
        }
        self.votes.insert(from.clone());
        self.pongs.insert(from, ctx.executor.timems());
        if self.votes.len() < self.quorum {
            return Ok(());
        }
        self.state = State::Leader;
        self.leader = Some(self.id.clone());
        for timer in [self.election_timer.take(), self.vote_timer.take()]
            .into_iter()
            .flatten()
        {
            ctx.executor.cancel(timer);
        }
        self.start_run(ctx, self.member_nonce.clone())?;
        self.admitted
            .insert(self.id.clone(), self.member_nonce.clone());
        for to in self.nodes.clone() {
            if to != self.id {
                let id = self.operation()?;
                self.replication.insert(
                    to,
                    Replication {
                        id,
                        term: self.term,
                        next_index: ctx.store.log.seq + 1,
                        match_index: -1,
                        cid: None,
                        retry_timer: None,
                        cancelled: false,
                        heartbeat_cids: Default::default(),
                    },
                );
            }
        }
        let interval = self.rpc_timeout();
        self.heartbeat_timer = Some(ctx.executor.after(interval, Task::Heartbeat, interval)?);
        self.leader_changed(ctx)?;
        self.ready_changed(ctx)
    }
    fn start_run(&mut self, ctx: &mut Context<'_>, run: String) -> Result<()> {
        ctx.store.reset_run(&run)?;
        self.run = Some(run);
        self.applied_seq = 0;
        self.commit_seq = 0;
        self.ready = true;
        self.established = false;
        Ok(())
    }
    pub(crate) fn ready_changed(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.state == State::Leader {
            for (to, id) in self
                .replication
                .iter()
                .map(|(to, s)| (to.clone(), s.id))
                .collect::<Vec<_>>()
            {
                self.heartbeat_follower(ctx, &to, id)?;
            }
            self.pump_leader(ctx)?;
        }
        Ok(())
    }
    pub(crate) fn append_entries(
        &mut self,
        ctx: &mut Context<'_>,
        entries: Vec<Vec<u8>>,
        kind: AppendKind,
    ) -> Result<i64> {
        if self.state != State::Leader {
            return Err(Error::new(Code::NotLeader, "node not leader"));
        }
        let entries: Vec<_> = entries
            .into_iter()
            .map(|entry| LogEntry { entry })
            .collect();
        ctx.store.log.append_batch(&entries, None)?;
        let seq = ctx.store.log.seq;
        let id = self.operation()?;
        let timer = ctx
            .executor
            .after(self.opts.append_timeout, Task::AppendTimeout { id }, 0)?;
        self.append_waiters
            .insert(id, AppendWaiter { seq, timer, kind });
        let states: Vec<_> = self
            .replication
            .iter()
            .map(|(to, s)| (to.clone(), s.id))
            .collect();
        for (to, id) in states {
            self.replicate(ctx, &to, id)?;
        }
        Ok(seq)
    }
    pub(crate) fn finish_append(&mut self, ctx: &mut Context<'_>, id: u64, error: Option<Error>) {
        if let Some(waiter) = self.append_waiters.remove(&id) {
            ctx.executor.cancel(waiter.timer);
            ctx.executor.enqueue(Task::AppendComplete {
                kind: waiter.kind,
                error,
            });
        }
    }
    pub(crate) fn append_complete(
        &mut self,
        ctx: &mut Context<'_>,
        kind: AppendKind,
        error: Option<Error>,
    ) -> Result<()> {
        match kind {
            AppendKind::Command { id } => {
                if let Some(error) = error {
                    self.protocol_failure(ctx, id, error)?;
                } else {
                    self.pump_leader(ctx)?;
                }
            }
            AppendKind::RepairBegin { id } => {
                if self
                    .repair
                    .donor
                    .as_ref()
                    .is_some_and(|donor| donor.id == id)
                {
                    if let Some(error) = error {
                        self.fatal(ctx, error);
                    } else {
                        ctx.executor.enqueue(Task::ApplyReady);
                    }
                }
            }
        }
        Ok(())
    }
    fn check_commit(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.state != State::Leader {
            return Ok(());
        }
        let mut matches = vec![ctx.store.log.seq];
        matches.extend(
            self.followers(ctx.executor.timems())
                .iter()
                .map(|id| self.replication.get(id).map_or(-1, |s| s.match_index)),
        );
        matches.sort_unstable_by(|a, b| b.cmp(a));
        let seq = matches.get(self.quorum - 1).copied().unwrap_or(-1);
        if seq <= self.commit_seq {
            return Ok(());
        }
        self.advance_commit(ctx, seq);
        let ids: Vec<_> = self
            .append_waiters
            .iter()
            .filter(|(_, w)| w.seq <= seq)
            .map(|(id, _)| *id)
            .collect();
        for id in ids {
            self.finish_append(ctx, id, None);
        }
        // Applying SYNC can immediately send the next CMD with this commit position.
        ctx.executor.enqueue(Task::NotifyCommit { seq });
        Ok(())
    }
    pub(crate) fn notify_commit(&mut self, ctx: &mut Context<'_>, seq: i64) -> Result<()> {
        if self.state != State::Leader || self.commit_seq != seq {
            return Ok(());
        }
        let states: Vec<_> = self
            .replication
            .iter()
            .map(|(to, s)| (to.clone(), s.id))
            .collect();
        for (to, id) in states {
            let state = &self.replication[&to];
            if state.cancelled || !self.admitted.contains_key(&to) {
                self.heartbeat_follower(ctx, &to, id)?;
                continue;
            }
            let append = state.cid.as_ref().and_then(|cid| self.requests.get(cid));
            if state.match_index >= seq
                && append.is_some_and(
                    |r| matches!(&r.message, Rpc::Append { commit_seq, .. } if *commit_seq == seq),
                )
            {
                continue;
            }
            let cid = self.random.cid();
            self.send(
                ctx,
                to,
                Rpc::Commit {
                    cid,
                    term: self.term,
                    seq,
                },
            );
        }
        Ok(())
    }
    pub(crate) fn request(
        &mut self,
        ctx: &mut Context<'_>,
        to: String,
        message: Rpc,
        timeout: u64,
        kind: RequestKind,
        timeout_error: Error,
    ) -> Result<String> {
        let cid = message
            .cid()
            .ok_or_else(|| Error::new(Code::RaftIllegal, "request has no CID"))?
            .to_owned();
        if self.requests.contains_key(&cid) {
            return Err(Error::new(
                Code::RaftIllegal,
                "request CID is already pending",
            ));
        }
        let timer = ctx
            .executor
            .after(timeout, Task::RequestTimeout { cid: cid.clone() }, 0)?;
        self.requests.insert(
            cid.clone(),
            PendingRequest {
                to: to.clone(),
                timer,
                kind,
                timeout: timeout_error,
                member_nonce: self.peer_nonces.get(&to).cloned(),
                message: message.clone(),
            },
        );
        self.send(ctx, to, message);
        Ok(cid)
    }
    pub(crate) fn heartbeat_follower(
        &mut self,
        ctx: &mut Context<'_>,
        to: &str,
        id: u64,
    ) -> Result<()> {
        if self.state != State::Leader
            || !self
                .replication
                .get(to)
                .is_some_and(|s| s.id == id && s.term == self.term)
        {
            return Ok(());
        }
        let cid = self.random.cid();
        let message = Rpc::Append {
            cid: cid.clone(),
            term: self.term,
            seq_p: ctx.store.log.seq,
            repair_required: false,
            established: self.established,
            commit_seq: self.commit_seq,
            data: None,
            repl_cancelled: Some(self.replication[to].cancelled),
        };
        let kind = RequestKind::Heartbeat {
            to: to.into(),
            id,
            term: self.term,
            cid: cid.clone(),
        };
        self.request(
            ctx,
            to.into(),
            message,
            self.opts.election_timeout,
            kind,
            Error::new(Code::HeartbeatTimeout, "heartbeat timeout"),
        )?;
        self.replication
            .get_mut(to)
            .expect("state checked")
            .heartbeat_cids
            .insert(cid);
        Ok(())
    }
    pub(crate) fn heartbeat(&mut self, ctx: &mut Context<'_>) -> Result<()> {
        if self.state != State::Leader {
            return Ok(());
        }
        if self.followers(ctx.executor.timems()).len() + 1 < self.quorum {
            return self.follower(ctx, None, true);
        }
        let states: Vec<_> = self
            .replication
            .iter()
            .map(|(to, s)| (to.clone(), s.id))
            .collect();
        for (to, id) in states {
            self.heartbeat_follower(ctx, &to, id)?;
        }
        Ok(())
    }
    pub(crate) fn replicate(&mut self, ctx: &mut Context<'_>, to: &str, id: u64) -> Result<()> {
        let Some(state) = self.replication.get(to) else {
            return Ok(());
        };
        if self.state != State::Leader
            || state.id != id
            || state.term != self.term
            || !self.ready
            || self.admitted.get(to) != self.peer_nonces.get(to)
            || state.cancelled
            || state.cid.is_some()
            || state.retry_timer.is_some()
        {
            return Ok(());
        }
        let begin = state.next_index;
        if begin > ctx.store.log.seq {
            return Ok(());
        }
        let seq_p = begin - 1;
        let required = seq_p.max(0);
        if required < ctx.store.log.begin {
            self.replication
                .get_mut(to)
                .expect("state checked")
                .cancelled = true;
            self.warn(
                ctx,
                Error::new(
                    Code::ReplForgot,
                    format!(
                        "replication wants forgotten {required} have {}",
                        ctx.store.log.begin
                    ),
                ),
            );
            return Ok(());
        }
        let mut bytes = 0usize;
        let mut rows = 0usize;
        for size in ctx.store.log.sizes(begin, self.opts.rpc_max)? {
            if rows > 0 && bytes.saturating_add(size) > self.opts.rpc_max_bytes {
                break;
            }
            bytes = bytes
                .checked_add(size)
                .ok_or_else(|| Error::new(Code::RaftIllegal, "replication page size overflow"))?;
            rows += 1;
        }
        if rows == 0 {
            return Err(Error::new(Code::RaftIllegal, "replication page is missing"));
        }
        let data: Vec<_> = ctx
            .store
            .log
            .range(begin, ctx.store.log.seq, rows)?
            .into_iter()
            .map(|r| LogEntry { entry: r.entry })
            .collect();
        if data.is_empty() {
            return Err(Error::new(Code::RaftIllegal, "replication page is missing"));
        }
        let matched = seq_p
            .checked_add(data.len() as i64)
            .ok_or_else(|| Error::new(Code::RaftIllegal, "replication sequence overflow"))?;
        let cid = self.random.cid();
        let message = Rpc::Append {
            cid: cid.clone(),
            term: self.term,
            seq_p,
            repair_required: false,
            established: self.established,
            commit_seq: self.commit_seq,
            data: Some(data),
            repl_cancelled: None,
        };
        let kind = RequestKind::Replication {
            to: to.into(),
            id,
            term: self.term,
            begin,
            seq_p,
            matched,
        };
        self.request(
            ctx,
            to.into(),
            message,
            self.opts.append_timeout,
            kind,
            Error::new(Code::RpcTimeout, "append timeout"),
        )?;
        let interval = Self::three_tenths(self.opts.append_timeout);
        let timer = ctx.executor.after(
            interval,
            Task::Resend {
                to: to.into(),
                id,
                cid: cid.clone(),
            },
            interval,
        )?;
        let state = self.replication.get_mut(to).expect("state checked");
        state.cid = Some(cid);
        state.retry_timer = Some(timer);
        Ok(())
    }
    pub(crate) fn request_complete(
        &mut self,
        ctx: &mut Context<'_>,
        request: PendingRequest,
        mut error: Option<Error>,
        reply: Option<Rpc>,
    ) -> Result<()> {
        match request.kind {
            RequestKind::Heartbeat { to, id, term, cid } => {
                let Some(state) = self.replication.get_mut(&to).filter(|s| s.id == id) else {
                    return Ok(());
                };
                state.heartbeat_cids.remove(&cid);
                if self.state != State::Leader || self.term != term {
                    return Ok(());
                }
                if reply.as_ref().is_some_and(|r| r.term() != Some(term)) {
                    error = Some(Error::new(Code::TermDiff, "node term different"));
                }
                if let Some(error) = error {
                    self.warn(ctx, error);
                    return Ok(());
                }
                self.pongs.insert(to.clone(), ctx.executor.timems());
                if !self.established
                    && let Some(Rpc::Ack { fields, .. }) = reply
                    && fields.ready == Some(true)
                    && let Some(nonce) = &request.member_nonce
                    && self.admitted.get(&to) != Some(nonce)
                {
                    self.admitted.insert(to.clone(), nonce.clone());
                    state.match_index = 0;
                    state.next_index = 1;
                    ctx.executor.enqueue(Task::ReadyChanged);
                }
                if state.match_index < ctx.store.log.seq {
                    state.next_index = state.next_index.min(ctx.store.log.seq);
                }
                self.check_commit(ctx)?;
                ctx.executor.enqueue(Task::Replicate { to, id });
            }
            RequestKind::Replication {
                to,
                id,
                term,
                begin,
                seq_p,
                matched,
            } => {
                let Some(state) = self.replication.get_mut(&to).filter(|s| s.id == id) else {
                    return Ok(());
                };
                if let Some(timer) = state.retry_timer.take() {
                    ctx.executor.cancel(timer);
                }
                state.cid = None;
                if self.state != State::Leader || self.term != term || state.cancelled {
                    return Ok(());
                }
                if reply.as_ref().is_some_and(|r| r.term() != Some(term)) {
                    error = Some(Error::new(Code::TermDiff, "node term different"));
                }
                if let Some(error) = error {
                    let code = error.code;
                    self.warn(ctx, error);
                    if code == Some(Code::ReplForgot) {
                        self.replication.get_mut(&to).unwrap().cancelled = true;
                        return Ok(());
                    }
                    if code == Some(Code::ReplBacktrack) {
                        if seq_p < 0 {
                            self.replication.get_mut(&to).unwrap().cancelled = true;
                            self.warn(ctx, Error::new(Code::RaftIllegal, "genesis rejected"));
                            return Ok(());
                        }
                        self.pongs.insert(to.clone(), ctx.executor.timems());
                        let mut next = begin - 1;
                        if let Some(Rpc::Err {
                            term: reply_term,
                            log_seq: Some(log_seq),
                            ..
                        }) = reply
                            && reply_term == term
                            && log_seq >= -1
                            && let Some(hint) = log_seq.checked_add(1)
                        {
                            next = next.min(hint);
                        }
                        let state = self.replication.get_mut(&to).unwrap();
                        state.next_index = state.next_index.min(next);
                        ctx.executor.enqueue(Task::Replicate { to, id });
                    } else {
                        let timer = ctx.executor.after(
                            self.retryms(),
                            Task::RetryReplicate { to: to.clone(), id },
                            0,
                        )?;
                        self.replication.get_mut(&to).unwrap().retry_timer = Some(timer);
                    }
                    return Ok(());
                }
                self.pongs.insert(to.clone(), ctx.executor.timems());
                let next = matched.checked_add(1).ok_or_else(|| {
                    Error::new(Code::RaftIllegal, "replication sequence overflow")
                })?;
                let state = self.replication.get_mut(&to).unwrap();
                state.match_index = state.match_index.max(matched);
                state.next_index = state.next_index.max(next);

                self.check_commit(ctx)?;
                ctx.executor.enqueue(Task::Replicate { to, id });
            }
            RequestKind::Repair(task) => {
                self.repair_response(ctx, task, error, reply)?;
            }
            RequestKind::Forward { mut request } => {
                if let Some(mut error) = error {
                    if reply
                        .as_ref()
                        .and_then(Rpc::error)
                        .and_then(|e| e.stack.as_ref())
                        .is_none()
                    {
                        error.stack = None;
                    }
                    if !request.replied {
                        request.replied = true;
                        ctx.outputs.push(crate::rpc::Output {
                            to: "gate".into(),
                            message: crate::rpc::OutputMessage::Client(
                                crate::rpc::ClientReply::Err {
                                    client_id: request.call_id,
                                    error,
                                },
                            ),
                        });
                    }
                } else if let Some(Rpc::Ack {
                    fields:
                        ReplyFields {
                            cmd_seq: Some(seq),
                            results: Some(outcomes),
                            ..
                        },
                    ..
                }) = reply
                {
                    self.reply(ctx, &mut request, None, seq, Some(outcomes));
                } else {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "forward completion is not command result",
                    ));
                }
            }
        }
        Ok(())
    }
    fn validate_ack(&self, request: &PendingRequest, message: &Rpc) -> Result<bool> {
        if matches!(message, Rpc::Err { .. }) {
            return Ok(true);
        }
        match (&request.kind, message) {
            (
                RequestKind::Heartbeat { term, .. } | RequestKind::Replication { term, .. },
                Rpc::Ack {
                    term: reply_term,
                    fields,
                    ..
                },
            ) => {
                if reply_term < term {
                    return Ok(false);
                }
                let heartbeat = matches!(request.kind, RequestKind::Heartbeat { .. });
                let min = if heartbeat { -1 } else { 0 };
                if fields.seq.is_none_or(|seq| seq < min) {
                    return Err(Error::new(Code::RpcIllegal, "append ACK seq is illegal"));
                }
                Ok(true)
            }
            (
                RequestKind::Forward { request },
                Rpc::Ack {
                    fields:
                        ReplyFields {
                            cmd_seq, results, ..
                        },
                    ..
                },
            ) => {
                if cmd_seq.is_none_or(|seq| seq < 0)
                    || results
                        .as_ref()
                        .is_none_or(|r| r.len() != request.items.len())
                {
                    return Err(Error::new(
                        Code::MonsterIllegal,
                        "command result fields are illegal",
                    ));
                }
                Ok(true)
            }
            (RequestKind::Repair(..), Rpc::Ack { .. }) => Ok(true),
            _ => Err(Error::new(Code::RpcIllegal, "ACK shape is illegal")),
        }
    }
    #[allow(clippy::too_many_arguments)] // The already-validated append fields.
    fn append_request(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        cid: String,
        term: i64,
        run: String,
        repair_required: bool,
        established: bool,
        seq_p: i64,
        commit_seq: i64,
        data: Option<Vec<LogEntry>>,
        repl_cancelled: Option<bool>,
    ) -> Result<()> {
        if term < self.term {
            self.rpc_error(
                ctx,
                from,
                cid,
                Error::new(Code::TermDiff, "term is lesser"),
                None,
            );
            return Ok(());
        }
        if self.run.as_ref().is_some_and(|r| r != &run) || self.state == State::Leader {
            self.fatal(
                ctx,
                Error::new(Code::NotLeader, "new leader replaces application run"),
            );
            return Ok(());
        }
        self.advance_term(ctx, term, Some(from.clone()), true)?;
        if self.state != State::Follower || self.leader.as_ref() != Some(&from) {
            self.follower(ctx, Some(from.clone()), true)?;
        }
        if self.run.is_none() {
            if repair_required {
                self.run = Some(run.clone());
                self.repair_needed = true;
            } else {
                self.start_run(ctx, run.clone())?;
            }
        }
        self.reset_election(ctx)?;
        if repair_required {
            return self.start_target(ctx, from, run);
        }
        if self.repair_needed {
            return Ok(());
        }
        if !self.ready {
            return Ok(());
        }
        self.established |= established;
        if repl_cancelled == Some(true) {
            return self.replication_cancelled(ctx);
        }
        let mut matched = ctx.store.log.seq == seq_p;
        let count = data.as_ref().map_or(0, Vec::len) as i64;
        if let Some(data) = data {
            if !matched {
                if ctx.store.log.begin > 0 && seq_p.max(0) < ctx.store.log.begin {
                    let error = Error::new(
                        Code::ReplForgot,
                        format!(
                            "rx append wants forgotten {seq_p} have {}",
                            ctx.store.log.begin
                        ),
                    );
                    self.warn(ctx, error.clone());
                    self.rpc_error(ctx, from, cid, error, None);
                    return Ok(());
                }
                let previous = self.entry(ctx, seq_p)?;
                if seq_p >= 0 && previous.is_none() {
                    self.rpc_error(
                        ctx,
                        from,
                        cid,
                        Error::new(
                            Code::ReplBacktrack,
                            format!("predecessor mismatch at {seq_p}"),
                        ),
                        Some(ctx.store.log.seq),
                    );
                    return Ok(());
                }
                let mut same = 0;
                for (index, want) in data.iter().enumerate() {
                    let have = self.entry(ctx, seq_p + 1 + index as i64)?;
                    if have.is_none_or(|have| have.entry != want.entry) {
                        break;
                    }
                    same += 1;
                }
                if same < data.len() {
                    let trim = seq_p + same as i64;
                    if trim < self.commit_seq {
                        return Err(Error::new(
                            Code::RaftIllegal,
                            format!(
                                "rx append cannot trim committed {} to {trim}",
                                self.commit_seq
                            ),
                        ));
                    }
                    ctx.store.log.trim(trim)?;
                    ctx.store.log.append_batch(&data[same..], Some(trim + 1))?;
                }
            } else {
                ctx.store.log.append_batch(&data, Some(seq_p + 1))?;
            }
            matched = true;
        }
        if matched {
            self.advance_commit(ctx, commit_seq.min(seq_p + count));
        }
        let seq = seq_p
            .checked_add(1)
            .ok_or_else(|| Error::new(Code::RaftIllegal, "append ACK sequence overflow"))?;
        self.send(
            ctx,
            from,
            Rpc::Ack {
                cid,
                term: self.term,
                fields: ReplyFields {
                    seq: Some(seq),
                    ready: Some(!self.established),
                    ..Default::default()
                },
            },
        );
        Ok(())
    }
    fn advance_commit(&mut self, ctx: &mut Context<'_>, seq: i64) {
        if seq > self.commit_seq {
            self.commit_seq = seq;
            self.event(
                ctx,
                Event::Commit {
                    status: self.status(ctx),
                    seq,
                },
            );
            ctx.executor.enqueue(Task::ApplyReady);
        }
    }
    pub(crate) fn three_tenths(value: u64) -> u64 {
        (value / 10) * 3 + ((value % 10) * 3).div_ceil(10)
    }
    fn output_peer(&self, ctx: &mut Context<'_>, to: String, to_nonce: Option<String>, rpc: Rpc) {
        ctx.outputs.push(Output {
            to,
            message: OutputMessage::Cluster(RpcEnvelope {
                from: self.id.clone(),
                member_nonce: self.member_nonce.clone(),
                to_nonce,
                run: self.run.clone(),
                rpc,
            }),
        });
    }
    pub(crate) fn send(&mut self, ctx: &mut Context<'_>, to: String, mut rpc: Rpc) {
        let nonce = self.peer_nonces.get(&to).cloned();
        if let Rpc::Append {
            repair_required, ..
        } = &mut rpc
        {
            *repair_required = self.established && self.admitted.get(&to) != nonce.as_ref();
        }
        let cid = rpc.cid().expect("all peer messages have CID").to_owned();
        if let Some(req) = self.requests.get_mut(&cid).filter(|req| req.to == to) {
            req.member_nonce = nonce.clone();
        } else if (nonce.is_none() || matches!(rpc, Rpc::VoteRequest { .. }))
            && !matches!(rpc, Rpc::Nonce { .. })
        {
            self.discoveries.insert(
                (to.clone(), cid),
                Discovery {
                    message: rpc.clone(),
                    nonce: nonce.clone(),
                    until: ctx.executor.timems().saturating_add(self.rpc_timeout()),
                },
            );
        }
        self.output_peer(ctx, to, nonce, rpc);
    }
    pub(crate) fn expire_discovery(&mut self, now: u64) {
        self.discoveries.retain(|_, d| d.until > now);
        self.challenges.retain(|_, c| c.until > now);
    }
    fn learn_peer(&mut self, ctx: &mut Context<'_>, from: &str, nonce: &str) {
        if self.peer_nonces.get(from).is_some_and(|n| n == nonce) {
            return;
        }
        self.peer_nonces.insert(from.to_owned(), nonce.to_owned());
        self.votes.remove(from);
        self.admitted.remove(from);
        self.pongs.insert(from.to_owned(), ctx.executor.timems());
        if let Some(state) = self.replication.get_mut(from) {
            if let Some(timer) = state.retry_timer.take() {
                ctx.executor.cancel(timer)
            }
            state.cancelled = false;
            state.match_index = -1;
            state.next_index = ctx.store.log.seq + 1;
        }
    }
    fn discover(
        &mut self,
        ctx: &mut Context<'_>,
        from: String,
        nonce: String,
        cid: String,
        requested: Option<String>,
    ) -> Result<()> {
        if self.challenges.get(&from).is_some_and(|c| c.cid == cid) {
            if self.challenges[&from].claimed_nonce != requested.as_deref().unwrap_or_default() {
                return Ok(());
            }
            let challenge = self.challenges.remove(&from).unwrap();
            let current = self.peer_nonces.get(&from);
            if current != challenge.nonce.as_ref() && current != Some(&nonce) {
                return Ok(());
            }
            self.learn_peer(ctx, &from, &nonce);
            if challenge.claimed_nonce == nonce {
                ctx.executor
                    .enqueue(Task::Peer(Box::new(challenge.message)));
            }
            return Ok(());
        }
        let key = (from.clone(), cid.clone());
        let waiting = self
            .discoveries
            .get(&key)
            .map(|d| (&d.message, &d.nonce))
            .or_else(|| {
                self.requests
                    .get(&cid)
                    .filter(|r| r.to == from)
                    .map(|r| (&r.message, &r.member_nonce))
            });
        let Some((original, expected)) = waiting else {
            return Ok(());
        };
        if &requested != expected
            || (matches!(original, Rpc::VoteRequest { .. })
                && (self.state != State::Candidate || self.vote_cid.as_ref() != Some(&cid)))
        {
            return Ok(());
        }
        let current = self.peer_nonces.get(&from);
        if current != expected.as_ref() && current != Some(&nonce) {
            return Ok(());
        }
        let original = original.clone();
        self.discoveries.remove(&key);
        self.learn_peer(ctx, &from, &nonce);
        self.send(ctx, from, original);
        Ok(())
    }
    pub(crate) fn receive(
        &mut self,
        ctx: &mut Context<'_>,
        packet: crate::peer::Incoming,
    ) -> Result<()> {
        // Only an admitted startup can receive a request-specific response.
        if packet.to != self.id || packet.from == self.id || !self.nodes.contains(&packet.from) {
            return Ok(());
        }
        let kind = packet.kind;
        let sender = &packet.member_nonce;
        let from = &packet.from;
        if packet.to_nonce.as_ref() != Some(&self.member_nonce) || kind == Kind::NonceRequest {
            if kind != Kind::Nonce {
                self.output_peer(
                    ctx,
                    from.clone(),
                    Some(sender.clone()),
                    Rpc::Nonce {
                        cid: packet.cid,
                        requested_nonce: packet.to_nonce,
                    },
                );
            }
            return Ok(());
        }
        if kind == Kind::Nonce {
            if let Ok(Rpc::Nonce {
                cid,
                requested_nonce,
            }) = packet.body.parse(&packet.cid)
            {
                self.discover(ctx, packet.from, packet.member_nonce, cid, requested_nonce)?;
            }
            return Ok(());
        }
        if !matches!(kind, Kind::VoteRequest | Kind::Vote | Kind::Append) && packet.run != self.run
        {
            return Ok(());
        }
        if !matches!(kind, Kind::Ack | Kind::Err | Kind::Vote)
            && self.peer_nonces.get(from) != Some(sender)
        {
            if !self.challenges.contains_key(from) {
                let cid = self.random.cid();
                self.output_peer(
                    ctx,
                    from.clone(),
                    Some(sender.clone()),
                    Rpc::NonceRequest { cid: cid.clone() },
                );
                self.challenges.insert(
                    from.clone(),
                    Challenge {
                        cid,
                        claimed_nonce: sender.clone(),
                        nonce: self.peer_nonces.get(from).cloned(),
                        until: ctx.executor.timems().saturating_add(self.rpc_timeout()),
                        message: packet,
                    },
                );
            }
            return Ok(());
        }
        let message = match packet.body.parse(&packet.cid).and_then(|rpc| {
            if matches!(rpc, Rpc::Append { .. }) && packet.run.is_none() {
                Err(Error::new(Code::RpcIllegal, "append run is illegal"))
            } else {
                Ok(rpc)
            }
        }) {
            Ok(message) => message,
            Err(error) => {
                match kind {
                    Kind::VoteRequest => self.send(
                        ctx,
                        packet.from,
                        Rpc::Vote {
                            cid: packet.cid,
                            term: self.term,
                            vote_granted: false,
                        },
                    ),
                    Kind::Append | Kind::Forward | Kind::Repair => {
                        self.rpc_error(ctx, packet.from, packet.cid, error.clone(), None)
                    }
                    _ => {}
                }
                self.warn(ctx, error);
                return Ok(());
            }
        };
        let from = packet.from;
        let sender = packet.member_nonce;
        let run = packet.run;
        match message {
            rpc @ (Rpc::Ack { .. } | Rpc::Err { .. }) => {
                let cid = rpc.cid().unwrap().to_owned();
                let Some(w) = self.requests.get(&cid).filter(|w| {
                    w.to == from
                        && w.member_nonce.as_ref() == Some(&sender)
                        && self.peer_nonces.get(&from) == Some(&sender)
                }) else {
                    return Ok(());
                };
                match self.validate_ack(w, &rpc) {
                    Ok(true) => {}
                    Ok(false) => return Ok(()),
                    Err(error) => {
                        self.warn(ctx, error);
                        return Ok(());
                    }
                }
                self.advance_term(ctx, rpc.term().unwrap(), None, true)?;
                if let Some(w) = self.requests.remove(&cid) {
                    ctx.executor.cancel(w.timer);
                    ctx.executor.enqueue(Task::RequestComplete {
                        request: Box::new(w),
                        error: rpc.error().cloned(),
                        reply: Some(Box::new(rpc)),
                    });
                }
            }
            Rpc::Commit { term, seq, .. } => {
                if self.state == State::Follower
                    && self.leader.as_ref() == Some(&from)
                    && term == self.term
                    && self.ready
                    && !self.repair_needed
                    && seq == ctx.store.log.seq
                {
                    self.advance_commit(ctx, seq);
                }
            }
            Rpc::VoteRequest { cid, term } => self.vote_request(ctx, from, cid, term)?,
            Rpc::Vote {
                cid,
                term,
                vote_granted,
            } => {
                if self.peer_nonces.get(&from) == Some(&sender) {
                    self.vote_reply(ctx, from, cid, term, vote_granted)?;
                }
            }
            Rpc::Append {
                cid,
                term,
                seq_p,
                commit_seq,
                repair_required,
                established,
                data,
                repl_cancelled,
            } => {
                if let Some(run) = run {
                    self.append_request(
                        ctx,
                        from,
                        cid,
                        term,
                        run,
                        repair_required,
                        established,
                        seq_p,
                        commit_seq,
                        data,
                        repl_cancelled,
                    )?;
                }
            }
            other => self.receive_monster(ctx, from, other)?,
        }
        Ok(())
    }
}
