//! Cluster RPCs encoded with the shared peer.proto schema.
use crate::{
    Value,
    error::{Code, Error, Result},
    log::LogEntry,
    protocol::{Envelope, Outcome},
    repair::types::is_run,
    rpc::{RepairSource, ReplyFields, Rpc, RpcEnvelope},
    wire::{self, Digest},
};
use bytes::{BufMut, Bytes, BytesMut};
use prost::Message;

pub mod proto {
    include!("proto/monsterxt.rs");
}
use proto::peer::Body;

pub const GATE_PEER_PREFIX: u8 = 0x01;

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct GateEnvelope {
    pub to: String,
    pub from: String,
    pub run: String,
    pub body: GateRpc,
}

#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub enum GateRpc {
    Sample { timestamp: u64, data: Bytes },
}

pub fn is_gate_peer(payload: &[u8]) -> bool {
    payload.first().copied() == Some(GATE_PEER_PREFIX)
}

pub fn encode_gate_peer(envelope: &GateEnvelope) -> Result<Bytes> {
    if envelope.to.is_empty() || envelope.from.is_empty() {
        return Err(illegal("gate envelope"));
    }
    let body = match &envelope.body {
        GateRpc::Sample { timestamp, data } => proto::gate_peer::Body::Sample(proto::Sample {
            timestamp: Some(*timestamp),
            data: data.clone(),
        }),
    };
    let message = proto::GatePeer {
        to: envelope.to.clone(),
        from: envelope.from.clone(),
        run: parse_nonce64(&envelope.run)?,
        body: Some(body),
    };
    let len = 1 + message.encoded_len();
    check_len(len)?;
    let mut buf = BytesMut::with_capacity(len);
    buf.put_u8(GATE_PEER_PREFIX);
    message
        .encode(&mut buf)
        .map_err(|e| Error::new(Code::RpcIllegal, format!("gate peer encode {e}")))?;
    Ok(buf.freeze())
}

pub fn decode_gate_peer(payload: &[u8]) -> Result<GateEnvelope> {
    if !is_gate_peer(payload) {
        return Err(illegal("gate peer prefix"));
    }
    check_len(payload.len())?;
    let peer = proto::GatePeer::decode(&payload[1..])
        .map_err(|e| Error::new(Code::FrameCorrupt, format!("gate peer message decode {e}")))?;
    if peer.to.is_empty() || peer.from.is_empty() {
        return Err(illegal("gate envelope"));
    }
    let run = format_nonce64(peer.run)?;
    let body = match required(peer.body, "gate body")? {
        proto::gate_peer::Body::Sample(v) => GateRpc::Sample {
            timestamp: required(v.timestamp, "sample timestamp")?,
            data: v.data,
        },
    };
    Ok(GateEnvelope {
        to: peer.to,
        from: peer.from,
        run,
        body,
    })
}

fn illegal(field: &str) -> Error {
    Error::new(Code::RpcIllegal, format!("peer {field} is illegal"))
}
fn required<T>(value: Option<T>, field: &str) -> Result<T> {
    value.ok_or_else(|| illegal(field))
}

fn parse_nonce64(value: &str) -> Result<u64> {
    if !is_run(value) {
        return Err(illegal("nonce"));
    }
    u64::from_str_radix(value, 16).map_err(|_| illegal("nonce"))
}
fn format_nonce64(value: u64) -> Result<String> {
    if value == 0 {
        return Err(illegal("nonce"));
    }
    Ok(format!("{value:016x}"))
}
fn req_cid(value: Option<u64>) -> Result<u64> {
    value.filter(|cid| *cid >= 1).ok_or_else(|| illegal("cid"))
}
fn digest(bytes: Bytes) -> Result<Digest> {
    Digest::from_slice(&bytes).ok_or_else(|| illegal("digest"))
}
fn binary_digest(digest: Digest) -> Bytes {
    Bytes::copy_from_slice(digest.as_slice())
}
fn size(value: u64) -> Result<usize> {
    if value > (1 << 53) - 1 {
        return Err(illegal("size"));
    }
    usize::try_from(value).map_err(|_| illegal("size"))
}

fn ack_body(term: i64, fields: ReplyFields) -> Result<Body> {
    let term = Some(term);
    let seq = fields.seq;
    Ok(if let Some(pages) = fields.pages {
        Body::RepairPagesAck(proto::RepairPagesAck {
            term,
            seq,
            pages,
            start: required(fields.start, "start")?
                .try_into()
                .map_err(|_| illegal("start"))?,
            page_count: required(fields.page_count, "pageCount")?,
            digest: fields.digest.map(binary_digest),
        })
    } else if let Some(data) = fields.data {
        Body::RepairRamAck(proto::RepairRamAck {
            term,
            seq,
            start: required(fields.start, "start")? as u64,
            data,
        })
    } else if let Some(checkpoint) = fields.checkpoint_digest {
        Body::RepairInventoryAck(proto::RepairInventoryAck {
            term,
            seq,
            checkpoint_digest: binary_digest(checkpoint),
            db1_hash: binary_digest(required(fields.db1_hash, "db1Hash")?),
            db1_pages: required(fields.db1_pages, "db1Pages")?,
            ram_size: required(fields.ram_size, "ramSize")? as u64,
            repair_pages: required(fields.repair_pages, "repairPages")?.into(),
        })
    } else if let Some(cmd_seq) = fields.cmd_seq {
        let results = required(fields.results, "results")?
            .into_iter()
            .map(|Outcome::Fulfilled(bytes)| bytes)
            .collect();
        Body::CmdAck(proto::CmdAck {
            term,
            cmd_seq: Some(cmd_seq),
            results,
        })
    } else if let Some(ready) = fields.ready {
        Body::AppendAck(proto::AppendAck {
            term,
            seq,
            ready: Some(ready),
        })
    } else if seq.is_some() {
        Body::RepairInstalledAck(proto::RepairInstalledAck { term, seq })
    } else {
        Body::Ack(proto::Ack { term })
    })
}
fn body(rpc: Rpc) -> Result<Body> {
    Ok(match rpc {
        Rpc::Commit { term, seq } => Body::Commit(proto::Commit {
            term: Some(term),
            seq: Some(seq),
        }),
        Rpc::VoteRequest {
            term,
            term_p,
            seq_p,
            ..
        } => Body::VoteRequest(proto::VoteRequest {
            term: Some(term),
            term_p: Some(term_p),
            seq_p: Some(seq_p),
        }),
        Rpc::Vote {
            term, vote_granted, ..
        } => Body::Vote(proto::Vote {
            term: Some(term),
            vote_granted: Some(vote_granted),
        }),
        Rpc::Append {
            term,
            seq_p,
            term_p,
            commit_seq,
            repair_required,
            run_active,
            data,
            repl_cancelled,
            ..
        } => Body::Append(proto::Append {
            term: Some(term),
            seq_p: Some(seq_p),
            term_p: Some(term_p),
            commit_seq: Some(commit_seq),
            repair_required: Some(repair_required),
            run_active: Some(run_active),
            repl_cancelled,
            data: data
                .unwrap_or_default()
                .into_iter()
                .map(|record| proto::AppendEntry {
                    term: Some(record.term),
                    entry: record.entry.into(),
                })
                .collect(),
        }),
        Rpc::Ack { term, fields, .. } => ack_body(term, fields)?,
        Rpc::Err {
            term,
            error,
            log_seq,
            ..
        } => Body::Err(proto::ErrorReply {
            term: Some(term),
            message: error.message,
            code: error.code.map(Code::number),
            sql_code: error.sql_code,
            stack: error.stack,
            log_seq,
        }),
        Rpc::FwdCmd { term, items, .. } => Body::FwdCmd(proto::FwdCmd {
            term: Some(term),
            items,
        }),
        Rpc::MonsterOutcome { cmd_seq, digest } => Body::MonsterOutcome(proto::MonsterOutcome {
            cmd_seq: Some(cmd_seq),
            digest: binary_digest(digest),
        }),
        Rpc::MonsterOutcomeRequest { cmd_seq } => {
            Body::MonsterOutcomeRequest(proto::MonsterOutcomeRequest {
                cmd_seq: Some(cmd_seq),
            })
        }
        Rpc::MonsterTrap { cmd_seq } => Body::MonsterTrap(proto::MonsterTrap {
            cmd_seq: Some(cmd_seq),
        }),
        Rpc::RepairRequest { repair_nonce, .. } => Body::RepairRequest(proto::RepairRequest {
            repair_nonce: Some(parse_nonce64(&repair_nonce)?),
        }),
        Rpc::RepairStatus {
            seq, repair_nonce, ..
        } => Body::RepairStatus(proto::RepairStatus {
            seq,
            repair_nonce: Some(parse_nonce64(&repair_nonce)?),
        }),
        Rpc::RepairRead {
            seq,
            source,
            start,
            count,
            repair_nonce,
            ..
        } => Body::RepairRead(proto::RepairRead {
            seq: Some(seq),
            source: match source {
                RepairSource::Db1 => "db1",
                RepairSource::Ram => "ram",
            }
            .into(),
            start: start as u64,
            count: count as u64,
            repair_nonce: Some(parse_nonce64(&repair_nonce)?),
        }),
        Rpc::RepairInstalled {
            seq, repair_nonce, ..
        } => Body::RepairInstalled(proto::RepairInstalled {
            seq: Some(seq),
            repair_nonce: Some(parse_nonce64(&repair_nonce)?),
        }),
        Rpc::RepairCancel { seq, repair_nonce } => Body::RepairCancel(proto::RepairCancel {
            seq,
            repair_nonce: Some(parse_nonce64(&repair_nonce)?),
        }),
        Rpc::RepairReport {
            seq,
            checkpoint_digest,
            ..
        } => Body::RepairReport(proto::RepairReport {
            seq: Some(seq),
            checkpoint_digest: binary_digest(checkpoint_digest),
        }),
        Rpc::ClockReq { t1, dissent } => Body::ClockReq(proto::ClockReq {
            t1: Some(t1),
            dissent: (dissent != 0).then_some(i32::from(dissent)),
        }),
        Rpc::ClockRes { t1, t2, t3 } => Body::ClockRes(proto::ClockRes {
            t1: Some(t1),
            t2: Some(t2),
            t3: Some(t3),
        }),
    })
}

/// Each Proc independently encodes the exact bytes gated for transport.
pub fn encode(to: &str, message: RpcEnvelope) -> Result<Vec<u8>> {
    if to.is_empty() || message.from.is_empty() {
        return Err(illegal("member name"));
    }
    let cid = message.rpc.cid();
    if cid == Some(0) {
        return Err(illegal("cid"));
    }
    let frame = proto::Peer {
        to: to.to_owned(),
        from: message.from,
        cid,
        run: message.run.as_deref().map(parse_nonce64).transpose()?,
        body: Some(body(message.rpc)?),
    };
    check_len(frame.encoded_len())?;
    Ok(frame.encode_to_vec())
}
// Both Procs emit the destination (protobuf field 1) first. Gate can route
// their agreed output without decoding a potentially large repair payload.
pub(crate) fn destination(payload: &[u8]) -> Result<Option<&str>> {
    let Some(mut rest) = payload.strip_prefix(&[0x0a]) else {
        return Ok(None);
    };
    let len = prost::encoding::decode_varint(&mut rest).map_err(|_| illegal("destination"))?;
    let len = usize::try_from(len).map_err(|_| illegal("destination"))?;
    let name = rest.get(..len).ok_or_else(|| illegal("destination"))?;
    std::str::from_utf8(name)
        .map(Some)
        .map_err(|_| illegal("destination"))
}

fn check_len(len: usize) -> Result<()> {
    wire::validate_widths()?;
    let max_frame = wire::max_frame_bytes()?;
    if len == 0 || len > max_frame - wire::frame_bytes() {
        return Err(Error::new(
            Code::FrameCorrupt,
            "peer payload length is illegal",
        ));
    }
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Kind {
    Append,
    Commit,
    Ack,
    VoteRequest,
    Vote,
    Err,
    Forward,
    Repair,
    Outcome,
    Clock,
}
impl Kind {
    fn named(s: &str) -> Self {
        match s {
            "append" => Self::Append,
            "commit" => Self::Commit,
            "ack" => Self::Ack,
            "vote_request" => Self::VoteRequest,
            "vote" => Self::Vote,
            "err" => Self::Err,
            "fwd_cmd" => Self::Forward,
            "clock_req" | "clock_res" => Self::Clock,
            n if n.starts_with("repair_") => Self::Repair,
            _ => Self::Outcome,
        }
    }
    fn wire(body: &Body) -> Self {
        match body {
            Body::Append(_) => Self::Append,
            Body::Commit(_) => Self::Commit,
            Body::VoteRequest(_) => Self::VoteRequest,
            Body::Vote(_) => Self::Vote,
            Body::Err(_) => Self::Err,
            Body::FwdCmd(_) => Self::Forward,
            Body::ClockReq(_) | Body::ClockRes(_) => Self::Clock,
            Body::RepairRequest(_)
            | Body::RepairStatus(_)
            | Body::RepairRead(_)
            | Body::RepairInstalled(_)
            | Body::RepairCancel(_)
            | Body::RepairReport(_) => Self::Repair,
            Body::MonsterOutcome(_) | Body::MonsterOutcomeRequest(_) | Body::MonsterTrap(_) => {
                Self::Outcome
            }
            Body::Ack(_)
            | Body::AppendAck(_)
            | Body::CmdAck(_)
            | Body::RepairPagesAck(_)
            | Body::RepairRamAck(_)
            | Body::RepairInventoryAck(_)
            | Body::RepairInstalledAck(_) => Self::Ack,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ReceivedBody {
    Protobuf(Body),
    Named(Value),
}
impl ReceivedBody {
    pub(crate) fn parse(self, cid: Option<u64>) -> Result<Rpc> {
        match self {
            Self::Protobuf(body) => into_rpc(cid, body),
            Self::Named(value) => Rpc::parse(value),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Incoming {
    pub(crate) to: String,
    pub(crate) from: String,
    pub(crate) run: Option<String>,
    pub(crate) cid: Option<u64>,
    pub(crate) kind: Kind,
    pub(crate) body: ReceivedBody,
}
impl Incoming {
    pub fn parse(payload: Bytes) -> Result<Self> {
        check_len(payload.len())?;
        let p = proto::Peer::decode(payload).map_err(|error| {
            Error::new(Code::FrameCorrupt, format!("peer message decode {error}"))
        })?;
        if p.from.is_empty() || p.to.is_empty() {
            return Err(illegal("member name"));
        }
        if p.cid == Some(0) {
            return Err(illegal("cid"));
        }
        let body = required(p.body, "body")?;
        Ok(Self {
            to: p.to,
            from: p.from,
            run: p.run.map(format_nonce64).transpose()?,
            kind: Kind::wire(&body),
            body: ReceivedBody::Protobuf(body),
            cid: p.cid,
        })
    }

    // Direct callers of Engine::dispatch can supply the original named RPC.
    pub(crate) fn named(to: &str, from: String, message: Value) -> Result<Self> {
        let field = |key| crate::rpc::field(&message, key).ok_or_else(|| illegal(key));
        let run = match crate::rpc::field(&message, "run") {
            None => None,
            Some(v) if v.is_nil() => None,
            Some(v) => Some(
                v.as_str()
                    .filter(|s| is_run(s))
                    .map(str::to_owned)
                    .ok_or_else(|| illegal("run"))?,
            ),
        };
        let cid = match crate::rpc::field(&message, "cid") {
            None => None,
            Some(v) if v.is_nil() => None,
            Some(v) => Some(
                v.as_u64()
                    .filter(|c| *c >= 1)
                    .ok_or_else(|| illegal("cid"))?,
            ),
        };
        Ok(Self {
            to: to.to_owned(),
            from,
            run,
            cid,
            kind: Kind::named(field("type")?.as_str().ok_or_else(|| illegal("type"))?),
            body: ReceivedBody::Named(message),
        })
    }
}

pub fn decode(payload: &[u8]) -> Result<Envelope<RpcEnvelope>> {
    check_len(payload.len())?;
    let p = Incoming::parse(Bytes::copy_from_slice(payload))?;
    Ok(Envelope {
        to: p.to,
        message: RpcEnvelope {
            from: p.from,
            run: p.run,
            rpc: p.body.parse(p.cid)?,
        },
    })
}

fn into_rpc(cid: Option<u64>, body: Body) -> Result<Rpc> {
    let req_term = |v| required(v, "term");
    let req_seq = |v| required(v, "seq");
    let cmd = |v| required(v, "cmdSeq");
    let req_rn = |v| format_nonce64(required(v, "repairNonce")?);
    let ack = |term, fields| -> Result<Rpc> {
        Ok(Rpc::Ack {
            cid: req_cid(cid)?,
            term: req_term(term)?,
            fields,
        })
    };
    let rpc = match body {
        Body::Commit(v) => Rpc::Commit {
            term: req_term(v.term)?,
            seq: req_seq(v.seq)?,
        },
        Body::Append(v) => Rpc::Append {
            cid: req_cid(cid)?,
            term: req_term(v.term)?,
            seq_p: required(v.seq_p, "seqP")?,
            term_p: required(v.term_p, "termP")?,
            commit_seq: required(v.commit_seq, "commitSeq")?,
            repair_required: required(v.repair_required, "repairRequired")?,
            run_active: required(v.run_active, "runActive")?,
            repl_cancelled: v.repl_cancelled,
            data: (!v.data.is_empty())
                .then(|| {
                    v.data
                        .into_iter()
                        .map(|item| {
                            Ok(LogEntry {
                                term: required(item.term, "term")?,
                                entry: item.entry.to_vec(),
                            })
                        })
                        .collect::<Result<Vec<_>>>()
                })
                .transpose()?,
        },
        Body::VoteRequest(v) => Rpc::VoteRequest {
            cid: req_cid(cid)?,
            term: req_term(v.term)?,
            term_p: required(v.term_p, "termP")?,
            seq_p: required(v.seq_p, "seqP")?,
        },
        Body::Vote(v) => Rpc::Vote {
            cid: req_cid(cid)?,
            term: req_term(v.term)?,
            vote_granted: required(v.vote_granted, "voteGranted")?,
        },
        Body::Err(v) => Rpc::Err {
            cid: req_cid(cid)?,
            term: req_term(v.term)?,
            error: Error {
                message: v.message,
                code: v.code.map(Code::from_number),
                sql_code: v.sql_code,
                stack: v.stack,
            },
            log_seq: v.log_seq.filter(|s| *s >= -1),
        },
        Body::FwdCmd(v) => Rpc::FwdCmd {
            cid: req_cid(cid)?,
            term: req_term(v.term)?,
            items: v.items,
        },
        Body::MonsterOutcome(v) => Rpc::MonsterOutcome {
            cmd_seq: cmd(v.cmd_seq)?,
            digest: digest(v.digest)?,
        },
        Body::MonsterOutcomeRequest(v) => Rpc::MonsterOutcomeRequest {
            cmd_seq: cmd(v.cmd_seq)?,
        },
        Body::MonsterTrap(v) => Rpc::MonsterTrap {
            cmd_seq: cmd(v.cmd_seq)?,
        },
        Body::RepairRequest(v) => Rpc::RepairRequest {
            cid: req_cid(cid)?,
            repair_nonce: req_rn(v.repair_nonce)?,
        },
        Body::RepairStatus(v) => Rpc::RepairStatus {
            cid: req_cid(cid)?,
            seq: v.seq,
            repair_nonce: req_rn(v.repair_nonce)?,
        },
        Body::RepairRead(v) => Rpc::RepairRead {
            cid: req_cid(cid)?,
            seq: req_seq(v.seq)?,
            source: match v.source.as_str() {
                "db1" => RepairSource::Db1,
                "ram" => RepairSource::Ram,
                _ => return Err(illegal("repair source")),
            },
            start: size(v.start)?,
            count: size(v.count)?,
            repair_nonce: req_rn(v.repair_nonce)?,
        },
        Body::RepairInstalled(v) => Rpc::RepairInstalled {
            cid: req_cid(cid)?,
            seq: req_seq(v.seq)?,
            repair_nonce: req_rn(v.repair_nonce)?,
        },
        Body::RepairCancel(v) => Rpc::RepairCancel {
            seq: v.seq,
            repair_nonce: req_rn(v.repair_nonce)?,
        },
        Body::RepairReport(v) => Rpc::RepairReport {
            cid: req_cid(cid)?,
            seq: req_seq(v.seq)?,
            checkpoint_digest: digest(v.checkpoint_digest)?,
        },
        Body::ClockReq(v) => Rpc::ClockReq {
            t1: required(v.t1, "clock_req t1")?,
            dissent: match v.dissent.unwrap_or(0) {
                -1 => -1,
                0 => 0,
                1 => 1,
                _ => return Err(illegal("clock_req dissent")),
            },
        },
        Body::ClockRes(v) => Rpc::ClockRes {
            t1: required(v.t1, "clock_res t1")?,
            t2: required(v.t2, "clock_res t2")?,
            t3: required(v.t3, "clock_res t3")?,
        },
        Body::Ack(v) => ack(v.term, ReplyFields::default())?,
        Body::AppendAck(v) => ack(
            v.term,
            ReplyFields {
                seq: v.seq,
                ready: Some(required(v.ready, "ready")?),
                ..Default::default()
            },
        )?,
        Body::CmdAck(v) => ack(
            v.term,
            ReplyFields {
                cmd_seq: Some(cmd(v.cmd_seq)?),
                results: Some(v.results.into_iter().map(Outcome::Fulfilled).collect()),
                ..Default::default()
            },
        )?,
        Body::RepairInstalledAck(v) => ack(
            v.term,
            ReplyFields {
                seq: Some(req_seq(v.seq)?),
                ..Default::default()
            },
        )?,
        Body::RepairInventoryAck(v) => ack(
            v.term,
            ReplyFields {
                seq: Some(req_seq(v.seq)?),
                ready: Some(true),
                checkpoint_digest: Some(digest(v.checkpoint_digest)?),
                db1_hash: Some(digest(v.db1_hash)?),
                db1_pages: Some(v.db1_pages),
                ram_size: Some(size(v.ram_size)?),
                repair_pages: Some(
                    v.repair_pages
                        .try_into()
                        .map_err(|_| illegal("repairPages"))?,
                ),
                ..Default::default()
            },
        )?,
        Body::RepairPagesAck(v) => ack(
            v.term,
            ReplyFields {
                seq: Some(req_seq(v.seq)?),
                start: Some(v.start as usize),
                pages: Some(v.pages),
                page_count: Some(v.page_count),
                digest: v.digest.map(digest).transpose()?,
                ..Default::default()
            },
        )?,
        Body::RepairRamAck(v) => ack(
            v.term,
            ReplyFields {
                seq: Some(req_seq(v.seq)?),
                start: Some(size(v.start)?),
                data: Some(v.data),
                ..Default::default()
            },
        )?,
    };
    rpc.validate()?;
    Ok(rpc)
}
