//! Cluster envelopes and committed output messages.
use crate::wire::Digest;
use crate::{
    Value,
    error::{Code, Error, Result},
    log::LogEntry,
    protocol::{CommandResult, Event, Execute, Outcome},
    repair::types::{RepairApplyRequest, is_run},
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReplyFields {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cmd_seq: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub results: Option<Vec<Outcome>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ready: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkpoint_digest: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db1_hash: Option<Digest>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db1_pages: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ram_size: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repair_pages: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start: Option<usize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::binary::optional_many"
    )]
    pub pages: Option<Vec<Bytes>>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "crate::binary::optional_bytes"
    )]
    pub data: Option<Bytes>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub page_count: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<Digest>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Rpc {
    VoteRequest {
        cid: u64,
        term: i64,
        #[serde(rename = "termP")]
        term_p: i64,
        #[serde(rename = "seqP")]
        seq_p: i64,
    },
    Vote {
        cid: u64,
        term: i64,
        #[serde(rename = "voteGranted")]
        vote_granted: bool,
    },
    Commit {
        term: i64,
        seq: i64,
    },
    Append {
        cid: u64,
        term: i64,
        #[serde(rename = "seqP")]
        seq_p: i64,
        #[serde(rename = "termP")]
        term_p: i64,
        #[serde(rename = "commitSeq")]
        commit_seq: i64,
        #[serde(rename = "repairRequired")]
        repair_required: bool,
        #[serde(rename = "runActive")]
        run_active: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        data: Option<Vec<LogEntry>>,
        #[serde(
            rename = "replCancelled",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        repl_cancelled: Option<bool>,
    },
    Ack {
        cid: u64,
        term: i64,
        #[serde(flatten)]
        fields: ReplyFields,
    },
    Err {
        cid: u64,
        term: i64,
        #[serde(flatten)]
        error: Error,
        #[serde(
            rename = "logSeq",
            default,
            deserialize_with = "backtrack_hint",
            skip_serializing_if = "Option::is_none"
        )]
        log_seq: Option<i64>,
    },
    FwdCmd {
        cid: u64,
        term: i64,
        #[serde(deserialize_with = "crate::binary::many")]
        items: Vec<Bytes>,
    },
    MonsterOutcome {
        #[serde(rename = "cmdSeq")]
        cmd_seq: i64,
        digest: Digest,
    },
    MonsterOutcomeRequest {
        #[serde(rename = "cmdSeq")]
        cmd_seq: i64,
    },
    MonsterTrap {
        #[serde(rename = "cmdSeq")]
        cmd_seq: i64,
    },
    RepairRequest {
        cid: u64,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
    RepairStatus {
        cid: u64,
        #[serde(default)]
        seq: Option<i64>,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
    RepairRead {
        cid: u64,
        seq: i64,
        source: RepairSource,
        start: usize,
        count: usize,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
    RepairInstalled {
        cid: u64,
        seq: i64,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
    RepairCancel {
        #[serde(default)]
        seq: Option<i64>,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
    RepairReport {
        cid: u64,
        seq: i64,
        #[serde(rename = "checkpointDigest")]
        checkpoint_digest: Digest,
    },
    ClockReq {
        t1: u64,
        #[serde(default)]
        dissent: i8,
    },
    ClockRes {
        t1: u64,
        t2: u64,
        t3: u64,
    },
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RepairSource {
    Db1,
    Ram,
}
impl Rpc {
    pub fn parse(value: Value) -> Result<Self> {
        let rpc: Self = rmpv::ext::from_value(value)
            .map_err(|e| Error::new(Code::RpcIllegal, format!("RPC fields are illegal: {e}")))?;
        rpc.validate()?;
        Ok(rpc)
    }
    pub fn validate(&self) -> Result<()> {
        let valid = self.cid().is_none_or(|cid| cid >= 1)
            && self.term().is_none_or(|term| term >= 0)
            && match self {
                Self::VoteRequest { term_p, seq_p, .. } => {
                    *term_p >= -1 && *seq_p >= -1 && (*seq_p == -1) == (*term_p == -1)
                }
                Self::Append {
                    term,
                    seq_p,
                    term_p,
                    commit_seq,
                    data,
                    repl_cancelled,
                    ..
                } => {
                    *seq_p >= -1
                        && *seq_p < i64::MAX
                        && *term_p >= -1
                        && *commit_seq >= -1
                        && match data {
                            Some(data) => {
                                !data.is_empty()
                                    && data.iter().all(|item| item.term >= 0 && item.term <= *term)
                                    && repl_cancelled.is_none()
                                    && i64::try_from(data.len())
                                        .ok()
                                        .and_then(|n| seq_p.checked_add(n))
                                        .is_some()
                            }
                            None => repl_cancelled.is_some(),
                        }
                }
                Self::Commit { seq, .. } => *seq >= 0,
                Self::FwdCmd { items, .. } => !items.is_empty(),
                Self::MonsterOutcome { cmd_seq, .. }
                | Self::MonsterOutcomeRequest { cmd_seq }
                | Self::MonsterTrap { cmd_seq } => *cmd_seq >= 0,
                Self::RepairRequest { repair_nonce, .. } => is_run(repair_nonce),
                Self::RepairStatus {
                    seq, repair_nonce, ..
                }
                | Self::RepairCancel { seq, repair_nonce } => {
                    seq.is_none_or(|s| s >= 0) && is_run(repair_nonce)
                }
                Self::RepairRead {
                    seq,
                    count,
                    repair_nonce,
                    ..
                } => *seq >= 0 && *count > 0 && is_run(repair_nonce),
                Self::RepairInstalled {
                    seq, repair_nonce, ..
                } => *seq >= 0 && is_run(repair_nonce),
                Self::RepairReport { seq, .. } => *seq >= 0,
                Self::ClockReq { dissent, .. } => matches!(*dissent, -1..=1),
                Self::ClockRes { .. } => true,
                _ => true,
            };
        if valid {
            Ok(())
        } else {
            Err(Error::new(Code::RpcIllegal, "RPC fields are illegal"))
        }
    }
    pub fn cid(&self) -> Option<u64> {
        match self {
            Self::VoteRequest { cid, .. }
            | Self::Vote { cid, .. }
            | Self::Append { cid, .. }
            | Self::Ack { cid, .. }
            | Self::Err { cid, .. }
            | Self::FwdCmd { cid, .. }
            | Self::RepairRequest { cid, .. }
            | Self::RepairStatus { cid, .. }
            | Self::RepairRead { cid, .. }
            | Self::RepairInstalled { cid, .. }
            | Self::RepairReport { cid, .. } => Some(*cid),
            Self::Commit { .. }
            | Self::MonsterOutcome { .. }
            | Self::MonsterOutcomeRequest { .. }
            | Self::MonsterTrap { .. }
            | Self::RepairCancel { .. }
            | Self::ClockReq { .. }
            | Self::ClockRes { .. } => None,
        }
    }
    pub fn term(&self) -> Option<i64> {
        match self {
            Self::VoteRequest { term, .. }
            | Self::Vote { term, .. }
            | Self::Commit { term, .. }
            | Self::Append { term, .. }
            | Self::Ack { term, .. }
            | Self::Err { term, .. }
            | Self::FwdCmd { term, .. } => Some(*term),
            _ => None,
        }
    }
    pub fn error(&self) -> Option<&Error> {
        if let Self::Err { error, .. } = self {
            Some(error)
        } else {
            None
        }
    }
    pub fn ack(cid: u64, term: i64) -> Self {
        Self::Ack {
            cid,
            term,
            fields: ReplyFields::default(),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RpcEnvelope {
    pub from: String,
    pub run: Option<String>,
    #[serde(flatten)]
    pub rpc: Rpc,
}
impl RpcEnvelope {
    pub fn parse(value: Value) -> Result<Self> {
        let envelope: Self = rmpv::ext::from_value(value)
            .map_err(|e| Error::new(Code::RpcIllegal, format!("peer envelope is illegal: {e}")))?;
        envelope.validate()?;
        Ok(envelope)
    }
    pub fn validate(&self) -> Result<()> {
        if self.from.is_empty() || self.run.as_ref().is_some_and(|s| !is_run(s)) {
            return Err(Error::new(Code::RpcIllegal, "peer envelope is illegal"));
        }
        self.rpc.validate()
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ClientReply {
    Ack {
        #[serde(rename = "clientId")]
        client_id: u64,
        #[serde(flatten, default, skip_serializing_if = "Option::is_none")]
        result: Option<CommandResult>,
    },
    Err {
        #[serde(rename = "clientId")]
        client_id: u64,
        #[serde(flatten)]
        error: Error,
    },
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApplyRequest {
    Execute {
        #[serde(flatten)]
        execute: Execute,
    },
    #[serde(untagged)]
    Repair(RepairApplyRequest),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum GateNotice {
    Fence { code: Code },
    ClockLease(crate::clock::ClockLease),
    ClockClear,
}
#[derive(Clone, Debug, Serialize)]
#[serde(untagged)]
pub enum OutputMessage {
    Cluster(RpcEnvelope),
    Sample(crate::peer::GateEnvelope),
    Apply(ApplyRequest),
    Event(Event),
    Client(ClientReply),
    Notice(GateNotice),
    Repair(Value),
}
#[derive(Clone, Debug, Serialize)]
pub struct Output {
    pub to: String,
    pub message: OutputMessage,
}
#[derive(Clone, Debug)]
pub enum Diagnostic {
    Warn(Error),
    Error(Error),
}
pub fn field<'a>(value: &'a Value, name: &str) -> Option<&'a Value> {
    value
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(name))
        .map(|(_, v)| v)
}
fn backtrack_hint<'de, D: serde::Deserializer<'de>>(
    d: D,
) -> std::result::Result<Option<i64>, D::Error> {
    Ok(Value::deserialize(d)?.as_i64().filter(|s| *s >= -1))
}
