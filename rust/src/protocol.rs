//! Shared protocol values; owner-specific semantic checks remain with owners.
use crate::wire::Digest;
use crate::{
    Value,
    error::{Code, Error, Result},
    wire,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
pub type Hash = [u8; 16];
pub type Seed = [u8; 16];
pub type Seq = i64;
pub type Term = i64;

pub(crate) fn env_positive_usize(name: &str, fallback: usize) -> Result<usize> {
    match std::env::var(name) {
        Err(std::env::VarError::NotPresent) => Ok(fallback),
        Ok(value) => {
            if let Ok(parsed) = value.parse::<usize>()
                && parsed >= 1
                && value == parsed.to_string()
            {
                return Ok(parsed);
            }
            Err(Error::new(
                Code::ArgumentIllegal,
                format!("{name} must be a positive integer"),
            ))
        }
        Err(_) => Err(Error::new(
            Code::ArgumentIllegal,
            format!("{name} must be a positive integer"),
        )),
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    Follower,
    Candidate,
    Leader,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Status {
    pub state: State,
    pub leader: Option<String>,
    pub term: Term,
    pub seq: Seq,
    pub commit_seq: Seq,
    pub followers: Vec<String>,
    pub run: Option<String>,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Event {
    Change {
        status: Status,
    },
    Commit {
        status: Status,
        seq: Seq,
    },
    Cmd {
        status: Status,
        #[serde(rename = "cmdSeq")]
        cmd_seq: Seq,
        #[serde(rename = "cmdCount")]
        cmd_count: usize,
    },
    Sync {
        status: Status,
        #[serde(rename = "cmdSeq")]
        cmd_seq: Seq,
        #[serde(rename = "syncSeq")]
        sync_seq: Seq,
        quorum: bool,
        agree: Vec<String>,
        disagree: Vec<String>,
        #[serde(deserialize_with = "crate::binary::optional_many")]
        values: Option<Vec<Bytes>>,
    },
}
impl Event {
    pub fn status(&self) -> &Status {
        match self {
            Self::Change { status }
            | Self::Commit { status, .. }
            | Self::Cmd { status, .. }
            | Self::Sync { status, .. } => status,
        }
    }
    pub fn validate(&self, nodes: &[String], id: &str) -> Result<()> {
        let s = self.status();
        if s.term < 0
            || s.seq < -1
            || s.commit_seq < -1
            || s.run
                .as_ref()
                .is_some_and(|s| !crate::repair::types::is_run(s))
            || s.leader.as_ref().is_some_and(|id| !nodes.contains(id))
        {
            return Err(Error::new(Code::RpcIllegal, "event status is illegal"));
        }
        validate_members(&s.followers, nodes, Some(id), Code::RpcIllegal)?;
        match self {
            Self::Change { .. } => {}
            Self::Commit { seq, .. } if *seq >= 0 => {}
            Self::Cmd { cmd_seq, .. } if *cmd_seq >= 0 => {}
            Self::Sync {
                cmd_seq,
                sync_seq,
                quorum,
                agree,
                disagree,
                values,
                ..
            } if *cmd_seq >= 0 && *sync_seq >= 0 => {
                validate_members(agree, nodes, None, Code::RpcIllegal)?;
                validate_members(disagree, nodes, None, Code::RpcIllegal)?;
                if (!*quorum && !agree.is_empty()) || agree.iter().any(|id| disagree.contains(id)) {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "sync event decision is illegal",
                    ));
                }
                if !*quorum && values.is_some() {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "sync event values require quorum",
                    ));
                }
            }
            _ => return Err(Error::new(Code::RpcIllegal, "event fields are illegal")),
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Fulfilled(Bytes),
}
impl Outcome {
    pub fn value(&self) -> &Bytes {
        let Self::Fulfilled(value) = self;
        value
    }
    pub fn to_value(&self) -> Value {
        Value::Array(vec![0.into(), Value::Binary(self.value().to_vec())])
    }
}
impl Serialize for Outcome {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        (0, self.value()).serialize(s)
    }
}
impl<'de> Deserialize<'de> for Outcome {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let value = Value::deserialize(d)?;
        if let Value::Array(mut fields) = value
            && fields.len() == 2
            && fields[0].as_i64() == Some(0)
            && let Value::Binary(bytes) = fields.remove(1)
        {
            return Ok(Self::Fulfilled(bytes.into()));
        }
        Err(serde::de::Error::custom("outcome must be [0, binary]"))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CommandResult {
    pub run: String,
    pub cmd_seq: Seq,
    pub results: Vec<Outcome>,
}
impl CommandResult {
    pub fn validate(&self, count: usize) -> Result<()> {
        if !crate::repair::types::is_run(&self.run) || self.cmd_seq < 0 {
            return Err(Error::new(
                Code::RpcIllegal,
                "command result fields are illegal",
            ));
        }
        if self.results.len() != count {
            return Err(Error::new(
                Code::MonsterIllegal,
                "command result count is illegal",
            ));
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Entry {
    Cmd {
        #[serde(deserialize_with = "crate::binary::many")]
        items: Vec<Bytes>,
        #[serde(rename = "matchIndex")]
        match_index: Vec<Seq>,
    },
    Sync {
        #[serde(rename = "cmdSeq")]
        cmd_seq: Seq,
        quorum: bool,
        digest: Digest,
        agree: Vec<String>,
        disagree: Vec<String>,
    },
    RepairBegin {
        target: String,
        #[serde(rename = "repairNonce")]
        repair_nonce: String,
    },
}
impl Entry {
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        wire::decode_payload(bytes).map_err(|e| e.with_code(Code::MonsterCorrupt))
    }
    pub fn encode(&self) -> Result<Vec<u8>> {
        wire::encode_payload(self)
    }
    pub fn validate(&self, nodes: &[String], quorum_size: usize, seq: Seq) -> Result<()> {
        let bad = |s| Error::new(Code::MonsterCorrupt, s);
        match self {
            Self::Cmd { items, match_index } => {
                if items.is_empty()
                    || match_index.len() != nodes.len()
                    || match_index.iter().any(|p| *p < -1 || *p >= seq)
                {
                    return Err(bad("CMD entry items or matchIndex is corrupt"));
                }
            }
            Self::Sync {
                cmd_seq,
                quorum,
                agree,
                disagree,
                ..
            } => {
                if *cmd_seq < 0
                    || !*quorum
                    || agree.len() < quorum_size
                    || agree.iter().any(|id| disagree.contains(id))
                {
                    return Err(bad("SYNC quorum is corrupt"));
                }
                validate_members(agree, nodes, None, Code::MonsterCorrupt)?;
                validate_members(disagree, nodes, None, Code::MonsterCorrupt)?;
            }
            Self::RepairBegin {
                target,
                repair_nonce,
            } => {
                if target.is_empty() || !crate::repair::types::is_run(repair_nonce) {
                    return Err(bad("repair marker is corrupt"));
                }
            }
        }
        Ok(())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WasmId {
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub module_hash: Hash,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub ram_hash: Hash,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Execute {
    pub cid: u64,
    pub tick_count: i64,
    pub run: String,
    pub seq: Seq,
    pub entry_hash: Digest,
    #[serde(deserialize_with = "crate::binary::many")]
    pub items: Vec<Bytes>,
}
impl Execute {
    pub fn validate(&self) -> Result<()> {
        if self.cid < 1
            || !crate::repair::types::is_run(&self.run)
            || self.tick_count < 0
            || self.seq < 0
            || self.items.is_empty()
        {
            Err(Error::new(
                Code::RpcIllegal,
                "Apply execute fields are illegal",
            ))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApplyCompletion {
    pub cid: u64,
    pub tick_count: i64,
    pub receipt: crate::storage::Receipt,
    pub outcomes: Vec<Outcome>,
    #[serde(
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub ram_hash: Hash,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ApplyFailure {
    pub cid: u64,
    pub tick_count: i64,
    #[serde(flatten)]
    pub error: Error,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum ApplyReply {
    Completion(ApplyCompletion),
    Failure(ApplyFailure),
}
impl From<ApplyCompletion> for ApplyReply {
    fn from(value: ApplyCompletion) -> Self {
        Self::Completion(value)
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Envelope<T> {
    pub to: String,
    pub message: T,
}
pub fn digest_entry(run: &str, seq: Seq, entry: &[u8]) -> Result<Digest> {
    let prefix = wire::encode_payload(&(run, seq))?;
    let mut h = xxhash_rust::xxh3::Xxh3::new();
    h.update(&prefix);
    h.update(entry);
    Ok(h.digest128().to_be_bytes().into())
}
pub fn digest_cmd(
    run: &str,
    seq: Seq,
    module_hash: &Hash,
    ram_hash: &Hash,
    outcomes: &[Outcome],
) -> Result<Digest> {
    Ok(wire::hash(&wire::encode_payload(&(
        run,
        seq.to_string(),
        serde_bytes::Bytes::new(module_hash),
        serde_bytes::Bytes::new(ram_hash),
        outcomes,
    ))?)
    .into())
}

pub fn digest_checkpoint(
    run: &str,
    seq: Seq,
    module_hash: &Hash,
    ram_hash: &Hash,
) -> Result<Digest> {
    Ok(wire::hash(&wire::encode_payload(&(
        run,
        seq.to_string(),
        serde_bytes::Bytes::new(module_hash),
        serde_bytes::Bytes::new(ram_hash),
    ))?)
    .into())
}
pub fn validate_members(
    ids: &[String],
    nodes: &[String],
    excluded: Option<&str>,
    code: Code,
) -> Result<()> {
    if ids
        .iter()
        .any(|id| Some(id.as_str()) == excluded || !nodes.contains(id))
        || ids.windows(2).any(|p| p[0] >= p[1])
    {
        Err(Error::new(code, "membership ids are illegal"))
    } else {
        Ok(())
    }
}
pub(crate) fn command_bytes(items: &[Bytes], nodes: &[String]) -> usize {
    let max_id_bytes = nodes.iter().map(String::len).max().unwrap_or(0);
    items.iter().fold(
        256usize
            .saturating_add(2usize.saturating_mul(max_id_bytes))
            .saturating_add(9usize.saturating_mul(nodes.len())),
        |total, item| total.saturating_add(item.len()).saturating_add(6),
    )
}
pub fn membership(
    id: &str,
    nodes: Vec<String>,
    quorum: Option<usize>,
) -> Result<(Vec<String>, usize)> {
    if id.is_empty() || nodes.iter().any(String::is_empty) {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "member ids must be nonempty",
        ));
    }
    let nodes: Vec<_> = nodes
        .into_iter()
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    if nodes.len() < 3
        || !nodes.iter().any(|n| n == id)
        || nodes
            .iter()
            .any(|n| ["gate", "apply", "procA", "procB"].contains(&n.as_str()))
    {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "nodes must contain at least three non-local ids including this member",
        ));
    }
    let minimum = nodes.len() / 2 + 1;
    let quorum = quorum.unwrap_or(minimum);
    if quorum < minimum || quorum > nodes.len() {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "quorum is outside membership majority",
        ));
    }
    Ok((nodes, quorum))
}
