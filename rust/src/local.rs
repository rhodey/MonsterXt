//! Ordered Gate/Proc/Apply traffic over caller-supplied local transports.
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, ApplyReply, Hash, Seed, WasmId},
    repair::types::{RepairInput, RepairSettings, is_cid},
    storage::Receipt,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
pub const PROCS: [&str; 2] = ["procA", "procB"];
pub const COMPONENTS: [&str; 3] = ["procA", "procB", "apply"];
pub type SendFrame = Box<dyn FnMut(&str, Bytes) -> Result<()>>;
#[derive(Clone, Debug)]
pub struct Received {
    pub from: String,
    pub frame: Bytes,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum StartupRequest {
    Hello {
        cid: String,
        #[serde(
            serialize_with = "serde_bytes::serialize",
            deserialize_with = "crate::binary::hash"
        )]
        seed: Seed,
    },
    Open {
        cid: String,
    },
    Close {
        cid: String,
    },
}
impl StartupRequest {
    pub fn cid(&self) -> &str {
        match self {
            Self::Hello { cid, .. } | Self::Open { cid } | Self::Close { cid } => cid,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if !is_cid(self.cid()) || matches!(self, Self::Hello { seed, .. } if *seed == [0; 16]) {
            Err(Error::new(Code::RpcIllegal, "startup fields are illegal"))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Input {
    Start {
        #[serde(rename = "wasmId")]
        wasm_id: WasmId,
    },
    Tick,
    ClusterMessage {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    Append {
        #[serde(rename = "clientId")]
        client_id: String,
        #[serde(deserialize_with = "crate::binary::many")]
        items: Vec<Bytes>,
    },
    Drain {
        #[serde(rename = "clientId")]
        client_id: String,
    },
    ApplyResult {
        reply: ApplyReply,
    },
    #[serde(untagged)]
    Repair(RepairInput),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderedInput {
    pub cid: String,
    pub tick_count: i64,
    pub timems: u64,
    #[serde(flatten)]
    pub input: Input,
}
impl OrderedInput {
    pub fn validate(&self) -> Result<()> {
        if !is_cid(&self.cid) || self.tick_count < 0 || self.timems > i64::MAX as u64 {
            return Err(Error::new(
                Code::RpcIllegal,
                "Proc input fields are illegal",
            ));
        }
        match &self.input {
            Input::Repair(r) => r.validate(),
            Input::Append { client_id, items } if !is_cid(client_id) || items.is_empty() => Err(
                Error::new(Code::RpcIllegal, "Proc append fields are illegal"),
            ),
            Input::Drain { client_id } if !is_cid(client_id) => Err(Error::new(
                Code::RpcIllegal,
                "Proc drain clientId is illegal",
            )),
            Input::ApplyResult { reply } => {
                let (cid, tick_count) = match reply {
                    ApplyReply::Completion(completion) => (&completion.cid, completion.tick_count),
                    ApplyReply::Failure(failure) => (&failure.cid, failure.tick_count),
                };
                if !is_cid(cid) || tick_count < 0 {
                    Err(Error::new(
                        Code::RpcIllegal,
                        "Proc apply_result reply is illegal",
                    ))
                } else {
                    Ok(())
                }
            }
            _ => Ok(()),
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)] // Flat optional ACK fields match the local wire contract.
pub enum LocalReply {
    Ack {
        cid: String,
        #[serde(rename = "tickCount", default, skip_serializing_if = "Option::is_none")]
        tick_count: Option<i64>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::binary::optional_many"
        )]
        outputs: Option<Vec<Bytes>>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        receipt: Option<Receipt>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        outcomes: Option<Vec<crate::protocol::Outcome>>,
        #[serde(
            rename = "appendTimeout",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        append_timeout: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        repair: Option<RepairSettings>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        run: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        seq: Option<i64>,
        #[serde(
            rename = "moduleHash",
            default,
            skip_serializing_if = "Option::is_none",
            serialize_with = "crate::binary::serialize_optional_hash",
            deserialize_with = "crate::binary::optional_hash"
        )]
        module_hash: Option<Hash>,
        #[serde(
            rename = "ramHash",
            default,
            skip_serializing_if = "Option::is_none",
            serialize_with = "crate::binary::serialize_optional_hash",
            deserialize_with = "crate::binary::optional_hash"
        )]
        ram_hash: Option<Hash>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        digest: Option<Digest>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        size: Option<usize>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        offset: Option<usize>,
        #[serde(
            default,
            skip_serializing_if = "Option::is_none",
            deserialize_with = "crate::binary::optional_bytes"
        )]
        data: Option<Bytes>,
    },
    Err {
        cid: String,
        #[serde(rename = "tickCount", default, skip_serializing_if = "Option::is_none")]
        tick_count: Option<i64>,
        #[serde(flatten)]
        error: Error,
    },
}
impl LocalReply {
    pub fn ack(cid: impl Into<String>) -> Self {
        Self::Ack {
            cid: cid.into(),
            tick_count: None,
            outputs: None,
            receipt: None,
            outcomes: None,
            append_timeout: None,
            repair: None,
            run: None,
            seq: None,
            module_hash: None,
            ram_hash: None,
            digest: None,
            size: None,
            offset: None,
            data: None,
        }
    }
    pub fn cid(&self) -> &str {
        match self {
            Self::Ack { cid, .. } | Self::Err { cid, .. } => cid,
        }
    }
    pub fn completion(c: ApplyCompletion) -> Self {
        let mut reply = Self::ack(c.cid);
        if let Self::Ack {
            tick_count,
            receipt,
            outcomes,
            ram_hash,
            ..
        } = &mut reply
        {
            *tick_count = Some(c.tick_count);
            *receipt = Some(c.receipt);
            *outcomes = Some(c.outcomes);
            *ram_hash = Some(c.ram_hash);
        }
        reply
    }
}
pub(crate) fn field<'a>(value: &'a rmpv::Value, name: &str) -> Option<&'a rmpv::Value> {
    value
        .as_map()?
        .iter()
        .find(|(k, _)| k.as_str() == Some(name))
        .map(|(_, v)| v)
}
pub(crate) fn kind(value: &rmpv::Value) -> Result<&str> {
    field(value, "type")
        .and_then(rmpv::Value::as_str)
        .ok_or_else(|| Error::new(Code::RpcIllegal, "message type is illegal"))
}
pub(crate) fn decode_value<T: serde::de::DeserializeOwned>(value: rmpv::Value) -> Result<T> {
    rmpv::ext::from_value(value).map_err(|e| Error::new(Code::RpcIllegal, e.to_string()))
}
