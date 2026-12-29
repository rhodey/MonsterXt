//! Ordered Gate/Proc/Apply traffic over caller-supplied local transports.
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    protocol::{ApplyCompletion, Hash, Seed, WasmId},
    repair::types::{RepairInput, RepairSettings},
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
        cid: u64,
        #[serde(
            serialize_with = "serde_bytes::serialize",
            deserialize_with = "crate::binary::hash"
        )]
        seed: Seed,
    },
    Open {
        cid: u64,
    },
    Close {
        cid: u64,
    },
}
impl StartupRequest {
    pub fn cid(&self) -> u64 {
        match self {
            Self::Hello { cid, .. } | Self::Open { cid } | Self::Close { cid } => *cid,
        }
    }
    pub fn validate(&self) -> Result<()> {
        if self.cid() < 1 || matches!(self, Self::Hello { seed, .. } if *seed == [0; 16]) {
            Err(Error::new(Code::RpcIllegal, "startup fields are illegal"))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum Input {
    Start {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    Tick,
    Sample {
        #[serde(deserialize_with = "crate::binary::bytes")]
        data: Bytes,
    },
    ClusterMessage {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    Append {
        #[serde(rename = "clientId")]
        client_id: u64,
        #[serde(deserialize_with = "crate::binary::many")]
        items: Vec<Bytes>,
    },
    Drain {
        #[serde(rename = "clientId")]
        client_id: u64,
    },
    ApplyResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: Bytes,
    },
    #[serde(untagged)]
    Repair(RepairInput),
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OrderedInput {
    pub cid: u64,
    pub tick_count: i64,
    pub timems: u64,
    #[serde(rename = "monoNs")]
    pub mono_ns: u64,
    #[serde(flatten)]
    pub input: Input,
}
impl OrderedInput {
    pub fn validate(&self) -> Result<()> {
        if self.cid < 1
            || self.tick_count < 0
            || self.timems > i64::MAX as u64
            || self.mono_ns > i64::MAX as u64
            || self.mono_ns / 1_000_000 != self.timems
        {
            return Err(Error::new(
                Code::RpcIllegal,
                "Proc input fields are illegal",
            ));
        }
        match &self.input {
            Input::Repair(r) => r.validate(),
            Input::Start { frame } => decode_start_frame(frame).map(|_| ()),
            Input::Append { client_id, items } if *client_id < 1 || items.is_empty() => Err(
                Error::new(Code::RpcIllegal, "Proc append fields are illegal"),
            ),
            Input::Drain { client_id } if *client_id < 1 => Err(Error::new(
                Code::RpcIllegal,
                "Proc drain clientId is illegal",
            )),
            _ => Ok(()),
        }
    }
}
pub fn decode_start_frame(frame: &[u8]) -> Result<WasmId> {
    let payload = crate::wire::verify_frame(frame)?;
    let reply: LocalReply =
        crate::wire::decode_payload(payload).map_err(|error| error.with_code(Code::RpcIllegal))?;
    match reply {
        LocalReply::Ack {
            cid,
            module_hash: Some(module_hash),
            ram_hash: Some(ram_hash),
            ..
        } if cid >= 1 => Ok(WasmId {
            module_hash,
            ram_hash,
        }),
        _ => Err(Error::new(
            Code::RpcIllegal,
            "Proc start open reply is illegal",
        )),
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)] // Flat optional ACK fields match the local wire contract.
pub enum LocalReply {
    Ack {
        cid: u64,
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
        #[serde(
            rename = "clockSyncInterval",
            default,
            skip_serializing_if = "Option::is_none"
        )]
        clock_sync_interval: Option<u64>,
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
        cid: u64,
        #[serde(rename = "tickCount", default, skip_serializing_if = "Option::is_none")]
        tick_count: Option<i64>,
        #[serde(flatten)]
        error: Error,
    },
}
impl LocalReply {
    pub fn ack(cid: u64) -> Self {
        Self::Ack {
            cid,
            tick_count: None,
            outputs: None,
            receipt: None,
            outcomes: None,
            append_timeout: None,
            clock_sync_interval: None,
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
    pub fn cid(&self) -> u64 {
        match self {
            Self::Ack { cid, .. } | Self::Err { cid, .. } => *cid,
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
fn optional_cid<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct Visitor;
    impl<'de> serde::de::Visitor<'de> for Visitor {
        type Value = Option<u64>;
        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("optional u64 cid")
        }
        fn visit_u64<E>(self, v: u64) -> std::result::Result<Self::Value, E> {
            Ok(Some(v))
        }
        fn visit_i64<E>(self, v: i64) -> std::result::Result<Self::Value, E> {
            Ok(u64::try_from(v).ok())
        }
        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_none<E>(self) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bool<E>(self, _: bool) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E>(self, _: f64) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E>(self, _: &str) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_bytes<E>(self, _: &[u8]) -> std::result::Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: serde::de::SeqAccess<'de>>(
            self,
            mut seq: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while seq.next_element::<serde::de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            while map
                .next_entry::<serde::de::IgnoredAny, serde::de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }
    deserializer.deserialize_any(Visitor)
}
#[derive(Deserialize)]
pub(crate) struct LocalEnvelope<'a> {
    #[serde(rename = "type", default)]
    pub kind: Option<&'a str>,
    #[serde(default, deserialize_with = "optional_cid")]
    pub cid: Option<u64>,
}

#[derive(Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(crate) enum ApplyHeader {
    Ack {
        #[serde(rename = "tickCount", default)]
        tick_count: Option<i64>,
    },
    Err {
        #[serde(rename = "tickCount", default)]
        tick_count: Option<i64>,
    },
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
