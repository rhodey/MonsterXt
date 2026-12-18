//! Repair configuration and typed messages shared by existing owners.
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    protocol::Hash,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
pub fn is_run(run: &str) -> bool {
    run.len() == 16
        && run.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && run != "0000000000000000"
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepairOptions {
    #[serde(rename = "repairPages")]
    pub pages: u32,
    #[serde(rename = "repairTimeout")]
    pub timeout: u64,
}
impl Default for RepairOptions {
    fn default() -> Self {
        Self {
            pages: 256,
            timeout: 10_000,
        }
    }
}
impl RepairOptions {
    pub fn validate(&self) -> Result<()> {
        if self.pages == 0
            || self.pages > 0xffff_fffe
            || self.timeout == 0
            || self.timeout > i64::MAX as u64
        {
            Err(Error::new(
                Code::ArgumentIllegal,
                "repair options must be positive",
            ))
        } else {
            Ok(())
        }
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepairSettings {
    pub repair_pages: u32,
    pub repair_timeout: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct InstallResult {
    pub run: String,
    pub seq: i64,
    pub digest: Digest,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ImageInfo {
    pub page_size: u32,
    pub page_count: u32,
    pub byte_length: usize,
    pub digest: Digest,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PageGroup {
    pub start: u32,
    #[serde(deserialize_with = "crate::binary::many")]
    pub pages: Vec<Bytes>,
    pub page_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub digest: Option<Digest>,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairApplyRequest {
    RepairRamPin {
        cid: u64,
        run: String,
        seq: i64,
    },
    RepairRamRead {
        cid: u64,
        run: String,
        seq: i64,
        offset: usize,
        length: usize,
    },
    RepairRamRelease {
        cid: u64,
        run: String,
        seq: i64,
    },
    RepairRamStage {
        cid: u64,
        run: String,
        seq: i64,
        #[serde(rename = "checkpointDigest")]
        checkpoint_digest: Digest,
        size: usize,
        offset: usize,
        #[serde(deserialize_with = "crate::binary::bytes")]
        data: Bytes,
    },
    RepairRamInstall {
        cid: u64,
        run: String,
        seq: i64,
        #[serde(rename = "checkpointDigest")]
        checkpoint_digest: Digest,
    },
}
impl RepairApplyRequest {
    pub fn identity(&self) -> (u64, &str, i64) {
        match self {
            Self::RepairRamPin { cid, run, seq }
            | Self::RepairRamRead { cid, run, seq, .. }
            | Self::RepairRamRelease { cid, run, seq }
            | Self::RepairRamStage { cid, run, seq, .. }
            | Self::RepairRamInstall { cid, run, seq, .. } => (*cid, run, *seq),
        }
    }
    pub fn cid(&self) -> u64 {
        self.identity().0
    }
    pub fn validate(&self) -> Result<()> {
        let (cid, run, seq) = self.identity();
        if cid < 1
            || !is_run(run)
            || seq < 0
            || matches!(self, Self::RepairRamRead { length: 0, .. })
        {
            Err(Error::new(
                Code::RpcIllegal,
                "Apply repair fields are illegal",
            ))
        } else {
            Ok(())
        }
    }
    pub fn allowed_while_executing(&self) -> bool {
        matches!(
            self,
            Self::RepairRamRead { .. } | Self::RepairRamRelease { .. }
        )
    }
}
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairIdentity {
    #[serde(
        rename = "moduleHash",
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub module_hash: Hash,
    #[serde(
        rename = "ramHash",
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub ram_hash: Hash,
    pub cid: u64,
    pub run: String,
    pub seq: i64,
}
#[derive(Clone, Debug)]
pub enum DecodedRepairInput {
    RepairInstallResult { reply: RepairIdentity },
    RepairRamPinResult { reply: crate::local::LocalReply },
    RepairRamReadResult { reply: crate::local::LocalReply },
    RepairRamReleaseResult { reply: crate::local::LocalReply },
    RepairRamStageResult { reply: crate::local::LocalReply },
}

fn decode_repair_ram_frame(frame: &[u8]) -> Result<crate::local::LocalReply> {
    let payload = crate::wire::verify_frame(frame)?;
    let decoded: crate::local::LocalReply =
        crate::wire::decode_payload(payload).map_err(|e| e.with_code(Code::RpcIllegal))?;
    if decoded.cid() < 1 {
        return Err(Error::new(Code::RpcIllegal, "repair reply cid is illegal"));
    }
    Ok(decoded)
}

fn decode_repair_install_frame(frame: &[u8]) -> Result<RepairIdentity> {
    let payload = crate::wire::verify_frame(frame)?;
    let decoded: crate::local::LocalReply =
        crate::wire::decode_payload(payload).map_err(|e| e.with_code(Code::RpcIllegal))?;
    match decoded {
        crate::local::LocalReply::Ack {
            cid,
            run: Some(run),
            seq: Some(seq),
            module_hash: Some(module_hash),
            ram_hash: Some(ram_hash),
            ..
        } if cid >= 1 && is_run(&run) && seq >= 0 => Ok(RepairIdentity {
            module_hash,
            ram_hash,
            cid,
            run,
            seq,
        }),
        _ => Err(Error::new(
            Code::RpcIllegal,
            "repair install completion is illegal",
        )),
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairInput {
    RepairInstallResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairRamPinResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairRamReadResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairRamReleaseResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
    RepairRamStageResult {
        #[serde(deserialize_with = "crate::binary::bytes")]
        frame: bytes::Bytes,
    },
}
impl RepairInput {
    pub fn decode(&self) -> Result<DecodedRepairInput> {
        match self {
            Self::RepairInstallResult { frame } => Ok(DecodedRepairInput::RepairInstallResult {
                reply: decode_repair_install_frame(frame)?,
            }),
            Self::RepairRamPinResult { frame } => Ok(DecodedRepairInput::RepairRamPinResult {
                reply: decode_repair_ram_frame(frame)?,
            }),
            Self::RepairRamReadResult { frame } => Ok(DecodedRepairInput::RepairRamReadResult {
                reply: decode_repair_ram_frame(frame)?,
            }),
            Self::RepairRamReleaseResult { frame } => {
                Ok(DecodedRepairInput::RepairRamReleaseResult {
                    reply: decode_repair_ram_frame(frame)?,
                })
            }
            Self::RepairRamStageResult { frame } => Ok(DecodedRepairInput::RepairRamStageResult {
                reply: decode_repair_ram_frame(frame)?,
            }),
        }
    }
    pub fn validate(&self) -> Result<()> {
        self.decode().map(|_| ())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairInstall {
    pub cid: u64,
    pub run: String,
    pub seq: i64,
    pub digest: Digest,
}
impl RepairInstall {
    pub fn validate(&self) -> Result<()> {
        if self.cid < 1 || !is_run(&self.run) || self.seq < 0 {
            Err(Error::new(
                Code::RpcIllegal,
                "repair install fields are illegal",
            ))
        } else {
            Ok(())
        }
    }
}
