//! Repair configuration and typed messages shared by existing owners.
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    protocol::Hash,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
pub fn is_cid(cid: &str) -> bool {
    cid.len() >= 32
}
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
            pages: 32,
            timeout: 3_000,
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
        cid: String,
        run: String,
        seq: i64,
    },
    RepairRamRead {
        cid: String,
        run: String,
        seq: i64,
        offset: usize,
        length: usize,
    },
    RepairRamRelease {
        cid: String,
        run: String,
        seq: i64,
    },
    RepairRamStage {
        cid: String,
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
        cid: String,
        run: String,
        seq: i64,
        #[serde(rename = "checkpointDigest")]
        checkpoint_digest: Digest,
    },
}
impl RepairApplyRequest {
    pub fn identity(&self) -> (&str, &str, i64) {
        match self {
            Self::RepairRamPin { cid, run, seq }
            | Self::RepairRamRead { cid, run, seq, .. }
            | Self::RepairRamRelease { cid, run, seq }
            | Self::RepairRamStage { cid, run, seq, .. }
            | Self::RepairRamInstall { cid, run, seq, .. } => (cid, run, *seq),
        }
    }
    pub fn cid(&self) -> &str {
        self.identity().0
    }
    pub fn validate(&self) -> Result<()> {
        let (cid, run, seq) = self.identity();
        if !is_cid(cid)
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
        rename = "ramHash",
        serialize_with = "serde_bytes::serialize",
        deserialize_with = "crate::binary::hash"
    )]
    pub ram_hash: Hash,
    pub cid: String,
    pub run: String,
    pub seq: i64,
}
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum RepairInput {
    RepairInstallResult { reply: RepairIdentity },
    RepairRamPinResult { reply: crate::Value },
    RepairRamReadResult { reply: crate::Value },
    RepairRamReleaseResult { reply: crate::Value },
    RepairRamStageResult { reply: crate::Value },
}
impl RepairInput {
    pub fn validate(&self) -> Result<()> {
        match self {
            Self::RepairInstallResult { reply } => {
                if !is_cid(&reply.cid) || !is_run(&reply.run) || reply.seq < 0 {
                    return Err(Error::new(
                        Code::RpcIllegal,
                        "repair install completion is illegal",
                    ));
                }
            }
            Self::RepairRamPinResult { reply }
            | Self::RepairRamReadResult { reply }
            | Self::RepairRamReleaseResult { reply }
            | Self::RepairRamStageResult { reply } => {
                let decoded: crate::local::LocalReply = crate::local::decode_value(reply.clone())?;
                if !is_cid(decoded.cid()) {
                    return Err(Error::new(Code::RpcIllegal, "repair reply cid is illegal"));
                }
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct RepairInstall {
    pub cid: String,
    pub run: String,
    pub seq: i64,
    pub digest: Digest,
}
impl RepairInstall {
    pub fn validate(&self) -> Result<()> {
        if !is_cid(&self.cid) || !is_run(&self.run) || self.seq < 0 {
            Err(Error::new(
                Code::RpcIllegal,
                "repair install fields are illegal",
            ))
        } else {
            Ok(())
        }
    }
}
