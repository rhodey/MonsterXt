//! Independent donor checkpoint, captured after its marker transaction commits.
use super::types::{ImageInfo, PageGroup};
use crate::wire::Digest;
use crate::{
    error::{Code, Error, Result},
    storage::ProtocolStore,
};
use bytes::Bytes;
use rusqlite::serialize::{Data, OwnedData};
enum Snapshot {
    Owned(OwnedData),
    Copied(Vec<u8>),
}
impl Snapshot {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Owned(owned) => owned,
            Self::Copied(bytes) => bytes,
        }
    }
}
struct Active {
    run: String,
    seq: i64,
    image: Snapshot,
    info: ImageInfo,
    next: u32,
    last: Option<(u32, u32, PageGroup)>,
}
#[derive(Default)]
pub struct RepairDb1 {
    active: Option<Active>,
}
impl RepairDb1 {
    pub fn new() -> Self {
        Self::default()
    }
    pub fn pin(&mut self, store: &mut ProtocolStore, run: &str, seq: i64) -> Result<ImageInfo> {
        if self
            .active
            .as_ref()
            .is_some_and(|a| a.run == run && a.seq == seq)
        {
            return self.info();
        }
        self.close();
        let meta = store.load()?;
        if meta.run.as_deref() != Some(run) || meta.applied_seq != seq {
            return Err(Error::new(
                Code::MonsterIllegal,
                "DB1 repair checkpoint differs",
            ));
        }
        let page_size: u32 = store
            .db()?
            .pragma_query_value(None, "page_size", |r| r.get(0))?;
        let image = match store.db_mut()?.serialize(rusqlite::MAIN_DB)? {
            Data::Owned(owned) => Snapshot::Owned(owned),
            Data::Shared(shared) => Snapshot::Copied(shared.to_vec()),
        };
        let slice = image.as_slice();
        let digest = Digest::from(crate::wire::hash(slice));
        let info = ImageInfo {
            page_size,
            page_count: (slice.len() / page_size as usize) as u32,
            byte_length: slice.len(),
            digest,
        };
        self.active = Some(Active {
            run: run.to_owned(),
            seq,
            image,
            info: info.clone(),
            next: 1,
            last: None,
        });
        Ok(info)
    }
    pub fn info(&self) -> Result<ImageInfo> {
        self.active
            .as_ref()
            .map(|a| a.info.clone())
            .ok_or_else(|| Error::new(Code::RepairFailed, "DB1 repair snapshot is unavailable"))
    }
    pub fn read(&mut self, start: u32, count: u32) -> Result<PageGroup> {
        let state = self
            .active
            .as_mut()
            .ok_or_else(|| Error::new(Code::RepairFailed, "DB1 repair snapshot is unavailable"))?;
        if count == 0
            || start == 0
            || u64::from(start) + u64::from(count) - 1 > u64::from(state.info.page_count)
        {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB1 repair page range is illegal",
            ));
        }
        if let Some((s, c, result)) = &state.last
            && *s == start
            && *c == count
        {
            return Ok(result.clone());
        }
        if start != state.next {
            return Err(Error::new(
                Code::RpcIllegal,
                "DB1 repair stream is out of order",
            ));
        }
        let size = state.info.page_size as usize;
        let slice = state.image.as_slice();
        let pages = (start..start + count)
            .map(|p| Bytes::copy_from_slice(&slice[(p as usize - 1) * size..p as usize * size]))
            .collect();
        state.next += count;
        let result = PageGroup {
            start,
            pages,
            page_count: state.info.page_count,
            digest: if state.next > state.info.page_count {
                Some(state.info.digest)
            } else {
                None
            },
        };
        state.last = Some((start, count, result.clone()));
        Ok(result)
    }
    pub fn release(&mut self, run: &str, seq: i64) {
        if self
            .active
            .as_ref()
            .is_some_and(|s| s.run == run && s.seq == seq)
        {
            self.close()
        }
    }
    pub fn close(&mut self) {
        self.active = None
    }
}
