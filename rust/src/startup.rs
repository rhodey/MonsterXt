//! Startup establishes the shared seed/member nonce and opens private DB1.
use crate::{
    engine,
    error::{Code, Error, Result},
    local::StartupRequest,
    repair::types::RepairSettings,
    storage::ProtocolStore,
};

pub(crate) enum StartupAction {
    Ack,
    Hello {
        append_timeout: u64,
        repair: RepairSettings,
    },
}

pub(crate) struct Startup {
    seed: Option<[u8; 16]>,
    member_nonce: Option<String>,
    opened: bool,
    options: engine::Options,
}
impl Startup {
    pub fn new(options: &engine::Options) -> Self {
        Self {
            seed: None,
            member_nonce: None,
            opened: false,
            options: options.clone(),
        }
    }
    pub fn seed(&self) -> Result<[u8; 16]> {
        self.seed
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc has not received hello"))
    }
    pub fn member_nonce(&self) -> Result<&str> {
        self.member_nonce
            .as_deref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "Proc has not received hello"))
    }
    pub fn is_opened(&self) -> bool {
        self.opened
    }
    pub fn receive(
        &mut self,
        request: &StartupRequest,
        store: &mut ProtocolStore,
    ) -> Result<StartupAction> {
        match request {
            StartupRequest::Hello {
                seed, member_nonce, ..
            } if !self.opened => {
                if *seed == [0; 16] || !crate::repair::types::is_cid(member_nonce) {
                    return Err(Error::new(Code::RpcIllegal, "Proc hello is illegal"));
                }
                self.seed = Some(*seed);
                self.member_nonce = Some(member_nonce.clone());
                Ok(StartupAction::Hello {
                    append_timeout: self.options.append_timeout,
                    repair: RepairSettings {
                        repair_pages: self.options.repair.pages,
                        repair_timeout: self.options.repair.timeout,
                    },
                })
            }
            StartupRequest::Open { .. } if !self.opened => {
                self.seed()?;
                store.open()?;
                self.opened = true;
                Ok(StartupAction::Ack)
            }
            _ => Err(Error::new(
                Code::MonsterIllegal,
                "Proc startup step is illegal",
            )),
        }
    }
}
