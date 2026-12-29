//! Startup establishes the shared seed and opens private DB1.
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
        clock_sync_interval: u64,
        repair: RepairSettings,
    },
}

pub(crate) struct Startup {
    seed: Option<[u8; 16]>,
    opened: bool,
    options: engine::Options,
}
impl Startup {
    pub fn new(options: &engine::Options) -> Self {
        Self {
            seed: None,
            opened: false,
            options: options.clone(),
        }
    }
    pub fn seed(&self) -> Result<[u8; 16]> {
        self.seed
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
            StartupRequest::Hello { seed, .. } if !self.opened => {
                if *seed == [0; 16] {
                    return Err(Error::new(Code::RpcIllegal, "Proc hello is illegal"));
                }
                self.seed = Some(*seed);
                Ok(StartupAction::Hello {
                    append_timeout: self.options.append_timeout_ms(),
                    clock_sync_interval: self.options.clock_sync_interval_ms(),
                    repair: RepairSettings {
                        repair_pages: self.options.repair.pages,
                        repair_timeout: self.options.repair_timeout_ms(),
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
