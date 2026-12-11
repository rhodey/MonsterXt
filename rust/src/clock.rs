//! Run-relative monotonic nanosecond clock synchronization and leader sample buffering.
use crate::{
    error::{Code, Error, Result},
    peer::{self, GateEnvelope, GateRpc},
    protocol::{State, Status},
    wire,
};
use bytes::Bytes;
use std::{
    collections::VecDeque,
    rc::Rc,
    time::{Duration, Instant as StdInstant},
};

pub const DEFAULT_MAX_SAMPLES: usize = 1_024;
pub const DEFAULT_MAX_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_CLOCK_SYNC_INTERVAL: Duration = Duration::from_millis(100);

const BURST_COUNT: usize = 5;
const BURST_INTERVAL: Duration = Duration::from_millis(5);
const WINDOW_SIZE: usize = 8;
const MAX_PENDING_PROBES: usize = 16;

const SCALE: i128 = 1_000_000_000;
const MAX_SKEW_PPB: i128 = 500_000;
const MAX_SLEW_PPB: i128 = 50_000_000;
const MIN_SKEW_SPAN_NS: i128 = 1_000_000_000;
const MAX_SKEW_SPAN_NS: i128 = 60_000_000_000;
const MIN_SLEW_TAU_NS: i128 = 20_000_000;
const HARD_STEP_NS: i128 = 10_000_000;

pub type MonoClock = Rc<dyn Fn() -> u64>;
pub type SampleEntry = (String, u64, Bytes);

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Outbound {
    pub to: String,
    pub frame: Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StatusAction {
    Unchanged,
    Cleared,
    LeaderReady(String),
    Probe { outbound: Outbound, delay: Duration },
}

#[derive(Clone, Debug, Default)]
pub struct ReceiveAction {
    pub outbound: Option<Outbound>,
    pub warning: Option<Error>,
    pub ready_run: Option<String>,
}

#[derive(Clone, Copy, Debug)]
struct SamplePoint {
    t: i128,
    offset: i128,
    rtt: i128,
}

pub fn validate_clock_options(max_samples: usize, clock_sync_interval: Duration) -> Result<bool> {
    validate_clock_options_with_bytes(max_samples, DEFAULT_MAX_SAMPLE_BYTES, clock_sync_interval)
}

pub fn validate_clock_options_with_bytes(
    max_samples: usize,
    max_sample_bytes: usize,
    clock_sync_interval: Duration,
) -> Result<bool> {
    if (max_samples == 0) != clock_sync_interval.is_zero() {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "max_samples and clock_sync_interval must both be zero to disable clock sampling",
        ));
    }
    if max_samples > 0 && max_sample_bytes == 0 {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "max_sample_bytes must be positive when clock sampling is enabled",
        ));
    }
    Ok(max_samples > 0)
}

pub(crate) fn default_mono_clock() -> MonoClock {
    default_mono()
}

fn default_mono() -> MonoClock {
    let origin = StdInstant::now();
    Rc::new(move || u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX))
}

pub struct RunClock {
    id: String,
    nodes: Vec<String>,
    max_samples: usize,
    max_sample_bytes: usize,
    clock_sync_interval: Duration,
    enabled: bool,
    mono: MonoClock,

    role: Option<State>,
    run: Option<String>,
    leader: Option<String>,
    run_origin: Option<i128>,
    last_now: u64,

    synced: bool,
    base_mono: i128,
    base_run: i128,
    skew_ppb: i128,
    rate_ppb: i128,
    has_skew: bool,
    skew_ref: Option<SamplePoint>,
    last_skew_update_t: Option<i128>,
    window: VecDeque<SamplePoint>,
    pending: VecDeque<u64>,
    probe_delay: Duration,
    burst_remaining: usize,

    samples: VecDeque<SampleEntry>,
    sample_bytes: usize,
}

impl RunClock {
    pub fn new(
        id: String,
        nodes: Vec<String>,
        max_samples: usize,
        clock_sync_interval: Duration,
    ) -> Result<Self> {
        Self::with_limits(
            id,
            nodes,
            max_samples,
            DEFAULT_MAX_SAMPLE_BYTES,
            clock_sync_interval,
            default_mono(),
        )
    }

    pub fn with_mono(
        id: String,
        nodes: Vec<String>,
        max_samples: usize,
        clock_sync_interval: Duration,
        mono: MonoClock,
    ) -> Result<Self> {
        Self::with_limits(
            id,
            nodes,
            max_samples,
            DEFAULT_MAX_SAMPLE_BYTES,
            clock_sync_interval,
            mono,
        )
    }

    pub fn with_limits(
        id: String,
        nodes: Vec<String>,
        max_samples: usize,
        max_sample_bytes: usize,
        clock_sync_interval: Duration,
        mono: MonoClock,
    ) -> Result<Self> {
        let enabled =
            validate_clock_options_with_bytes(max_samples, max_sample_bytes, clock_sync_interval)?;
        Ok(Self {
            id,
            nodes,
            max_samples,
            max_sample_bytes: if enabled { max_sample_bytes } else { 0 },
            clock_sync_interval,
            enabled,
            mono,
            role: None,
            run: None,
            leader: None,
            run_origin: None,
            last_now: 0,
            synced: false,
            base_mono: 0,
            base_run: 0,
            skew_ppb: 0,
            rate_ppb: 0,
            has_skew: false,
            skew_ref: None,
            last_skew_update_t: None,
            window: VecDeque::with_capacity(WINDOW_SIZE),
            pending: VecDeque::with_capacity(MAX_PENDING_PROBES),
            probe_delay: clock_sync_interval,
            burst_remaining: 0,
            samples: VecDeque::new(),
            sample_bytes: 0,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    fn require_enabled(&self) -> Result<()> {
        if !self.enabled {
            return Err(Error::new(
                Code::ArgumentIllegal,
                "clock and sampling are disabled",
            ));
        }
        Ok(())
    }

    pub fn reset(&mut self) {
        self.role = None;
        self.run = None;
        self.leader = None;
        self.run_origin = None;
        self.last_now = 0;
        self.synced = false;
        self.base_mono = 0;
        self.base_run = 0;
        self.skew_ppb = 0;
        self.rate_ppb = 0;
        self.has_skew = false;
        self.skew_ref = None;
        self.last_skew_update_t = None;
        self.window.clear();
        self.pending.clear();
        self.probe_delay = self.clock_sync_interval;
        self.burst_remaining = 0;
        self.samples.clear();
        self.sample_bytes = 0;
    }

    pub fn on_status(&mut self, status: &Status) -> Result<StatusAction> {
        if !self.enabled {
            return Ok(StatusAction::Unchanged);
        }
        let Some(run) = status.run.as_deref() else {
            let had_state = self.role.is_some() || self.run.is_some();
            self.reset();
            return Ok(if had_state {
                StatusAction::Cleared
            } else {
                StatusAction::Unchanged
            });
        };
        if status.state == State::Leader {
            if self.role == Some(State::Leader) && self.run.as_deref() == Some(run) {
                return Ok(StatusAction::Unchanged);
            }
            let same_run = self.run.as_deref() == Some(run);
            let was_ready = same_run && (self.role == Some(State::Leader) || self.synced);
            let carry = if was_ready {
                self.now(true)?.unwrap_or(self.last_now)
            } else {
                0
            };
            self.reset();
            self.role = Some(State::Leader);
            self.run = Some(run.to_owned());
            self.leader = Some(self.id.clone());
            self.run_origin = Some((self.mono)() as i128 - carry as i128);
            self.last_now = carry;
            return Ok(if was_ready {
                StatusAction::Cleared
            } else {
                StatusAction::LeaderReady(run.to_owned())
            });
        }
        if status.state == State::Follower
            && let Some(leader) = status.leader.as_deref()
        {
            if self.role == Some(State::Follower)
                && self.run.as_deref() == Some(run)
                && self.leader.as_deref() == Some(leader)
            {
                return Ok(StatusAction::Unchanged);
            }
            if self.run.as_deref() == Some(run) && (self.role == Some(State::Leader) || self.synced)
            {
                let carry = self.now(true)?.unwrap_or(self.last_now);
                self.role = Some(State::Follower);
                self.leader = Some(leader.to_owned());
                self.base_mono = (self.mono)() as i128;
                self.base_run = carry as i128;
                self.last_now = carry;
                self.rate_ppb = self.skew_ppb;
                self.synced = true;
                self.window.clear();
                self.pending.clear();
                self.skew_ref = None;
                self.last_skew_update_t = None;
                self.probe_delay = self.clock_sync_interval;
                self.burst_remaining = BURST_COUNT;
                self.samples.clear();
                self.sample_bytes = 0;
                return match self.probe()? {
                    Some((outbound, delay)) => Ok(StatusAction::Probe { outbound, delay }),
                    None => Ok(StatusAction::Cleared),
                };
            }
            self.reset();
            self.role = Some(State::Follower);
            self.run = Some(run.to_owned());
            self.leader = Some(leader.to_owned());
            self.burst_remaining = BURST_COUNT;
            return match self.probe()? {
                Some((outbound, delay)) => Ok(StatusAction::Probe { outbound, delay }),
                None => Ok(StatusAction::Cleared),
            };
        }
        if self.run.as_deref() == Some(run) && (self.role == Some(State::Leader) || self.synced) {
            let carry = self.now(true)?.unwrap_or(self.last_now);
            self.role = Some(State::Follower);
            self.leader = None;
            self.base_mono = (self.mono)() as i128;
            self.base_run = carry as i128;
            self.last_now = carry;
            self.rate_ppb = self.skew_ppb;
            self.synced = true;
            self.window.clear();
            self.pending.clear();
            self.samples.clear();
            self.sample_bytes = 0;
            return Ok(StatusAction::Cleared);
        }
        let had_state = self.role.is_some() || self.run.is_some();
        self.reset();
        Ok(if had_state {
            StatusAction::Cleared
        } else {
            StatusAction::Unchanged
        })
    }

    fn eval_follower(&self, mono: i128) -> u64 {
        let elapsed = (mono - self.base_mono).max(0);
        let value = self.base_run + (elapsed * (SCALE + self.rate_ppb)) / SCALE;
        u64::try_from(value.max(0)).unwrap_or(u64::MAX)
    }

    pub fn now(&mut self, is_open: bool) -> Result<Option<u64>> {
        self.require_enabled()?;
        if !is_open || self.run.is_none() {
            return Ok(None);
        }
        if self.role == Some(State::Leader) {
            let origin = self.run_origin.unwrap_or(0);
            let elapsed =
                u64::try_from(((self.mono)() as i128 - origin).max(0)).unwrap_or(u64::MAX);
            let value = elapsed.max(self.last_now);
            self.last_now = value;
            return Ok(Some(value));
        }
        if self.role == Some(State::Follower) && self.synced {
            let value = self.eval_follower((self.mono)() as i128);
            let clamped = value.max(self.last_now);
            self.last_now = clamped;
            return Ok(Some(clamped));
        }
        Ok(None)
    }

    fn encode_frame(&self, to: &str, body: GateRpc) -> Result<Outbound> {
        let run = self
            .run
            .as_ref()
            .ok_or_else(|| Error::new(Code::MonsterIllegal, "missing active run"))?;
        let payload = peer::encode_gate_peer(&GateEnvelope {
            to: to.to_owned(),
            from: self.id.clone(),
            run: run.clone(),
            body,
        })?;
        let frame = wire::frame_payload(&payload, &wire::checksum(&payload))?;
        Ok(Outbound {
            to: to.to_owned(),
            frame,
        })
    }

    pub fn probe(&mut self) -> Result<Option<(Outbound, Duration)>> {
        if !self.enabled || self.role != Some(State::Follower) || self.run.is_none() {
            return Ok(None);
        }
        let Some(leader) = self.leader.clone() else {
            return Ok(None);
        };
        let t1 = (self.mono)();
        if self.pending.len() >= MAX_PENDING_PROBES {
            self.pending.pop_front();
        }
        self.pending.push_back(t1);
        let outbound = self.encode_frame(&leader, GateRpc::ClockReq { t1 })?;
        let delay = if self.burst_remaining > 1 {
            self.burst_remaining -= 1;
            BURST_INTERVAL.min(self.clock_sync_interval)
        } else {
            self.burst_remaining = 0;
            self.clock_sync_interval
        };
        self.probe_delay = delay;
        Ok(Some((outbound, delay)))
    }

    fn on_clock_req(&mut self, from: &str, t1: u64) -> ReceiveAction {
        let Ok(Some(t2)) = self.now(true) else {
            return ReceiveAction::default();
        };
        if self.role != Some(State::Leader) {
            return ReceiveAction::default();
        }
        let Ok(Some(t3)) = self.now(true) else {
            return ReceiveAction::default();
        };
        match self.encode_frame(from, GateRpc::ClockRes { t1, t2, t3 }) {
            Ok(outbound) => ReceiveAction {
                outbound: Some(outbound),
                ..Default::default()
            },
            Err(error) => ReceiveAction {
                warning: Some(error),
                ..Default::default()
            },
        }
    }

    fn on_clock_res(&mut self, from: &str, t1: u64, t2: u64, t3: u64) -> Option<String> {
        let t4 = (self.mono)();
        if self.role != Some(State::Follower) || self.leader.as_deref() != Some(from) {
            return None;
        }
        let index = self
            .pending
            .iter()
            .position(|pending_t1| *pending_t1 == t1)?;
        self.pending.remove(index);
        if t4 < t1 || t3 < t2 {
            return None;
        }
        let (t1, t2, t3, t4) = (t1 as i128, t2 as i128, t3 as i128, t4 as i128);
        let rtt = (t4 - t1) - (t3 - t2);
        if rtt < 0 {
            return None;
        }
        let offset = ((t2 - t1) + (t3 - t4)) / 2;

        self.window.push_back(SamplePoint { t: t4, offset, rtt });
        if self.window.len() > WINDOW_SIZE {
            self.window.pop_front();
        }
        let mut best = self.window[0];
        for point in self.window.iter().skip(1) {
            if point.rtt <= best.rtt {
                best = *point;
            }
        }

        self.update_skew(best);

        let raw_target = best.t + best.offset + ((t4 - best.t) * (SCALE + self.skew_ppb)) / SCALE;
        let target = raw_target.max(0);
        let target_u64 = u64::try_from(target).unwrap_or(u64::MAX);

        if !self.synced {
            self.base_mono = t4;
            self.base_run = target;
            self.last_now = target_u64;
            self.rate_ppb = self.skew_ppb;
            self.synced = true;
            return self.run.clone();
        }

        let current = self.eval_follower(t4);
        let anchor_run = current.max(self.last_now);
        let anchor_i128 = anchor_run as i128;
        self.base_mono = t4;
        let phase_err = target - anchor_i128;

        if phase_err > HARD_STEP_NS {
            self.base_run = target;
            self.last_now = target_u64;
            self.rate_ppb = self.skew_ppb;
            return None;
        }

        self.base_run = anchor_i128;
        self.last_now = anchor_run;
        let probe_ns = if self.probe_delay.is_zero() {
            self.clock_sync_interval.as_nanos()
        } else {
            self.probe_delay.as_nanos()
        };
        let tau_ns = i128::try_from(probe_ns)
            .unwrap_or(i128::MAX)
            .max(MIN_SLEW_TAU_NS);
        let slew_ppb = ((phase_err * SCALE) / tau_ns).clamp(-MAX_SLEW_PPB, MAX_SLEW_PPB);
        self.rate_ppb = (self.skew_ppb + slew_ppb).clamp(-MAX_SLEW_PPB, MAX_SLEW_PPB);
        None
    }

    fn update_skew(&mut self, best: SamplePoint) {
        let Some(skew_ref) = self.skew_ref else {
            self.skew_ref = Some(best);
            return;
        };
        let dt = best.t - skew_ref.t;
        if dt < MIN_SKEW_SPAN_NS {
            if best.rtt < skew_ref.rtt {
                self.skew_ref = Some(best);
            }
            return;
        }
        if self
            .last_skew_update_t
            .is_some_and(|last_t| best.t <= last_t)
        {
            return;
        }
        let slope_ppb =
            (((best.offset - skew_ref.offset) * SCALE) / dt).clamp(-MAX_SKEW_PPB, MAX_SKEW_PPB);
        self.skew_ppb = if self.has_skew {
            (self.skew_ppb * 3 + slope_ppb) / 4
        } else {
            slope_ppb
        };
        self.has_skew = true;
        self.last_skew_update_t = Some(best.t);
        if dt >= MAX_SKEW_SPAN_NS {
            self.skew_ref = Some(best);
        }
    }

    fn push_sample(&mut self, from: String, timestamp: u64, data: Bytes) -> Option<Error> {
        if data.len() > self.max_sample_bytes {
            return Some(Error::application(
                "sample exceeds maximum sample bytes; dropped sample",
            ));
        }
        let mut dropped = false;
        while self.samples.len() >= self.max_samples
            || (!self.samples.is_empty()
                && self.sample_bytes.saturating_add(data.len()) > self.max_sample_bytes)
        {
            if let Some((_, _, oldest)) = self.samples.pop_front() {
                self.sample_bytes = self.sample_bytes.saturating_sub(oldest.len());
                dropped = true;
            }
        }
        self.sample_bytes = self.sample_bytes.saturating_add(data.len());
        self.samples.push_back((from, timestamp, data));
        if dropped {
            Some(Error::application(
                "sample queue full; dropped oldest sample",
            ))
        } else {
            None
        }
    }

    pub fn on_receive(&mut self, payload: &[u8]) -> ReceiveAction {
        if !self.enabled {
            return ReceiveAction::default();
        }
        let envelope = match peer::decode_gate_peer(payload) {
            Ok(envelope) => envelope,
            Err(error) => {
                return ReceiveAction {
                    warning: Some(error.context("cluster frame: ")),
                    ..Default::default()
                };
            }
        };
        if envelope.to != self.id
            || envelope.from == self.id
            || !self.nodes.iter().any(|node| node == &envelope.from)
        {
            return ReceiveAction {
                warning: Some(Error::new(
                    Code::RpcIllegal,
                    "gate peer frame has invalid routing",
                )),
                ..Default::default()
            };
        }
        if self.run.as_deref() != Some(envelope.run.as_str()) {
            return ReceiveAction::default();
        }
        match envelope.body {
            GateRpc::ClockReq { t1 } => self.on_clock_req(&envelope.from, t1),
            GateRpc::ClockRes { t1, t2, t3 } => ReceiveAction {
                ready_run: self.on_clock_res(&envelope.from, t1, t2, t3),
                ..Default::default()
            },
            GateRpc::Sample { timestamp, data } => {
                if self.role != Some(State::Leader) {
                    return ReceiveAction::default();
                }
                ReceiveAction {
                    warning: self.push_sample(envelope.from, timestamp, data),
                    ..Default::default()
                }
            }
        }
    }

    pub fn sample(
        &mut self,
        data: Bytes,
        is_open: bool,
    ) -> Result<(Option<u64>, Option<Outbound>, Option<Error>)> {
        self.require_enabled()?;
        let Some(timestamp) = self.now(is_open)? else {
            return Ok((None, None, None));
        };
        if self.role == Some(State::Leader) {
            let warning = self.push_sample(self.id.clone(), timestamp, data);
            return Ok((Some(timestamp), None, warning));
        }
        if self.role == Some(State::Follower)
            && let Some(leader) = self.leader.clone()
        {
            let outbound = self.encode_frame(&leader, GateRpc::Sample { timestamp, data })?;
            return Ok((Some(timestamp), Some(outbound), None));
        }
        Ok((None, None, None))
    }

    pub fn samples(&mut self, is_open: bool) -> Result<Option<(String, Vec<SampleEntry>)>> {
        self.require_enabled()?;
        if !is_open || self.role != Some(State::Leader) {
            return Ok(None);
        }
        let Some(run) = self.run.clone() else {
            return Ok(None);
        };
        let mut entries: Vec<SampleEntry> = self.samples.drain(..).collect();
        self.sample_bytes = 0;
        entries.sort_by_key(|entry| entry.1);
        Ok(Some((run, entries)))
    }
}
