//! 2-Proc deterministic run-relative monotonic clock with quorum dissent watchdog,
//! plus Gate-side lease evaluator and raw XXH3-verified sample buffer.
use crate::{
    error::{Code, Error, Result},
    executor::{Executor, TimerId},
    peer::{self, GateEnvelope, GateRpc},
    protocol::{State, Status},
    rpc::Rpc,
    wire,
};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, VecDeque},
    rc::Rc,
    time::{Duration, Instant as StdInstant},
};

pub const DEFAULT_MAX_SAMPLES: usize = 1_024;
pub const DEFAULT_MAX_SAMPLE_BYTES: usize = 16 * 1024 * 1024;
pub const DEFAULT_CLOCK_SYNC_INTERVAL: Duration = Duration::from_millis(100);

const BURST_COUNT: usize = 5;
const BURST_INTERVAL_MS: u64 = 5;
const WINDOW_SIZE: usize = 8;
const MAX_PENDING_PROBES: usize = 16;

const SCALE: i128 = 1_000_000_000;
const MAX_SKEW_PPB: i128 = 500_000;
const MAX_SLEW_PPB: i128 = 50_000_000;
const MIN_SKEW_SPAN_NS: i128 = 1_000_000_000;
const MAX_SKEW_SPAN_NS: i128 = 60_000_000_000;
const MIN_SLEW_TAU_NS: i128 = 20_000_000;

pub const DISSENT_MARGIN_NS: i128 = 20_000_000;
pub const DISSENT_CONFIRM_PROBES: usize = 3;
pub const FOLLOWER_SELF_FENCE_PROBES: usize = 6;

pub type MonoClock = Rc<dyn Fn() -> u64>;
pub type SampleEntry = (String, u64, Bytes, Bytes);

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ClockLease {
    pub run: String,
    pub base_mono: u64,
    pub base_run: u64,
    pub rate_ppb: i64,
    pub ready: bool,
}

#[derive(Clone, Copy, Debug)]
struct SamplePoint {
    t: i128,
    offset: i128,
    rtt: i128,
}

#[derive(Clone, Copy, Debug)]
struct Dissenter {
    sign: i8,
    at_ms: u64,
}

#[derive(Clone, Debug)]
pub(crate) enum ClockAction {
    Send(String, Rpc),
    Lease(ClockLease),
    Clear,
    Fatal(Error),
}

pub fn validate_sample_options(max_samples: usize, max_sample_bytes: usize) -> Result<()> {
    if max_samples == 0 {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "max_samples must be positive",
        ));
    }
    if max_sample_bytes == 0 {
        return Err(Error::new(
            Code::ArgumentIllegal,
            "max_sample_bytes must be positive",
        ));
    }
    Ok(())
}

pub(crate) fn default_mono_clock() -> MonoClock {
    let origin = StdInstant::now();
    Rc::new(move || u64::try_from(origin.elapsed().as_nanos()).unwrap_or(u64::MAX))
}

/// Deterministic 2-Proc clock state machine running identically in ProcA and ProcB.
pub(crate) struct ProcClock {
    id: String,
    quorum: usize,
    election_timeout_ms: u64,
    sync_interval_ms: u64,
    enabled: bool,

    role: Option<State>,
    run: Option<String>,
    leader: Option<String>,
    term: Option<i64>,
    run_origin: Option<i128>,
    last_now: u64,
    last_mono: Option<u64>,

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
    probe_timer: Option<TimerId>,
    probe_delay_ms: u64,
    burst_remaining: usize,

    dissent_sign: i8,
    dissent_streak: usize,
    dissenters: BTreeMap<String, Dissenter>,
}

impl ProcClock {
    pub fn new(id: String, quorum: usize, election_timeout_ms: u64, sync_interval_ms: u64) -> Self {
        Self {
            id,
            quorum,
            election_timeout_ms,
            sync_interval_ms,
            enabled: sync_interval_ms > 0,
            role: None,
            run: None,
            leader: None,
            term: None,
            run_origin: None,
            last_now: 0,
            last_mono: None,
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
            probe_timer: None,
            probe_delay_ms: sync_interval_ms,
            burst_remaining: 0,
            dissent_sign: 0,
            dissent_streak: 0,
            dissenters: BTreeMap::new(),
        }
    }

    fn dissent_expiry_ms(&self) -> u64 {
        self.sync_interval_ms
            .saturating_mul(4)
            .max(self.election_timeout_ms.saturating_mul(2))
    }

    fn cancel_probe<T>(&mut self, executor: &mut Executor<T>) {
        if let Some(timer) = self.probe_timer.take() {
            executor.cancel(timer);
        }
    }

    fn reset_state<T>(&mut self, executor: &mut Executor<T>) {
        self.cancel_probe(executor);
        self.role = None;
        self.run = None;
        self.leader = None;
        self.term = None;
        self.run_origin = None;
        self.last_now = 0;
        self.last_mono = None;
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
        self.probe_delay_ms = self.sync_interval_ms;
        self.burst_remaining = 0;
        self.dissent_sign = 0;
        self.dissent_streak = 0;
        self.dissenters.clear();
    }

    pub fn clear_on_stop(&mut self) {
        self.probe_timer = None;
        self.role = None;
        self.run = None;
        self.leader = None;
        self.term = None;
        self.run_origin = None;
        self.last_now = 0;
        self.last_mono = None;
        self.synced = false;
        self.window.clear();
        self.pending.clear();
        self.dissent_sign = 0;
        self.dissent_streak = 0;
        self.dissenters.clear();
    }

    fn current_lease(&self, ready: bool) -> ClockAction {
        let Some(run) = self.run.clone() else {
            return ClockAction::Clear;
        };
        let (base_mono, base_run, rate_ppb) = if self.role == Some(State::Leader) {
            (self.last_mono.unwrap_or(0), self.last_now, 0i64)
        } else {
            (
                u64::try_from(self.base_mono.max(0)).unwrap_or(0),
                u64::try_from(self.base_run.max(0)).unwrap_or(u64::MAX),
                i64::try_from(self.rate_ppb).unwrap_or(0),
            )
        };
        ClockAction::Lease(ClockLease {
            run,
            base_mono,
            base_run,
            rate_ppb,
            ready,
        })
    }

    pub fn on_status<T>(
        &mut self,
        status: &Status,
        mono_ns: u64,
        executor: &mut Executor<T>,
        probe_task: T,
    ) -> Result<Vec<ClockAction>> {
        if !self.enabled {
            return Ok(Vec::new());
        }
        let mut actions = Vec::new();
        let Some(run) = status.run.as_deref() else {
            let had_state = self.role.is_some() || self.run.is_some();
            self.reset_state(executor);
            if had_state {
                actions.push(ClockAction::Clear);
            }
            return Ok(actions);
        };
        if status.state == State::Leader {
            if self.role == Some(State::Leader)
                && self.run.as_deref() == Some(run)
                && self.term == Some(status.term)
            {
                return Ok(actions);
            }
            let same_run = self.run.as_deref() == Some(run);
            let was_ready = same_run && (self.role == Some(State::Leader) || self.synced);
            let carry = if was_ready {
                self.now(mono_ns)?.unwrap_or(self.last_now)
            } else {
                0
            };
            self.reset_state(executor);
            self.role = Some(State::Leader);
            self.run = Some(run.to_owned());
            self.leader = Some(self.id.clone());
            self.term = Some(status.term);
            self.run_origin = Some(mono_ns as i128 - carry as i128);
            self.last_now = carry;
            self.last_mono = Some(mono_ns);
            actions.push(self.current_lease(!was_ready));
            return Ok(actions);
        }
        if status.state == State::Follower
            && let Some(leader) = status.leader.as_deref()
        {
            if self.role == Some(State::Follower)
                && self.run.as_deref() == Some(run)
                && self.leader.as_deref() == Some(leader)
                && self.term == Some(status.term)
            {
                return Ok(actions);
            }
            if self.run.as_deref() == Some(run) && (self.role == Some(State::Leader) || self.synced)
            {
                let carry = self.now(mono_ns)?.unwrap_or(self.last_now);
                self.cancel_probe(executor);
                self.role = Some(State::Follower);
                self.leader = Some(leader.to_owned());
                self.term = Some(status.term);
                self.base_mono = mono_ns as i128;
                self.base_run = carry as i128;
                self.last_now = carry;
                self.last_mono = Some(mono_ns);
                self.rate_ppb = self.skew_ppb;
                self.synced = true;
                self.window.clear();
                self.pending.clear();
                self.skew_ref = None;
                self.last_skew_update_t = None;
                self.probe_delay_ms = self.sync_interval_ms;
                self.burst_remaining = BURST_COUNT;
                self.dissent_sign = 0;
                self.dissent_streak = 0;
                self.dissenters.clear();
                actions.push(self.current_lease(false));
                actions.extend(self.probe(mono_ns, executor, probe_task)?);
                return Ok(actions);
            }
            self.reset_state(executor);
            self.role = Some(State::Follower);
            self.run = Some(run.to_owned());
            self.leader = Some(leader.to_owned());
            self.term = Some(status.term);
            self.burst_remaining = BURST_COUNT;
            actions.push(ClockAction::Clear);
            actions.extend(self.probe(mono_ns, executor, probe_task)?);
            return Ok(actions);
        }
        if self.run.as_deref() == Some(run) && (self.role == Some(State::Leader) || self.synced) {
            let carry = self.now(mono_ns)?.unwrap_or(self.last_now);
            self.cancel_probe(executor);
            self.role = Some(State::Follower);
            self.leader = None;
            self.term = Some(status.term);
            self.base_mono = mono_ns as i128;
            self.base_run = carry as i128;
            self.last_now = carry;
            self.last_mono = Some(mono_ns);
            self.rate_ppb = self.skew_ppb;
            self.synced = true;
            self.window.clear();
            self.pending.clear();
            self.dissent_sign = 0;
            self.dissent_streak = 0;
            self.dissenters.clear();
            actions.push(self.current_lease(false));
            return Ok(actions);
        }
        let had_state = self.role.is_some() || self.run.is_some();
        self.reset_state(executor);
        if had_state {
            actions.push(ClockAction::Clear);
        }
        Ok(actions)
    }

    fn eval_follower(&self, mono_ns: i128) -> u64 {
        let elapsed = (mono_ns - self.base_mono).max(0);
        let value = self.base_run + (elapsed * (SCALE + self.rate_ppb)) / SCALE;
        u64::try_from(value.max(0)).unwrap_or(u64::MAX)
    }

    fn eval_checked(&self, mono_ns: u64) -> Result<u64> {
        let last_mono = self.last_mono.ok_or_else(|| {
            Error::new(Code::MonsterIllegal, "RunClock monotonic anchor is missing")
        })?;
        if mono_ns < last_mono {
            return Err(Error::new(
                Code::MonsterIllegal,
                "RunClock monotonic clock regressed",
            ));
        }
        let dt = (mono_ns - last_mono) as i128;
        if self.role == Some(State::Leader) {
            let origin = self
                .run_origin
                .ok_or_else(|| Error::new(Code::MonsterIllegal, "RunClock origin is missing"))?;
            let raw = mono_ns as i128 - origin;
            let computed = u64::try_from(raw)
                .map_err(|_| Error::new(Code::MonsterIllegal, "RunClock leader time corrupted"))?;
            if computed < self.last_now || (computed - self.last_now) as i128 != dt {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "RunClock monotonic state corrupted",
                ));
            }
            return Ok(computed);
        }
        if self.role == Some(State::Follower) && self.synced {
            if (mono_ns as i128) < self.base_mono || self.rate_ppb.abs() > MAX_SLEW_PPB {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "RunClock follower servo state corrupted",
                ));
            }
            let computed = self.eval_follower(mono_ns as i128);
            let max_advance = (dt * (SCALE + MAX_SLEW_PPB)) / SCALE + 1;
            if computed < self.last_now || (computed - self.last_now) as i128 > max_advance {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "RunClock monotonic state corrupted",
                ));
            }
            return Ok(computed);
        }
        Err(Error::new(
            Code::MonsterIllegal,
            "RunClock is not synchronized",
        ))
    }

    pub fn now(&mut self, mono_ns: u64) -> Result<Option<u64>> {
        if !self.enabled || self.run.is_none() {
            return Ok(None);
        }
        if self.role == Some(State::Leader) || (self.role == Some(State::Follower) && self.synced) {
            let value = self.eval_checked(mono_ns)?;
            self.last_now = value;
            self.last_mono = Some(mono_ns);
            return Ok(Some(value));
        }
        Ok(None)
    }

    pub fn probe<T>(
        &mut self,
        mono_ns: u64,
        executor: &mut Executor<T>,
        probe_task: T,
    ) -> Result<Option<ClockAction>> {
        if !self.enabled || self.role != Some(State::Follower) || self.run.is_none() {
            return Ok(None);
        }
        let Some(leader) = self.leader.clone() else {
            return Ok(None);
        };
        self.cancel_probe(executor);
        if self.pending.len() >= MAX_PENDING_PROBES {
            self.pending.pop_front();
        }
        self.pending.push_back(mono_ns);
        let dissent = if self.dissent_streak >= DISSENT_CONFIRM_PROBES {
            self.dissent_sign
        } else {
            0
        };
        let delay = if self.burst_remaining > 1 {
            self.burst_remaining -= 1;
            BURST_INTERVAL_MS.min(self.sync_interval_ms)
        } else if self.dissent_streak > 0 {
            self.burst_remaining = 0;
            BURST_INTERVAL_MS.min(self.sync_interval_ms)
        } else {
            self.burst_remaining = 0;
            self.sync_interval_ms
        };
        self.probe_delay_ms = delay;
        self.probe_timer = Some(executor.after(delay, probe_task, 0)?);
        Ok(Some(ClockAction::Send(
            leader,
            Rpc::ClockReq {
                t1: mono_ns,
                dissent,
            },
        )))
    }

    pub fn on_clock_req(
        &mut self,
        from: &str,
        t1: u64,
        dissent: i8,
        mono_ns: u64,
        timems: u64,
    ) -> Result<Option<ClockAction>> {
        if !self.enabled || self.role != Some(State::Leader) {
            return Ok(None);
        }
        let Some(t2) = self.now(mono_ns)? else {
            return Ok(None);
        };
        if dissent == 0 {
            self.dissenters.remove(from);
        } else if dissent == -1 || dissent == 1 {
            self.dissenters.insert(
                from.to_owned(),
                Dissenter {
                    sign: dissent,
                    at_ms: timems,
                },
            );
            let expiry = self.dissent_expiry_ms();
            self.dissenters
                .retain(|_, entry| timems.saturating_sub(entry.at_ms) <= expiry);
            let count = self
                .dissenters
                .values()
                .filter(|entry| entry.sign == dissent)
                .count();
            if count >= self.quorum {
                return Ok(Some(ClockAction::Fatal(Error::new(
                    Code::MonsterIllegal,
                    "leader clock rejected by quorum",
                ))));
            }
        }
        Ok(Some(ClockAction::Send(
            from.to_owned(),
            Rpc::ClockRes { t1, t2, t3: t2 },
        )))
    }

    #[allow(clippy::too_many_arguments)]
    pub fn on_clock_res<T>(
        &mut self,
        from: &str,
        t1: u64,
        t2: u64,
        t3: u64,
        mono_ns: u64,
        executor: &mut Executor<T>,
        probe_task: T,
    ) -> Result<Option<ClockAction>> {
        if !self.enabled
            || self.role != Some(State::Follower)
            || self.leader.as_deref() != Some(from)
        {
            return Ok(None);
        }
        let Some(index) = self.pending.iter().position(|pending_t1| *pending_t1 == t1) else {
            return Ok(None);
        };
        self.pending.remove(index);
        if mono_ns < t1 || t3 < t2 {
            return Ok(None);
        }
        let (t1_i, t2_i, t3_i, t4_i) = (t1 as i128, t2 as i128, t3 as i128, mono_ns as i128);
        let rtt = (t4_i - t1_i) - (t3_i - t2_i);
        if rtt < 0 {
            return Ok(None);
        }
        let offset = ((t2_i - t1_i) + (t3_i - t4_i)) / 2;

        if !self.synced {
            self.record_window(t4_i, offset, rtt);
            let best = self.best_point();
            self.update_skew(best);
            let raw_target =
                best.t + best.offset + ((t4_i - best.t) * (SCALE + self.skew_ppb)) / SCALE;
            let target = raw_target.max(0);
            self.base_mono = t4_i;
            self.base_run = target;
            self.last_now = u64::try_from(target).unwrap_or(u64::MAX);
            self.last_mono = Some(mono_ns);
            self.rate_ppb = self.skew_ppb;
            self.synced = true;
            self.dissent_sign = 0;
            self.dissent_streak = 0;
            return Ok(Some(self.current_lease(true)));
        }

        let anchor_run = self.eval_checked(mono_ns)?;
        let anchor_i128 = anchor_run as i128;
        let probe_target = (t4_i + offset).max(0);
        let probe_err = probe_target - anchor_i128;
        let provable_err = probe_err.abs() - rtt / 2;

        if provable_err > DISSENT_MARGIN_NS {
            let sign = if probe_err > 0 { 1 } else { -1 };
            if self.dissent_sign == sign {
                self.dissent_streak += 1;
            } else {
                self.dissent_sign = sign;
                self.dissent_streak = 1;
            }
            // Re-probe promptly while confirming divergence; never slew toward a dissenting sample.
            self.cancel_probe(executor);
            let delay = BURST_INTERVAL_MS.min(self.sync_interval_ms);
            self.probe_delay_ms = delay;
            self.probe_timer = Some(executor.after(delay, probe_task, 0)?);
            if self.dissent_streak >= FOLLOWER_SELF_FENCE_PROBES {
                return Ok(Some(ClockAction::Fatal(Error::new(
                    Code::MonsterIllegal,
                    "follower clock diverged from leader",
                ))));
            }
            return Ok(None);
        }

        self.dissent_sign = 0;
        self.dissent_streak = 0;
        self.record_window(t4_i, offset, rtt);
        let best = self.best_point();
        self.update_skew(best);

        let raw_target = best.t + best.offset + ((t4_i - best.t) * (SCALE + self.skew_ppb)) / SCALE;
        let target = raw_target.max(0);

        self.base_mono = t4_i;
        self.last_mono = Some(mono_ns);
        self.base_run = anchor_i128;
        self.last_now = anchor_run;
        let phase_err = target - anchor_i128;
        let tau_ms = if self.probe_delay_ms == 0 {
            self.sync_interval_ms
        } else {
            self.probe_delay_ms
        };
        let tau_ns = i128::from(tau_ms)
            .saturating_mul(1_000_000)
            .max(MIN_SLEW_TAU_NS);
        let slew_ppb = ((phase_err * SCALE) / tau_ns).clamp(-MAX_SLEW_PPB, MAX_SLEW_PPB);
        self.rate_ppb = (self.skew_ppb + slew_ppb).clamp(-MAX_SLEW_PPB, MAX_SLEW_PPB);
        Ok(Some(self.current_lease(false)))
    }

    fn record_window(&mut self, t: i128, offset: i128, rtt: i128) {
        self.window.push_back(SamplePoint { t, offset, rtt });
        if self.window.len() > WINDOW_SIZE {
            self.window.pop_front();
        }
    }

    fn best_point(&self) -> SamplePoint {
        let mut best = self.window[0];
        for point in self.window.iter().skip(1) {
            if point.rtt <= best.rtt {
                best = *point;
            }
        }
        best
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

    pub fn stamp_sample(&mut self, data: Bytes, mono_ns: u64) -> Result<Option<GateEnvelope>> {
        if !self.enabled {
            return Ok(None);
        }
        let Some(run) = self.run.clone() else {
            return Ok(None);
        };
        let Some(timestamp) = self.now(mono_ns)? else {
            return Ok(None);
        };
        let to = if self.role == Some(State::Leader) {
            self.id.clone()
        } else if let Some(leader) = self.leader.clone() {
            leader
        } else {
            return Ok(None);
        };
        Ok(Some(GateEnvelope {
            to,
            from: self.id.clone(),
            run,
            body: GateRpc::Sample { timestamp, data },
        }))
    }
}

/// Gate-side synchronous evaluator for the agreed 2-Proc clock lease plus
/// raw XXH3-verified leader sample buffer.
pub struct GateClock {
    id: String,
    nodes: Vec<String>,
    max_samples: usize,
    max_sample_bytes: usize,
    enabled: bool,
    role: Option<State>,
    active_run: Option<String>,
    lease: Option<ClockLease>,
    last_now: u64,
    last_mono: Option<u64>,
    samples: VecDeque<(usize, Bytes)>,
    sample_bytes: usize,
}

impl GateClock {
    pub fn new(
        id: String,
        nodes: Vec<String>,
        max_samples: usize,
        max_sample_bytes: usize,
    ) -> Result<Self> {
        validate_sample_options(max_samples, max_sample_bytes)?;
        Ok(Self {
            id,
            nodes,
            max_samples,
            max_sample_bytes,
            enabled: true,
            role: None,
            active_run: None,
            lease: None,
            last_now: 0,
            last_mono: None,
            samples: VecDeque::new(),
            sample_bytes: 0,
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled
    }

    pub fn has_lease(&self) -> bool {
        self.lease.is_some()
    }

    pub fn set_enabled(&mut self, enabled: bool) {
        self.enabled = enabled;
        if !enabled {
            self.reset();
        }
    }

    pub fn reset(&mut self) {
        self.role = None;
        self.active_run = None;
        self.lease = None;
        self.last_now = 0;
        self.last_mono = None;
        self.samples.clear();
        self.sample_bytes = 0;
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

    pub fn on_status(&mut self, status: &Status) {
        let Some(run) = status.run.as_deref() else {
            self.role = None;
            self.active_run = None;
            self.lease = None;
            self.last_now = 0;
            self.last_mono = None;
            self.samples.clear();
            self.sample_bytes = 0;
            return;
        };
        if self.active_run.as_deref() != Some(run) {
            self.samples.clear();
            self.sample_bytes = 0;
            self.lease = None;
            self.last_now = 0;
            self.last_mono = None;
        }
        self.active_run = Some(run.to_owned());
        self.role = Some(status.state.clone());
        if status.state != State::Leader {
            self.samples.clear();
            self.sample_bytes = 0;
        }
    }

    pub fn apply_lease(&mut self, lease: ClockLease) -> Result<Option<String>> {
        if !self.enabled {
            return Ok(None);
        }
        if i128::from(lease.rate_ppb).abs() > MAX_SLEW_PPB {
            return Err(Error::new(
                Code::MonsterIllegal,
                "GateClock lease rate out of bounds",
            ));
        }
        if self.active_run.as_deref() != Some(lease.run.as_str()) {
            self.samples.clear();
            self.sample_bytes = 0;
            self.last_now = 0;
            self.last_mono = None;
        }
        let changed_anchor = self
            .lease
            .as_ref()
            .is_none_or(|prev| prev.run != lease.run || prev.base_mono != lease.base_mono);
        if changed_anchor {
            self.last_mono = Some(lease.base_mono);
            self.last_now = lease.base_run;
        }
        let ready = lease.ready.then(|| lease.run.clone());
        self.lease = Some(lease);
        Ok(ready)
    }

    pub fn clear_lease(&mut self) {
        self.lease = None;
        self.last_now = 0;
        self.last_mono = None;
    }

    pub fn now(&mut self, mono_ns: u64, is_open: bool) -> Result<Option<u64>> {
        self.require_enabled()?;
        if !is_open {
            return Ok(None);
        }
        let Some(lease) = &self.lease else {
            return Ok(None);
        };
        if self.active_run.as_deref() != Some(lease.run.as_str()) {
            return Ok(None);
        }
        let rate_ppb = i128::from(lease.rate_ppb);
        if rate_ppb.abs() > MAX_SLEW_PPB {
            return Err(Error::new(
                Code::MonsterIllegal,
                "GateClock lease state corrupted",
            ));
        }
        if mono_ns < lease.base_mono {
            return Err(Error::new(
                Code::MonsterIllegal,
                "GateClock monotonic clock regressed",
            ));
        }
        if let Some(last_mono) = self.last_mono
            && mono_ns < last_mono
        {
            return Err(Error::new(
                Code::MonsterIllegal,
                "GateClock monotonic clock regressed",
            ));
        }
        let elapsed = i128::from(mono_ns - lease.base_mono);
        let raw = i128::from(lease.base_run) + (elapsed * (SCALE + rate_ppb)) / SCALE;
        let value = u64::try_from(raw.max(0)).unwrap_or(u64::MAX);
        if let Some(last_mono) = self.last_mono {
            let dt = i128::from(mono_ns - last_mono);
            let max_advance = (dt * (SCALE + MAX_SLEW_PPB)) / SCALE + 1;
            if value < self.last_now || i128::from(value - self.last_now) > max_advance {
                return Err(Error::new(
                    Code::MonsterIllegal,
                    "GateClock monotonic state corrupted",
                ));
            }
        }
        self.last_now = value;
        self.last_mono = Some(mono_ns);
        Ok(Some(value))
    }

    pub fn push_frame(&mut self, frame: Bytes, payload: &[u8], local: bool) -> Option<Error> {
        if !self.enabled || self.role != Some(State::Leader) {
            return None;
        }
        let active_run = self.active_run.as_deref()?;
        let envelope = match peer::decode_gate_peer(payload) {
            Ok(envelope) => envelope,
            Err(error) => return Some(error.context("cluster frame: ")),
        };
        let valid_from = if local {
            envelope.from == self.id
        } else {
            envelope.from != self.id && self.nodes.iter().any(|n| n == &envelope.from)
        };
        if envelope.to != self.id || !valid_from {
            return Some(Error::new(
                Code::RpcIllegal,
                "gate peer frame has invalid routing",
            ));
        }
        if envelope.run != active_run {
            return None;
        }
        let GateRpc::Sample { data, .. } = envelope.body;
        let data_len = data.len();
        if data_len > self.max_sample_bytes {
            return Some(Error::application(
                "sample exceeds maximum sample bytes; dropped sample",
            ));
        }
        let mut dropped = false;
        while self.samples.len() >= self.max_samples
            || (!self.samples.is_empty()
                && self.sample_bytes.saturating_add(data_len) > self.max_sample_bytes)
        {
            if let Some((oldest_len, _)) = self.samples.pop_front() {
                self.sample_bytes = self.sample_bytes.saturating_sub(oldest_len);
                dropped = true;
            }
        }
        self.sample_bytes = self.sample_bytes.saturating_add(data_len);
        self.samples.push_back((data_len, frame));
        if dropped {
            Some(Error::application(
                "sample queue full; dropped oldest sample",
            ))
        } else {
            None
        }
    }

    pub fn samples(&mut self, is_open: bool) -> Result<Option<(String, Vec<SampleEntry>)>> {
        self.require_enabled()?;
        if !is_open || self.role != Some(State::Leader) {
            return Ok(None);
        }
        let Some(run) = self.active_run.clone() else {
            return Ok(None);
        };
        let raw: Vec<(usize, Bytes)> = self.samples.drain(..).collect();
        self.sample_bytes = 0;
        let mut entries = Vec::with_capacity(raw.len());
        for (_, frame) in raw {
            let payload = wire::verify_frame(&frame).map_err(|error| {
                error
                    .with_code(Code::MonsterCorrupt)
                    .context("sample frame verification failed: ")
            })?;
            let envelope = peer::decode_gate_peer(payload).map_err(|error| {
                error
                    .with_code(Code::MonsterCorrupt)
                    .context("sample frame decode failed: ")
            })?;
            if envelope.run != run {
                continue;
            }
            let GateRpc::Sample { timestamp, data } = envelope.body;
            entries.push((envelope.from, timestamp, data, frame));
        }
        entries.sort_by_key(|entry| entry.1);
        Ok(Some((run, entries)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gate_clock_detects_raw_frame_bitflip_on_drain() {
        let run = "1111111111111111";
        let mut clock = GateClock::new(
            "a".into(),
            vec!["a".into(), "b".into(), "c".into()],
            4,
            1024,
        )
        .unwrap();
        clock.on_status(&Status {
            state: State::Leader,
            leader: Some("a".into()),
            term: 1,
            seq: 0,
            commit_seq: 0,
            run: Some(run.into()),
            followers: Vec::new(),
        });
        let payload = peer::encode_gate_peer(&GateEnvelope {
            to: "a".into(),
            from: "b".into(),
            run: run.into(),
            body: GateRpc::Sample {
                timestamp: 100,
                data: Bytes::from_static(b"ok"),
            },
        })
        .unwrap();
        let frame = wire::frame_payload(&payload, &wire::checksum(&payload)).unwrap();
        assert!(clock.push_frame(frame, &payload, false).is_none());

        // Flip one byte in the stored raw frame and confirm samples() fails closed.
        let mut corrupted = clock.samples[0].1.to_vec();
        let last = corrupted.len() - 1;
        corrupted[last] ^= 0x01;
        clock.samples[0].1 = Bytes::from(corrupted);

        let err = clock.samples(true).unwrap_err();
        assert_eq!(err.code, Some(Code::MonsterCorrupt));
    }

    #[test]
    fn marzullo_watchdog_ignores_asymmetric_spike_and_self_fences_follower() {
        let run = "1111111111111111";
        let mut exec = Executor::new();
        let mut clock = ProcClock::new("b".into(), 2, 100, 100);
        let status = Status {
            state: State::Follower,
            leader: Some("a".into()),
            term: 1,
            seq: 0,
            commit_seq: 0,
            run: Some(run.into()),
            followers: Vec::new(),
        };
        let _ = clock.on_status(&status, 0, &mut exec, ()).unwrap();
        // Initial sync at t1=0, t2=t3=1ms, t4=2ms (offset=0, rtt=2ms).
        let _ = clock.probe(0, &mut exec, ()).unwrap();
        let initial = clock
            .on_clock_res("a", 0, 1_000_000, 1_000_000, 2_000_000, &mut exec, ())
            .unwrap();
        assert!(matches!(initial, Some(ClockAction::Lease(l)) if l.ready));

        // Six asymmetric 40ms spikes (|probe_err| = 40ms, rtt = 100ms -> |err| - rtt/2 = -10ms <= 20ms)
        // must produce zero dissent and never self-fence.
        for i in 1..=6u64 {
            let t1 = i * 200_000_000;
            let action = clock.probe(t1, &mut exec, ()).unwrap();
            assert!(
                matches!(
                    action,
                    Some(ClockAction::Send(_, Rpc::ClockReq { dissent: 0, .. }))
                ),
                "asymmetric spike {i} should send dissent=0"
            );
            let t2 = t1 + 90_000_000;
            let t4 = t1 + 100_000_000;
            let res = clock
                .on_clock_res("a", t1, t2, t2, t4, &mut exec, ())
                .unwrap();
            assert!(!matches!(res, Some(ClockAction::Fatal(_))));
        }

        // Now send tight-RTT 100ms-jumped replies: dissent after 3, self-fence on 6th.
        let base = 2_000_000_000u64;
        for i in 1..=6u64 {
            let t1 = base + i * 10_000_000;
            let action = clock.probe(t1, &mut exec, ()).unwrap();
            let expected_dissent = if i > DISSENT_CONFIRM_PROBES as u64 {
                1
            } else {
                0
            };
            assert!(matches!(
                action,
                Some(ClockAction::Send(_, Rpc::ClockReq { dissent, .. })) if dissent == expected_dissent
            ));
            let t2 = t1 + 100_000_000;
            let t4 = t1 + 2_000_000;
            let res = clock
                .on_clock_res("a", t1, t2, t2, t4, &mut exec, ())
                .unwrap();
            if i == FOLLOWER_SELF_FENCE_PROBES as u64 {
                assert!(matches!(
                    res,
                    Some(ClockAction::Fatal(err)) if err.code == Some(Code::MonsterIllegal)
                ));
            } else {
                assert!(res.is_none(), "dissenting probe {i} must not slew");
            }
        }
    }
}
