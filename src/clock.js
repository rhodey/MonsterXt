import * as Err from './error.js'
import * as wire from './wire.js'
import * as wirePeer from './wire-peer.js'
import { FOLLOWER, LEADER } from './raft.js'

const DEFAULT_MAX_SAMPLES = 1_024
const DEFAULT_MAX_SAMPLE_BYTES = 16 * 1024 * 1024
const DEFAULT_CLOCK_SYNC_INTERVAL = 500
const BURST_COUNT = 5
const BURST_INTERVAL_MS = 25
const WINDOW_SIZE = 8
const MAX_PENDING_PROBES = 16

const SCALE = 1_000_000_000n
const MAX_SKEW_PPB = 500_000n
const MAX_SLEW_PPB = 50_000_000n
const MIN_SKEW_SPAN_NS = 1_000_000_000n
const MAX_SKEW_SPAN_NS = 60_000_000_000n
const MIN_SLEW_TAU_NS = 50_000_000n

const DISSENT_MARGIN_NS = 20_000_000n
const DISSENT_CONFIRM_PROBES = 3
const FOLLOWER_SELF_FENCE_PROBES = 6

const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)
const monsterIllegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)
const clamp = (value, min, max) => (value < min ? min : value > max ? max : value)
const absBigInt = (value) => (value < 0n ? -value : value)

function normalizeClockSyncInterval(opts = {}) {
  const clockSyncInterval = opts.clockSyncInterval ?? DEFAULT_CLOCK_SYNC_INTERVAL
  if (!Number.isSafeInteger(clockSyncInterval) || clockSyncInterval < 0) {
    throw illegal('clockSyncInterval must be a non-negative safe integer')
  }
  return clockSyncInterval
}

function normalizeSampleOptions(opts = {}) {
  const maxSamples = opts.maxSamples ?? DEFAULT_MAX_SAMPLES
  const maxSampleBytes = opts.maxSampleBytes ?? DEFAULT_MAX_SAMPLE_BYTES
  if (!Number.isSafeInteger(maxSamples) || maxSamples < 1) {
    throw illegal('maxSamples must be a positive safe integer')
  }
  if (!Number.isSafeInteger(maxSampleBytes) || maxSampleBytes < 1) {
    throw illegal('maxSampleBytes must be a positive safe integer')
  }
  return { maxSamples, maxSampleBytes }
}

/**
 * Deterministic 2-Proc run clock executed identically inside ProcA and ProcB.
 * All timestamps are derived solely from Gate's validated monoNs input; timers
 * run on the Proc's Executor; quorum dissent watchdogs detect leader clock jumps.
 */
class ProcClock {
  constructor(engine) {
    this.engine = engine
    this.clockSyncInterval = normalizeClockSyncInterval(engine.opts)
    this.enabled = this.clockSyncInterval > 0
    this.role = null
    this.run = null
    this.leader = null
    this.term = null
    this._runOrigin = null
    this._lastNow = 0n
    this._lastMono = null
    this._synced = false
    this._baseMono = 0n
    this._baseRun = 0n
    this._skewPpb = 0n
    this._ratePpb = 0n
    this._hasSkew = false
    this._skewRef = null
    this._lastSkewUpdateT = null
    this._window = []
    this._pending = new Set()
    this._probeTimer = null
    this._probeDelayMs = this.clockSyncInterval
    this._burstRemaining = 0
    this._dissentSign = 0
    this._dissentStreak = 0
    this._dissenters = new Map()
  }

  _cancelProbe() {
    if (this._probeTimer !== null) {
      this.engine.executor.cancel(this._probeTimer)
      this._probeTimer = null
    }
  }

  _dissentExpiryMs() {
    return Math.max(4 * this.clockSyncInterval, 2 * this.engine.opts.electionTimeout)
  }

  _emitClear() {
    if (!this.enabled) { return }
    this.engine.output('gate', { type: 'clock_clear' })
  }

  _emitLease(ready) {
    if (!this.enabled || this.run === null) { return }
    const baseMono = this.role === LEADER ? this._lastMono : this._baseMono
    const baseRun = this.role === LEADER ? this._lastNow : this._baseRun
    const ratePpb = this.role === LEADER ? 0n : this._ratePpb
    this.engine.output('gate', {
      type: 'clock_lease',
      run: this.run,
      baseMono,
      baseRun,
      ratePpb,
      ready,
    })
  }

  _resetState() {
    this._cancelProbe()
    this.role = null
    this.run = null
    this.leader = null
    this.term = null
    this._runOrigin = null
    this._lastNow = 0n
    this._lastMono = null
    this._synced = false
    this._baseMono = 0n
    this._baseRun = 0n
    this._skewPpb = 0n
    this._ratePpb = 0n
    this._hasSkew = false
    this._skewRef = null
    this._lastSkewUpdateT = null
    this._window = []
    this._pending.clear()
    this._probeDelayMs = this.clockSyncInterval
    this._burstRemaining = 0
    this._dissentSign = 0
    this._dissentStreak = 0
    this._dissenters.clear()
  }

  reset() {
    const hadState = this.role !== null || this.run !== null
    this._resetState()
    if (hadState && !this.engine.stopped && this.engine.proc.executor.running) {
      this._emitClear()
    }
  }

  onStatus(status, monoNs) {
    if (!this.enabled) { return }
    if (status.run === null) {
      this.reset()
      return
    }
    if (status.state === LEADER) {
      if (this.role === LEADER && this.run === status.run && this.term === status.term) {
        return
      }
      const sameRun = this.run === status.run
      const wasReady = sameRun && (this.role === LEADER || this._synced)
      const carry = wasReady ? (this.now(monoNs) ?? this._lastNow) : 0n
      this._resetState()
      this.role = LEADER
      this.run = status.run
      this.leader = this.engine.id
      this.term = status.term
      this._runOrigin = monoNs - carry
      this._lastNow = carry
      this._lastMono = monoNs
      this._emitLease(!wasReady)
      return
    }
    if (status.state === FOLLOWER && status.leader !== null) {
      if (
        this.role === FOLLOWER &&
        this.run === status.run &&
        this.leader === status.leader &&
        this.term === status.term
      ) {
        return
      }
      if (this.run === status.run && (this.role === LEADER || this._synced)) {
        const carry = this.now(monoNs) ?? this._lastNow
        this._cancelProbe()
        this.role = FOLLOWER
        this.leader = status.leader
        this.term = status.term
        this._baseMono = monoNs
        this._baseRun = carry
        this._lastNow = carry
        this._lastMono = monoNs
        this._ratePpb = this._skewPpb
        this._synced = true
        this._window = []
        this._pending.clear()
        this._skewRef = null
        this._lastSkewUpdateT = null
        this._probeDelayMs = this.clockSyncInterval
        this._burstRemaining = BURST_COUNT
        this._dissentSign = 0
        this._dissentStreak = 0
        this._dissenters.clear()
        this._emitLease(false)
        this.probe(monoNs)
        return
      }
      this._resetState()
      this.role = FOLLOWER
      this.run = status.run
      this.leader = status.leader
      this.term = status.term
      this._burstRemaining = BURST_COUNT
      this._emitClear()
      this.probe(monoNs)
      return
    }
    // Candidate or leaderless follower on the same run: carry clock forward without probing.
    if (this.run === status.run && (this.role === LEADER || this._synced)) {
      const carry = this.now(monoNs) ?? this._lastNow
      this._cancelProbe()
      this.role = FOLLOWER
      this.leader = null
      this.term = status.term
      this._baseMono = monoNs
      this._baseRun = carry
      this._lastNow = carry
      this._lastMono = monoNs
      this._ratePpb = this._skewPpb
      this._synced = true
      this._window = []
      this._pending.clear()
      this._dissentSign = 0
      this._dissentStreak = 0
      this._dissenters.clear()
      this._emitLease(false)
      return
    }
    this.reset()
  }

  _evalFollower(monoNs) {
    const elapsed = monoNs > this._baseMono ? monoNs - this._baseMono : 0n
    const value = this._baseRun + (elapsed * (SCALE + this._ratePpb)) / SCALE
    return value < 0n ? 0n : value
  }

  _evalChecked(monoNs) {
    if (this._lastMono === null) {
      throw monsterIllegal('RunClock monotonic anchor is missing')
    }
    if (monoNs < this._lastMono) {
      throw monsterIllegal('RunClock monotonic clock regressed')
    }
    const dt = monoNs - this._lastMono
    if (this.role === LEADER) {
      if (this._runOrigin === null) {
        throw monsterIllegal('RunClock origin is missing')
      }
      const computed = monoNs - this._runOrigin
      if (computed < 0n || computed < this._lastNow || computed - this._lastNow !== dt) {
        throw monsterIllegal('RunClock monotonic state corrupted')
      }
      return computed
    }
    if (this.role === FOLLOWER && this._synced) {
      if (monoNs < this._baseMono || this._ratePpb < -MAX_SLEW_PPB || this._ratePpb > MAX_SLEW_PPB) {
        throw monsterIllegal('RunClock follower servo state corrupted')
      }
      const computed = this._evalFollower(monoNs)
      const maxAdvance = (dt * (SCALE + MAX_SLEW_PPB)) / SCALE + 1n
      if (computed < this._lastNow || computed - this._lastNow > maxAdvance) {
        throw monsterIllegal('RunClock monotonic state corrupted')
      }
      return computed
    }
    throw monsterIllegal('RunClock is not synchronized')
  }

  now(monoNs) {
    if (!this.enabled || this.run === null) { return null }
    if (this.role === LEADER || (this.role === FOLLOWER && this._synced)) {
      const value = this._evalChecked(monoNs)
      this._lastNow = value
      this._lastMono = monoNs
      return value
    }
    return null
  }

  probe(monoNs) {
    if (!this.enabled || this.role !== FOLLOWER || this.run === null || this.leader === null) {
      return
    }
    this._cancelProbe()
    if (this._pending.size >= MAX_PENDING_PROBES) {
      this._pending.delete(this._pending.values().next().value)
    }
    this._pending.add(monoNs)
    const dissent = this._dissentStreak >= DISSENT_CONFIRM_PROBES ? this._dissentSign : 0
    this.engine.send(this.leader, { type: 'clock_req', t1: monoNs, dissent })

    let delay = this.clockSyncInterval
    if (this._burstRemaining > 1) {
      this._burstRemaining -= 1
      delay = Math.min(BURST_INTERVAL_MS, this.clockSyncInterval)
    } else if (this._dissentStreak > 0) {
      this._burstRemaining = 0
      delay = Math.min(BURST_INTERVAL_MS, this.clockSyncInterval)
    } else {
      this._burstRemaining = 0
    }
    this._probeDelayMs = delay
    this._probeTimer = this.engine.executor.after(delay, () => {
      this._probeTimer = null
      this.probe(this.engine.monoNs)
    })
  }

  onClockReq(from, msg, monoNs, timems) {
    if (!this.enabled || this.role !== LEADER || msg.run !== this.run) { return }
    const t2 = this.now(monoNs)
    if (t2 === null) { return }
    const dissent = msg.dissent ?? 0
    if (dissent === 0) {
      this._dissenters.delete(from)
    } else if (dissent === -1 || dissent === 1) {
      this._dissenters.set(from, { sign: dissent, at: timems })
      const expiry = this._dissentExpiryMs()
      let count = 0
      for (const [peer, entry] of this._dissenters) {
        if (timems - entry.at > expiry) {
          this._dissenters.delete(peer)
        } else if (entry.sign === dissent) {
          count += 1
        }
      }
      if (count >= this.engine.quorum) {
        this.engine.fatal(monsterIllegal('leader clock rejected by quorum'))
        return
      }
    }
    this.engine.send(from, { type: 'clock_res', t1: msg.t1, t2, t3: t2 })
  }

  onClockRes(from, msg, monoNs) {
    if (!this.enabled || this.role !== FOLLOWER || msg.run !== this.run || msg.from !== this.leader) {
      return
    }
    if (!this._pending.delete(msg.t1)) { return }
    if (monoNs < msg.t1 || msg.t3 < msg.t2) { return }

    const rtt = (monoNs - msg.t1) - (msg.t3 - msg.t2)
    if (rtt < 0n) { return }
    const offset = ((msg.t2 - msg.t1) + (msg.t3 - monoNs)) / 2n

    if (!this._synced) {
      this._recordWindow(monoNs, offset, rtt)
      const best = this._bestPoint()
      this._updateSkew(best)
      const rawTarget = best.t + best.offset + ((monoNs - best.t) * (SCALE + this._skewPpb)) / SCALE
      const target = rawTarget < 0n ? 0n : rawTarget
      this._baseMono = monoNs
      this._baseRun = target
      this._lastNow = target
      this._lastMono = monoNs
      this._ratePpb = this._skewPpb
      this._synced = true
      this._dissentSign = 0
      this._dissentStreak = 0
      this._emitLease(true)
      return
    }

    const anchorRun = this._evalChecked(monoNs)
    const rawProbeTarget = monoNs + offset
    const probeTarget = rawProbeTarget < 0n ? 0n : rawProbeTarget
    const probeErr = probeTarget - anchorRun
    const provableErr = absBigInt(probeErr) - rtt / 2n

    if (provableErr > DISSENT_MARGIN_NS) {
      const sign = probeErr > 0n ? 1 : -1
      if (this._dissentSign === sign) {
        this._dissentStreak += 1
      } else {
        this._dissentSign = sign
        this._dissentStreak = 1
      }
      // Re-probe promptly while confirming divergence; never slew toward a dissenting sample.
      this._cancelProbe()
      const delay = Math.min(BURST_INTERVAL_MS, this.clockSyncInterval)
      this._probeDelayMs = delay
      this._probeTimer = this.engine.executor.after(delay, () => {
        this._probeTimer = null
        this.probe(this.engine.monoNs)
      })
      if (this._dissentStreak >= FOLLOWER_SELF_FENCE_PROBES) {
        this.engine.fatal(monsterIllegal('follower clock diverged from leader'))
      }
      return
    }

    this._dissentSign = 0
    this._dissentStreak = 0
    this._recordWindow(monoNs, offset, rtt)
    const best = this._bestPoint()
    this._updateSkew(best)

    const rawTarget = best.t + best.offset + ((monoNs - best.t) * (SCALE + this._skewPpb)) / SCALE
    const target = rawTarget < 0n ? 0n : rawTarget

    this._baseMono = monoNs
    this._lastMono = monoNs
    this._baseRun = anchorRun
    this._lastNow = anchorRun
    const phaseErr = target - anchorRun
    const tauNs = BigInt(this._probeDelayMs || this.clockSyncInterval) * 1_000_000n
    const slewTau = tauNs > MIN_SLEW_TAU_NS ? tauNs : MIN_SLEW_TAU_NS
    const slewPpb = clamp((phaseErr * SCALE) / slewTau, -MAX_SLEW_PPB, MAX_SLEW_PPB)
    this._ratePpb = clamp(this._skewPpb + slewPpb, -MAX_SLEW_PPB, MAX_SLEW_PPB)
    this._emitLease(false)
  }

  _recordWindow(t, offset, rtt) {
    this._window.push({ t, offset, rtt })
    if (this._window.length > WINDOW_SIZE) { this._window.shift() }
  }

  _bestPoint() {
    let best = this._window[0]
    for (let i = 1; i < this._window.length; i += 1) {
      if (this._window[i].rtt <= best.rtt) { best = this._window[i] }
    }
    return best
  }

  _updateSkew(best) {
    if (this._skewRef === null) {
      this._skewRef = best
      return
    }
    const dt = best.t - this._skewRef.t
    if (dt < MIN_SKEW_SPAN_NS) {
      if (best.rtt < this._skewRef.rtt) { this._skewRef = best }
      return
    }
    if (this._lastSkewUpdateT !== null && best.t <= this._lastSkewUpdateT) { return }
    const slopePpb = clamp(((best.offset - this._skewRef.offset) * SCALE) / dt,
      -MAX_SKEW_PPB, MAX_SKEW_PPB)
    this._skewPpb = this._hasSkew ? (this._skewPpb * 3n + slopePpb) / 4n : slopePpb
    this._hasSkew = true
    this._lastSkewUpdateT = best.t
    if (dt >= MAX_SKEW_SPAN_NS) { this._skewRef = best }
  }

  sample(data, monoNs) {
    if (!this.enabled || this.run === null) { return }
    const timestamp = this.now(monoNs)
    if (timestamp === null) { return }
    if (this.role === LEADER) {
      this.engine.proc.outputSample(this.engine.id, {
        type: 'sample',
        from: this.engine.id,
        run: this.run,
        timestamp,
        data,
      })
      return
    }
    if (this.role === FOLLOWER && this.leader !== null) {
      this.engine.proc.outputSample(this.leader, {
        type: 'sample',
        from: this.engine.id,
        run: this.run,
        timestamp,
        data,
      })
    }
  }
}

/**
 * Synchronous Gate-side view of the 2-Proc clock lease plus leader-side raw
 * XXH3-verified sample frame buffer.
 */
class GateClock {
  constructor({ id, nodes, maxSamples = DEFAULT_MAX_SAMPLES, maxSampleBytes = DEFAULT_MAX_SAMPLE_BYTES, warn }) {
    this.id = id
    this.nodes = nodes
    this.maxSamples = maxSamples
    this.maxSampleBytes = maxSampleBytes
    this._warn = warn
    this.enabled = true
    this.role = null
    this.activeRun = null
    this._lease = null
    this._lastNow = 0n
    this._lastMono = null
    this._samples = []
    this._sampleBytes = 0
  }

  get hasLease() {
    return this._lease !== null
  }

  setEnabled(enabled) {
    this.enabled = enabled
    if (!enabled) { this.reset() }
  }

  reset() {
    this.role = null
    this.activeRun = null
    this._lease = null
    this._lastNow = 0n
    this._lastMono = null
    this._samples = []
    this._sampleBytes = 0
  }

  _requireEnabled() {
    if (!this.enabled) {
      throw illegal('clock and sampling are disabled')
    }
  }

  onStatus(status) {
    if (status.run === null) {
      this.role = null
      this.activeRun = null
      this._lease = null
      this._lastNow = 0n
      this._lastMono = null
      this._samples = []
      this._sampleBytes = 0
      return
    }
    if (this.activeRun !== status.run) {
      this._samples = []
      this._sampleBytes = 0
      this._lease = null
      this._lastNow = 0n
      this._lastMono = null
    }
    this.activeRun = status.run
    this.role = status.state
    if (status.state !== LEADER) {
      this._samples = []
      this._sampleBytes = 0
    }
  }

  applyLease(notice) {
    if (!this.enabled) { return null }
    if (notice.run !== this.activeRun) {
      this._samples = []
      this._sampleBytes = 0
      this._lastNow = 0n
      this._lastMono = null
    }
    const prevBase = this._lease
    this._lease = {
      run: notice.run,
      baseMono: notice.baseMono,
      baseRun: notice.baseRun,
      ratePpb: notice.ratePpb,
    }
    if (notice.ratePpb < -MAX_SLEW_PPB || notice.ratePpb > MAX_SLEW_PPB) {
      throw monsterIllegal('GateClock lease rate out of bounds')
    }
    if (prevBase === null || prevBase.run !== notice.run || notice.baseMono !== prevBase.baseMono) {
      this._lastMono = notice.baseMono
      this._lastNow = notice.baseRun
    }
    return notice.ready ? notice.run : null
  }

  clearLease() {
    this._lease = null
    this._lastNow = 0n
    this._lastMono = null
  }

  now(monoNs, isOpen = true) {
    this._requireEnabled()
    if (!isOpen || this._lease === null || this.activeRun === null || this._lease.run !== this.activeRun) {
      return null
    }
    const { baseMono, baseRun, ratePpb } = this._lease
    if (ratePpb < -MAX_SLEW_PPB || ratePpb > MAX_SLEW_PPB) {
      throw monsterIllegal('GateClock lease state corrupted')
    }
    if (monoNs < baseMono) {
      // A synchronous call can observe the lease slightly before the next anchor update only on regression.
      throw monsterIllegal('GateClock monotonic clock regressed')
    }
    if (this._lastMono !== null && monoNs < this._lastMono) {
      throw monsterIllegal('GateClock monotonic clock regressed')
    }
    const elapsed = monoNs - baseMono
    const value = baseRun + (elapsed * (SCALE + ratePpb)) / SCALE
    const clamped = value < 0n ? 0n : value
    if (this._lastMono !== null) {
      const dt = monoNs - this._lastMono
      const maxAdvance = (dt * (SCALE + MAX_SLEW_PPB)) / SCALE + 1n
      if (clamped < this._lastNow || clamped - this._lastNow > maxAdvance) {
        throw monsterIllegal('GateClock monotonic state corrupted')
      }
    }
    this._lastNow = clamped
    this._lastMono = monoNs
    return clamped
  }

  pushFrame(frame, payload, { local = false } = {}) {
    if (!this.enabled || this.role !== LEADER || this.activeRun === null) { return }
    let decoded
    try {
      decoded = wirePeer.decodeGatePeer(payload)
    } catch (err) {
      this._warn(Err.wrapError(err, null, 'cluster frame: '))
      return
    }
    const { to, message } = decoded
    const validFrom = local ? message.from === this.id : (message.from !== this.id && this.nodes.includes(message.from))
    if (to !== this.id || !validFrom || message.type !== 'sample') {
      this._warn(new Err.ErrorWithCode('gate peer frame has invalid routing', Err.RPC_ILLEGAL))
      return
    }
    if (message.run !== this.activeRun) { return }
    const dataLen = message.data.length
    if (dataLen > this.maxSampleBytes) {
      this._warn(new Err.ErrorWithCode('sample exceeds maximum sample bytes; dropped sample'))
      return
    }
    let dropped = false
    while (this._samples.length >= this.maxSamples ||
      (this._samples.length > 0 && this._sampleBytes + dataLen > this.maxSampleBytes)) {
      const oldest = this._samples.shift()
      this._sampleBytes -= oldest[0]
      dropped = true
    }
    if (dropped) {
      this._warn(new Err.ErrorWithCode('sample queue full; dropped oldest sample'))
    }
    this._samples.push([dataLen, Buffer.from(frame)])
    this._sampleBytes += dataLen
  }

  samples(isOpen = true) {
    this._requireEnabled()
    if (!isOpen || this.role !== LEADER || this.activeRun === null) { return null }
    const raw = this._samples
    this._samples = []
    this._sampleBytes = 0
    const entries = []
    for (const [, frame] of raw) {
      let payload
      try {
        payload = wire.verifyFrame(frame)
      } catch (err) {
        throw Err.wrapError(err, Err.MONSTER_CORRUPT, 'sample frame verification failed: ')
      }
      const { message } = wirePeer.decodeGatePeer(payload)
      if (message.run !== this.activeRun) { continue }
      entries.push([message.from, message.timestamp, message.data, frame])
    }
    entries.sort((a, b) => (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0))
    return [this.activeRun, entries]
  }
}

export {
  ProcClock,
  GateClock,
  normalizeClockSyncInterval,
  normalizeSampleOptions,
  DEFAULT_MAX_SAMPLES,
  DEFAULT_MAX_SAMPLE_BYTES,
  DEFAULT_CLOCK_SYNC_INTERVAL,
  DISSENT_MARGIN_NS,
  DISSENT_CONFIRM_PROBES,
  FOLLOWER_SELF_FENCE_PROBES,
}
