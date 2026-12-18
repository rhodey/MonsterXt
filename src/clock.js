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
const HARD_STEP_NS = 50_000_000n

const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)
const rpcIllegal = (message) => new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
const monsterIllegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)
const clamp = (value, min, max) => (value < min ? min : value > max ? max : value)

function normalizeClockOptions(opts = {}) {
  const maxSamples = opts.maxSamples ?? DEFAULT_MAX_SAMPLES
  const clockSyncInterval = opts.clockSyncInterval ?? DEFAULT_CLOCK_SYNC_INTERVAL
  const hasMaxSampleBytes = opts.maxSampleBytes !== undefined
  const maxSampleBytes = opts.maxSampleBytes ?? (maxSamples === 0 && clockSyncInterval === 0 ? 0 : DEFAULT_MAX_SAMPLE_BYTES)
  for (const [name, value] of [
    ['maxSamples', maxSamples],
    ['maxSampleBytes', maxSampleBytes],
    ['clockSyncInterval', clockSyncInterval],
  ]) {
    if (!Number.isSafeInteger(value) || value < 0) {
      throw illegal(`${name} must be a non-negative safe integer`)
    }
  }
  if ((maxSamples === 0) !== (clockSyncInterval === 0)) {
    throw illegal('maxSamples and clockSyncInterval must both be zero to disable clock sampling')
  }
  if (maxSamples > 0 && maxSampleBytes === 0) {
    throw illegal('maxSampleBytes must be a positive safe integer when clock sampling is enabled')
  }
  if (maxSamples === 0 && hasMaxSampleBytes && maxSampleBytes !== 0) {
    throw illegal('maxSampleBytes must be zero when clock sampling is disabled')
  }
  return { maxSamples, maxSampleBytes, clockSyncInterval, enabled: maxSamples > 0 }
}

class RunClock {
  constructor({
    id, nodes, maxSamples, maxSampleBytes = DEFAULT_MAX_SAMPLE_BYTES, clockSyncInterval, send, warn,
    mono = () => process.hrtime.bigint(),
    schedule = (fn, ms) => setTimeout(fn, ms),
    cancel = (timer) => clearTimeout(timer),
  }) {
    this.id = id
    this.nodes = nodes
    this.maxSamples = maxSamples
    this.maxSampleBytes = maxSamples > 0 ? maxSampleBytes : 0
    this.clockSyncInterval = clockSyncInterval
    this.enabled = maxSamples > 0
    this._send = send
    this._warn = warn
    this._mono = mono
    this._schedule = schedule
    this._cancel = cancel

    this.role = null
    this.run = null
    this.leader = null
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
    this._probeDelayMs = clockSyncInterval
    this._burstRemaining = 0
    this._samples = []
    this._sampleBytes = 0
  }

  _requireEnabled() {
    if (!this.enabled) {
      throw illegal('clock and sampling are disabled')
    }
  }

  reset() {
    if (this._probeTimer !== null) {
      this._cancel(this._probeTimer)
      this._probeTimer = null
    }
    this.role = null
    this.run = null
    this.leader = null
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
    this._samples = []
    this._sampleBytes = 0
  }

  onStatus(status) {
    if (!this.enabled) { return { readyRun: null, shouldProbe: false } }
    if (status.run === null) {
      this.reset()
      return { readyRun: null, shouldProbe: false }
    }
    if (status.state === LEADER) {
      if (this.role === LEADER && this.run === status.run) {
        return { readyRun: null, shouldProbe: false }
      }
      const sameRun = this.run === status.run
      const wasReady = sameRun && (this.role === LEADER || this._synced)
      const carry = wasReady ? (this.now(true) ?? this._lastNow) : 0n
      this.reset()
      this.role = LEADER
      this.run = status.run
      this.leader = this.id
      const mono = this._mono()
      this._runOrigin = mono - carry
      this._lastNow = carry
      this._lastMono = mono
      return { readyRun: wasReady ? null : status.run, shouldProbe: false }
    }
    if (status.state === FOLLOWER && status.leader !== null) {
      if (this.role === FOLLOWER && this.run === status.run && this.leader === status.leader) {
        return { readyRun: null, shouldProbe: false }
      }
      if (this.run === status.run && (this.role === LEADER || this._synced)) {
        const carry = this.now(true) ?? this._lastNow
        if (this._probeTimer !== null) {
          this._cancel(this._probeTimer)
          this._probeTimer = null
        }
        this.role = FOLLOWER
        this.leader = status.leader
        const mono = this._mono()
        this._baseMono = mono
        this._baseRun = carry
        this._lastNow = carry
        this._lastMono = mono
        this._ratePpb = this._skewPpb
        this._synced = true
        this._window = []
        this._pending.clear()
        this._skewRef = null
        this._lastSkewUpdateT = null
        this._probeDelayMs = this.clockSyncInterval
        this._burstRemaining = BURST_COUNT
        this._samples = []
        this._sampleBytes = 0
        return { readyRun: null, shouldProbe: true }
      }
      this.reset()
      this.role = FOLLOWER
      this.run = status.run
      this.leader = status.leader
      this._burstRemaining = BURST_COUNT
      return { readyRun: null, shouldProbe: true }
    }
    if (this.run === status.run && (this.role === LEADER || this._synced)) {
      const carry = this.now(true) ?? this._lastNow
      if (this._probeTimer !== null) {
        this._cancel(this._probeTimer)
        this._probeTimer = null
      }
      this.role = FOLLOWER
      this.leader = null
      const mono = this._mono()
      this._baseMono = mono
      this._baseRun = carry
      this._lastNow = carry
      this._lastMono = mono
      this._ratePpb = this._skewPpb
      this._synced = true
      this._window = []
      this._pending.clear()
      this._samples = []
      this._sampleBytes = 0
      return { readyRun: null, shouldProbe: false }
    }
    this.reset()
    return { readyRun: null, shouldProbe: false }
  }

  startProbe() {
    this._probe()
  }

  _evalFollower(mono) {
    const elapsed = mono > this._baseMono ? mono - this._baseMono : 0n
    const value = this._baseRun + (elapsed * (SCALE + this._ratePpb)) / SCALE
    return value < 0n ? 0n : value
  }

  _evalChecked(mono) {
    if (this._lastMono === null) {
      throw monsterIllegal('RunClock monotonic anchor is missing')
    }
    if (mono < this._lastMono) {
      throw monsterIllegal('RunClock monotonic clock regressed')
    }
    const dt = mono - this._lastMono
    if (this.role === LEADER) {
      if (this._runOrigin === null) {
        throw monsterIllegal('RunClock origin is missing')
      }
      const computed = mono - this._runOrigin
      if (computed < 0n || computed < this._lastNow || computed - this._lastNow !== dt) {
        throw monsterIllegal('RunClock monotonic state corrupted')
      }
      return computed
    }
    if (this.role === FOLLOWER && this._synced) {
      if (mono < this._baseMono || this._ratePpb < -MAX_SLEW_PPB || this._ratePpb > MAX_SLEW_PPB) {
        throw monsterIllegal('RunClock follower servo state corrupted')
      }
      const computed = this._evalFollower(mono)
      const maxAdvance = (dt * (SCALE + MAX_SLEW_PPB)) / SCALE + 1n
      if (computed < this._lastNow || computed - this._lastNow > maxAdvance) {
        throw monsterIllegal('RunClock monotonic state corrupted')
      }
      return computed
    }
    throw monsterIllegal('RunClock is not synchronized')
  }

  now(isOpen = true) {
    this._requireEnabled()
    if (!isOpen || this.run === null) { return null }
    if (this.role === LEADER || (this.role === FOLLOWER && this._synced)) {
      const mono = this._mono()
      const value = this._evalChecked(mono)
      this._lastNow = value
      this._lastMono = mono
      return value
    }
    return null
  }

  _sendPeer(to, message) {
    if (!this.run) { return }
    const payload = wirePeer.encodeGatePeer({
      to,
      message: {
        from: this.id,
        run: this.run,
        ...message,
      },
    })
    this._send(to, wire.framePayload(payload, wire.checksum(payload)))
  }

  _probe() {
    if (!this.enabled || this.role !== FOLLOWER || this.run === null || this.leader === null) {
      return
    }
    if (this._probeTimer !== null) {
      this._cancel(this._probeTimer)
      this._probeTimer = null
    }
    const t1 = this._mono()
    if (this._pending.size >= MAX_PENDING_PROBES) {
      this._pending.delete(this._pending.values().next().value)
    }
    this._pending.add(t1)
    this._sendPeer(this.leader, { type: 'clock_req', t1 })

    let delay = this.clockSyncInterval
    if (this._burstRemaining > 1) {
      this._burstRemaining -= 1
      delay = Math.min(BURST_INTERVAL_MS, this.clockSyncInterval)
    } else {
      this._burstRemaining = 0
    }
    this._probeDelayMs = delay
    this._probeTimer = this._schedule(() => {
      this._probeTimer = null
      this._probe()
    }, delay)
  }

  _onClockReq(msg) {
    const t2 = this.now(true)
    if (t2 === null || this.role !== LEADER || msg.run !== this.run) { return }
    if (typeof msg.t1 !== 'bigint') {
      this._warn(rpcIllegal('clock_req t1 is illegal'))
      return
    }
    const t3 = this.now(true)
    if (t3 === null) { return }
    this._sendPeer(msg.from, { type: 'clock_res', t1: msg.t1, t2, t3 })
  }

  _onClockRes(msg) {
    const t4 = this._mono()
    if (this.role !== FOLLOWER || msg.run !== this.run || msg.from !== this.leader) { return null }
    if (typeof msg.t1 !== 'bigint' || typeof msg.t2 !== 'bigint' || typeof msg.t3 !== 'bigint') {
      this._warn(rpcIllegal('clock_res timestamps are illegal'))
      return null
    }
    if (!this._pending.delete(msg.t1)) { return null }
    if (t4 < msg.t1 || msg.t3 < msg.t2) { return null }

    const rtt = (t4 - msg.t1) - (msg.t3 - msg.t2)
    if (rtt < 0n) { return null }
    const offset = ((msg.t2 - msg.t1) + (msg.t3 - t4)) / 2n

    this._window.push({ t: t4, offset, rtt })
    if (this._window.length > WINDOW_SIZE) { this._window.shift() }

    let best = this._window[0]
    for (let i = 1; i < this._window.length; i += 1) {
      if (this._window[i].rtt <= best.rtt) { best = this._window[i] }
    }

    this._updateSkew(best)

    const rawTarget = best.t + best.offset + ((t4 - best.t) * (SCALE + this._skewPpb)) / SCALE
    const target = rawTarget < 0n ? 0n : rawTarget

    if (!this._synced) {
      this._baseMono = t4
      this._baseRun = target
      this._lastNow = target
      this._lastMono = t4
      this._ratePpb = this._skewPpb
      this._synced = true
      return this.run
    }

    const anchorRun = this._evalChecked(t4)
    this._baseMono = t4
    this._lastMono = t4
    const phaseErr = target - anchorRun

    if (phaseErr > HARD_STEP_NS) {
      this._baseRun = target
      this._lastNow = target
      this._ratePpb = this._skewPpb
      return null
    }

    this._baseRun = anchorRun
    this._lastNow = anchorRun
    const tauNs = BigInt(this._probeDelayMs || this.clockSyncInterval) * 1_000_000n
    const slewTau = tauNs > MIN_SLEW_TAU_NS ? tauNs : MIN_SLEW_TAU_NS
    const slewPpb = clamp((phaseErr * SCALE) / slewTau, -MAX_SLEW_PPB, MAX_SLEW_PPB)
    this._ratePpb = clamp(this._skewPpb + slewPpb, -MAX_SLEW_PPB, MAX_SLEW_PPB)
    return null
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

  _pushSample(from, timestamp, data) {
    if (data.length > this.maxSampleBytes) {
      this._warn(new Err.ErrorWithCode('sample exceeds maximum sample bytes; dropped sample'))
      return
    }
    let dropped = false
    while (this._samples.length >= this.maxSamples ||
      (this._samples.length > 0 && this._sampleBytes + data.length > this.maxSampleBytes)) {
      const oldest = this._samples.shift()
      this._sampleBytes -= oldest[2].length
      dropped = true
    }
    if (dropped) {
      this._warn(new Err.ErrorWithCode('sample queue full; dropped oldest sample'))
    }
    this._samples.push([from, timestamp, data])
    this._sampleBytes += data.length
  }

  _onSample(msg) {
    if (this.role !== LEADER || this.run === null || msg.run !== this.run) { return }
    if (typeof msg.timestamp !== 'bigint' || !Buffer.isBuffer(msg.data)) {
      this._warn(rpcIllegal('sample payload is illegal'))
      return
    }
    this._pushSample(msg.from, msg.timestamp, msg.data)
  }

  onReceive(payload) {
    if (!this.enabled) { return null }
    let decoded
    try {
      decoded = wirePeer.decodeGatePeer(payload)
    } catch (err) {
      this._warn(Err.wrapError(err, null, 'cluster frame: '))
      return null
    }
    const { to, message } = decoded
    if (to !== this.id || !this.nodes.includes(message.from) || message.from === this.id) {
      this._warn(rpcIllegal('gate peer frame has invalid routing'))
      return null
    }
    if (message.run !== this.run) { return null }
    if (message.type === 'clock_req') { this._onClockReq(message) }
    else if (message.type === 'clock_res') { return this._onClockRes(message) }
    else if (message.type === 'sample') { this._onSample(message) }
    return null
  }

  sample(data, isOpen = true) {
    this._requireEnabled()
    if (!Buffer.isBuffer(data)) {
      throw illegal('sample must be buffer')
    }
    const timestamp = this.now(isOpen)
    if (timestamp === null) { return null }
    if (this.role === LEADER) {
      this._pushSample(this.id, timestamp, data)
      return timestamp
    }
    if (this.role === FOLLOWER && this.leader !== null) {
      this._sendPeer(this.leader, { type: 'sample', timestamp, data })
      return timestamp
    }
    return null
  }

  samples(isOpen = true) {
    this._requireEnabled()
    if (!isOpen || this.role !== LEADER || this.run === null) { return null }
    const entries = this._samples
    this._samples = []
    this._sampleBytes = 0
    entries.sort((a, b) => (a[1] < b[1] ? -1 : a[1] > b[1] ? 1 : 0))
    return [this.run, entries]
  }
}

export {
  RunClock,
  normalizeClockOptions,
  DEFAULT_MAX_SAMPLES,
  DEFAULT_MAX_SAMPLE_BYTES,
  DEFAULT_CLOCK_SYNC_INTERVAL,
}
