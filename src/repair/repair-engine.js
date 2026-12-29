import { pack } from 'msgpackr'
import { MonsterEngine } from '../monster.js'
import { LEADER } from '../raft.js'
import { RepairTarget } from './repair-target.js'
import * as Err from '../error.js'
import * as util from '../util.js'
import { digestCheckpoint } from '../utilm.js'
import * as utilr from './utilr.js'
import { errorFromWire } from '../wire.js'

const PHASE_QUEUED = 'queued'
const PHASE_VOTE = 'vote'
const PHASE_COPY = 'copy'
const MAX_REPAIR_RETIRED = 128
const MAX_RAM_READS = 4
const failure = (message, code = Err.REPAIR_FAILED) => new Err.ErrorWithCode(message, code)

class RepairEngine extends MonsterEngine {
  constructor(proc, opts = {}) {
    super(proc, opts)
    this.repairOptions = utilr.normalizeRepairOptions(opts)
    this.repairTarget = new RepairTarget(this)
    this.repair = null
    this.repairReport = null
    this.repairCompleted = new Map()
    this.repairRetired = new Map()
    this.ramReads = new Map()
    this.ramPin = null
    this.captureDb1 = null
  }

  requireRepair(from, message) {
    this.repairTarget.start(from, message)
  }

  reloadInstalled(run, seq) {
    this.log = this.store.log
    this.run = run
    this.term = this.log.elec.term
    this.votedFor = this.log.elec.votedFor
    this.appliedSeq = this.commitSeq = seq
    this.commitTerm = this.log.termAt(seq) ?? 0n
    this.pendingApply = this.pendingCommand = null
    this.repairState = Err.REPAIR_NONE
    this.ready = true
    this.runActive = true
  }

  stop() {
    this.repairReport = null
    this.repairTarget.close()
    this.proc._repair1.close()
    this.ramReads.clear()
    this.repairRetired.clear()
    super.stop()
  }

  leaderChanged() {
    super.leaderChanged()
    if (this.repair && this.state !== LEADER) this.endRepair(false)
  }

  nextCommand() {
    if (this.repair && this.repair.phase !== PHASE_COPY) return null
    return super.nextCommand()
  }

  pumpLeader() {
    if (this.stopped || this.state !== LEADER || this.fatalError || !this.ready || this.repairNeeded) return
    const repair = this.repair
    if (
      repair &&
      this.repairState === Err.REPAIR_NONE &&
      repair.phase !== PHASE_COPY &&
      !this.leaderCommand &&
      !this.pendingCommand &&
      !this.pendingApply
    ) {
      if (
        repair.phase === PHASE_QUEUED &&
        this.commitTerm === this.term &&
        this.appliedSeq === this.commitSeq &&
        this.seq === this.commitSeq
      ) {
        repair.phase = PHASE_VOTE
        repair.seq = this.appendEntry(
          pack({ type: 'repair_begin', target: repair.target, repairNonce: repair.repairNonce }),
          (err) => {
            if (this.repair !== repair) return
            if (err) this.fatal(err)
            else this.applyNextReady()
          }
        )
      }
      return
    }
    super.pumpLeader()
  }

  applyBlocked() {
    return this.ramPin !== null
  }

  applyControl(record, seq, hash, entry) {
    if (entry.type !== 'repair_begin') {
      if (entry.type === 'cmd') this.repairReport = null
      return false
    }
    util.validate(utilr.repairBeginSchema, entry, 'repair marker', Err.MONSTER_CORRUPT)
    if (seq === 0n) {
      throw failure('repair boundary precedes run', Err.MONSTER_CORRUPT)
    }
    if (this.pendingCommand !== null) {
      throw failure('repair boundary while a CMD is pending', Err.MONSTER_CORRUPT)
    }
    this.advanceApplied(seq, hash)
    this.repairReport = {
      seq,
      checkpointDigest: digestCheckpoint(this.run, seq, this.wasmId.moduleHash, this.ramHash)
    }
    if (this.state === LEADER) {
      const repair = this.repair
      if (
        !repair ||
        repair.seq !== seq ||
        repair.target !== entry.target ||
        repair.repairNonce !== entry.repairNonce
      ) {
        // Committed repair_begin inherited from a previous leader's term: treat as a no-op.
        this.executor.enqueue(() => this.applyNextReady())
        return true
      }
      this.captureDb1 = { run: this.run, seq }
      const cid = this.nextLocalCid()
      this.ramPin = { cid, seq }
      this.output('apply', { type: 'repair_ram_pin', cid, run: this.run, seq, tickCount: this.tickCount })
    } else if (this.leader !== null) {
      this.reportToLeader(this.repairReport)
      this.executor.enqueue(() => this.applyNextReady())
    }
    return true
  }

  reportToLeader(report) {
    const { leader, run, term } = this
    const current = () => this.repairReport === report && this.leader === leader &&
      this.run === run && this.term === term
    const send = () => {
      if (!current()) return
      this.request(leader, { type: 'repair_report', ...report }, this.rpcTimeout, (error) => {
        if (!error || !current()) return
        if (error.code === Err.RPC_TIMEOUT || error.code === Err.SEND_ERROR) {
          this.executor.after(this.retryms, send)
        } else {
          this.warn(error)
          this.repairReport = null
        }
      })
    }
    send()
  }

  afterCommit() {
    if (!this.captureDb1) return
    const { run, seq } = this.captureDb1
    this.captureDb1 = null
    this.proc._repair1.pin(run, seq)
  }

  receiveRepairRamPinResult(reply) {
    const pending = this.ramPin
    if (!pending || pending.cid !== reply.cid) return
    this.ramPin = null
    if (reply.type === 'err') {
      this.fatal(errorFromWire(reply))
      return
    }
    const repair = this.repair
    if (!repair || repair.seq !== pending.seq) return
    util.validate(util.schemas.hash, reply.ramHash, 'repair RAM hash')
    util.validate(util.schemas.hash, reply.moduleHash, 'repair module hash')
    if (
      typeof reply.run !== 'string' ||
      typeof reply.seq !== 'bigint' ||
      !Number.isSafeInteger(reply.size) ||
      reply.size < 0
    ) {
      throw failure('repair RAM pin result is illegal', Err.RPC_ILLEGAL)
    }
    if (reply.run !== this.run || reply.seq !== repair.seq) {
      throw failure('repair RAM pin result differs', Err.MONSTER_ILLEGAL)
    }
    repair.image = {
      checkpointDigest: digestCheckpoint(this.run, repair.seq, reply.moduleHash, reply.ramHash),
      ramSize: reply.size
    }
    repair.reports.set(this.id, repair.image.checkpointDigest)
    this.chooseImage()
    this.applyNextReady()
  }

  chooseImage() {
    const repair = this.repair
    if (!repair || repair.phase !== PHASE_VOTE || !repair.image) return
    let agreeing = 0
    let reported = 0
    for (const [id, report] of repair.reports) {
      if (id === repair.target) continue
      reported++
      if (report.equals(repair.image.checkpointDigest)) agreeing++
    }
    if (agreeing >= this.quorum) {
      repair.phase = PHASE_COPY
      this.pumpLeader()
    } else if (agreeing + this.nodes.length - 1 - reported < this.quorum) {
      this.fatal(failure('repair image cannot obtain quorum', Err.REPAIR_NO_QUORUM))
    }
  }

  admitRepair(from, msg) {
    if (this.state !== LEADER || !this.ready || !this.runActive)
      throw failure('repair donor is unavailable', Err.NOT_LEADER)
    if (this.repairRetired.get(from)?.has(msg.repairNonce)) throw failure('repair startup is retired')
    if (this.repair) {
      if (this.repair.target !== from || this.repair.repairNonce !== msg.repairNonce)
        throw failure('another repair is active', Err.REPAIR_BUSY)
      return this.repair
    }
    const repair = {
      target: from,
      repairNonce: msg.repairNonce,
      phase: PHASE_QUEUED,
      seq: null,
      image: null,
      reports: new Map(),
      timer: null
    }
    this.repair = repair
    this.admitted.delete(from)
    const state = this.replication.get(from)
    if (state) {
      this.executor.cancel(state.retryTimer)
      state.retryTimer = null
      for (const cid of [state.cid, ...state.heartbeatCids]) {
        const waiting = this.requests.get(cid)
        if (waiting) this.executor.cancel(waiting.timer)
        this.requests.delete(cid)
      }
      state.cid = null
      state.heartbeatCids.clear()
      state.cancelled = false
      state.matchIndex = -1n
      state.nextIndex = this.seq + 1n
    }
    repair.timer = this.executor.after(this.repairOptions.repairTimeout, () => {
      if (this.repair !== repair) return
      const fatal = repair.seq !== null && repair.phase !== PHASE_COPY
      this.endRepair(false)
      const error = failure('repair deadline expired', Err.REPAIR_TIMEOUT)
      if (fatal) this.fatal(error)
      else {
        this.warn(error)
        this.pumpLeader()
      }
    })
    this.pumpLeader()
    return repair
  }

  requireDonor(from, msg) {
    const repair = this.repair
    if (
      this.state !== LEADER ||
      !repair ||
      repair.target !== from ||
      repair.repairNonce !== msg.repairNonce ||
      (msg.seq !== undefined && msg.seq !== null && msg.seq !== repair.seq)
    ) {
      throw failure('repair attempt is unavailable')
    }
    return repair
  }

  status(repair) {
    const base = { run: this.run, seq: repair.seq, ready: repair.phase === PHASE_COPY }
    if (!base.ready) return base
    const db1 = this.proc._repair1.info()
    return {
      ...base,
      ...repair.image,
      db1Pages: db1.pageCount,
      db1Hash: db1.digest,
      repairPages: this.repairOptions.repairPages
    }
  }

  endRepair(installed) {
    const repair = this.repair
    this.repair = null
    if (!repair) return
    let retired = this.repairRetired.get(repair.target)
    if (!retired) {
      retired = new Set()
      this.repairRetired.set(repair.target, retired)
    }
    if (!retired.has(repair.repairNonce)) {
      while (retired.size >= MAX_REPAIR_RETIRED) {
        retired.delete(retired.values().next().value)
      }
      retired.add(repair.repairNonce)
    }
    this.executor.cancel(repair.timer)
    if (repair.seq !== null) {
      this.proc._repair1.release(this.run, repair.seq)
      this.output('apply', {
        type: 'repair_ram_release',
        cid: this.nextLocalCid(),
        run: this.run,
        seq: repair.seq,
        tickCount: this.tickCount
      })
    }
    if (installed) {
      this.repairCompleted.set(repair.target, { nonce: repair.repairNonce, seq: repair.seq })
      this.admitted.add(repair.target)
      const state = this.replication.get(repair.target)
      if (state) {
        const waiting = this.requests.get(state.cid)
        if (waiting) this.executor.cancel(waiting.timer)
        this.requests.delete(state.cid)
        this.executor.cancel(state.retryTimer)
        state.cid = state.retryTimer = null
        state.cancelled = false
        state.matchIndex = repair.seq
        state.nextIndex = repair.seq + 1n
        this.executor.enqueue(() => this.replicate(state))
      }
    }
    this.ramReads.clear()
  }

  receiveRepairRamReadResult(reply) {
    const read = this.ramReads.get(reply.cid)
    if (!read) return
    this.ramReads.delete(reply.cid)
    if (reply.type === 'err') {
      this.rpcError(read.from, read.cid, errorFromWire(reply))
      return
    }
    if (
      reply.run !== this.run ||
      reply.seq !== read.seq ||
      reply.offset !== read.start ||
      !Buffer.isBuffer(reply.data) ||
      reply.data.length !== read.count
    ) {
      throw failure('RAM read completion differs', Err.MONSTER_ILLEGAL)
    }
    this.send(read.from, {
      type: 'ack',
      term: this.term,
      cid: read.cid,
      run: this.run,
      seq: read.seq,
      start: read.start,
      data: reply.data
    })
  }

  receiveRepairRamReleaseResult(reply) {
    if (reply.type === 'err') this.fatal(errorFromWire(reply))
  }

  receiveControl(from, msg) {
    const schema = utilr.clusterRequests[msg.type]
    if (!schema) return false
    try {
      util.validate(schema, msg, msg.type)
      if (msg.type === 'repair_report') {
        const repair = this.repair
        if (
          this.state !== LEADER ||
          !repair || repair.seq !== msg.seq ||
          from === repair.target
        ) {
          throw failure('repair report belongs to an inactive attempt')
        }
        if (!repair.reports.has(from)) {
          repair.reports.set(from, util.asBuffer(msg.checkpointDigest))
          this.chooseImage()
        }
        this.send(from, { type: 'ack', cid: msg.cid, term: this.term })
        return true
      }
      let result
      if (msg.type === 'repair_request') result = this.status(this.admitRepair(from, msg))
      else if (
        msg.type === 'repair_installed' &&
        this.repairCompleted.get(from)?.nonce === msg.repairNonce &&
        this.repairCompleted.get(from)?.seq === msg.seq
      )
        result = { seq: msg.seq }
      else {
        const repair = this.requireDonor(from, msg)
        if (msg.type === 'repair_status') result = this.status(repair)
        else if (msg.type === 'repair_installed') {
          if (repair.phase !== PHASE_COPY) throw failure('repair image has not obtained quorum')
          this.endRepair(true)
          result = { seq: msg.seq }
        } else if (msg.type === 'repair_cancel') {
          const fatal = repair.seq !== null && repair.phase !== PHASE_COPY
          this.endRepair(false)
          if (fatal) this.fatal(failure('repair cancelled before quorum', Err.REPAIR_TIMEOUT))
          return true
        } else if (msg.type === 'repair_read') {
          if (repair.phase !== PHASE_COPY) throw failure('repair image is not ready')
          if (msg.source === 'db1') {
            if (msg.count > this.repairOptions.repairPages)
              throw failure('DB1 repair group is too large', Err.RPC_ILLEGAL)
            result = { ...this.proc._repair1.read(msg.start, msg.count), seq: msg.seq }
          } else {
            if (msg.count > this.repairOptions.repairPages * 4096)
              throw failure('RAM repair group is too large', Err.RPC_ILLEGAL)
            if (this.ramReads.size >= MAX_RAM_READS) {
              throw failure('too many concurrent RAM reads', Err.REPAIR_BUSY)
            }
            const cid = this.nextLocalCid()
            this.ramReads.set(cid, { from, cid: msg.cid, seq: msg.seq, start: msg.start, count: msg.count })
            this.output('apply', {
              type: 'repair_ram_read',
              cid,
              run: this.run,
              seq: msg.seq,
              offset: msg.start,
              length: msg.count,
              tickCount: this.tickCount
            })
            return true
          }
        }
      }
      this.send(from, { type: 'ack', cid: msg.cid, term: this.term, ...result })
    } catch (err) {
      if (![Err.RPC_ILLEGAL, Err.NOT_LEADER, Err.REPAIR_BUSY, Err.REPAIR_FAILED].includes(err.code)) {
        throw err
      }
      if (util.isCid(msg.cid)) this.rpcError(from, msg.cid, err)
      this.warn(err)
    }
    return true
  }
}

export { RepairEngine }
