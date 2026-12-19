import * as Err from '../error.js'
import * as util from '../util.js'
import * as utilm from '../utilm.js'

const PHASE_REQUEST = 'request'
const PHASE_STATUS = 'status'
const PHASE_DB1 = 'db1'
const PHASE_RAM = 'ram'
const PHASE_INSTALL = 'install'
const PHASE_CONFIRM = 'confirm'

class RepairTarget {
  constructor(engine) {
    this.engine = engine
    this.active = null
    this.completed = null
  }

  isDonorLive() {
    if (this.active === null) { return false }
    return (this.engine.now - this.active.lastContact) < this.engine.opts.electionTimeout
  }

  start(leader, message) {
    if (this.active !== null) {
      if (this.active.leader === leader && this.active.run === message.run) {
        this.active.lastContact = this.engine.now
        return
      }
      if (this.active.phase === PHASE_INSTALL || this.active.phase === PHASE_CONFIRM) { return }
      this.close()
    }
    const engine = this.engine
    if (this.completed?.leader === leader && this.completed.run === message.run) {
      engine.send(leader, {
        type: 'repair_installed',
        seq: this.completed.seq,
        repairNonce: this.completed.repairNonce,
      })
      return
    }
    const attempt = {
      leader, run: message.run, seq: null, phase: PHASE_REQUEST,
      repairNonce: engine.random.nonce(),
      deadline: engine.now + engine.repairOptions.repairTimeout,
      lastContact: engine.now,
      requests: new Set(), retry: null, timer: null,
      db1: [], page: 1, offset: 0, cid: null, stage: null,
    }
    this.active = attempt
    engine.repairNeeded = true
    engine.executor.cancel(engine.electionTimer)
    attempt.timer = engine.executor.after(engine.repairOptions.repairTimeout, () => {
      if (this.active !== attempt) { return }
      engine.send(leader, { type: 'repair_cancel', seq: attempt.seq, repairNonce: attempt.repairNonce })
      this.close()
      engine.fatal(new Err.ErrorWithCode('repair timeout', Err.REPAIR_TIMEOUT))
    })
    this.request({ type: 'repair_request', repairNonce: attempt.repairNonce }, reply => {
      if (reply.seq !== undefined && reply.seq !== null &&
          (typeof reply.seq !== 'bigint' || reply.seq < 0n)) {
        throw new Err.ErrorWithCode('repair request reply is illegal', Err.RPC_ILLEGAL)
      }
      attempt.seq = reply.seq ?? null
      attempt.phase = PHASE_STATUS
      this.status()
    })
  }

  request(message, complete) {
    const attempt = this.active
    if (!attempt) { return }
    const engine = this.engine
    const rpcBudget = Math.min(
      Math.max(engine.opts.appendTimeout, engine.rpcTimeout),
      Math.max(1, attempt.deadline - engine.now),
    )
    const cid = engine.request(attempt.leader, message,
      rpcBudget,
      (err, reply) => {
        attempt.requests.delete(cid)
        if (this.active !== attempt) { return }
        if (err) {
          attempt.retry = engine.executor.after(engine.retryms, () => this.request(message, complete))
          return
        }
        attempt.lastContact = engine.now
        try {
          complete(reply)
        } catch (error) {
          if (error?.code === Err.RPC_ILLEGAL) {
            engine.warn(error)
            attempt.retry = engine.executor.after(engine.retryms, () => this.request(message, complete))
            return
          }
          throw error
        }
      })
    attempt.requests.add(cid)
  }

  status() {
    const attempt = this.active
    if (!attempt) { return }
    this.request({ type: 'repair_status', seq: attempt.seq, repairNonce: attempt.repairNonce }, reply => {
      if (!reply.ready) {
        attempt.retry = this.engine.executor.after(this.engine.retryms, () => this.status())
        return
      }
      if (typeof reply.seq !== 'bigint' || reply.seq < 0n ||
          (attempt.seq !== null && reply.seq !== attempt.seq) ||
          !Buffer.isBuffer(reply.checkpointDigest) ||
          reply.checkpointDigest.length !== util.CMD_CHK_BYTES ||
          !Buffer.isBuffer(reply.db1Hash) || reply.db1Hash.length !== util.CMD_CHK_BYTES ||
          !Number.isSafeInteger(reply.db1Pages) || reply.db1Pages < 1 ||
          !Number.isSafeInteger(reply.repairPages) || reply.repairPages < 1 ||
          !Number.isSafeInteger(reply.ramSize) || reply.ramSize < 0) {
        throw new Err.ErrorWithCode('repair inventory is illegal', Err.RPC_ILLEGAL)
      }
      Object.assign(attempt, { seq: reply.seq, checkpointDigest: reply.checkpointDigest, db1Hash: reply.db1Hash,
        db1Pages: reply.db1Pages, ramSize: reply.ramSize,
        repairPages: Math.min(this.engine.repairOptions.repairPages, reply.repairPages), phase: PHASE_DB1 })
      this.readDb1()
    })
  }

  readDb1() {
    const attempt = this.active
    const start = attempt.page
    const count = Math.min(attempt.repairPages, attempt.db1Pages - start + 1)
    this.request({ type: 'repair_read', seq: attempt.seq, source: 'db1', start, count, repairNonce: attempt.repairNonce }, reply => {
      if (reply.seq !== attempt.seq || reply.start !== start || !Array.isArray(reply.pages) ||
          reply.pages.length !== count || !reply.pages.every(Buffer.isBuffer)) {
        throw new Err.ErrorWithCode('DB1 repair group is illegal', Err.RPC_ILLEGAL)
      }
      attempt.db1.push(...reply.pages)
      attempt.page += count
      if (attempt.page <= attempt.db1Pages) { this.readDb1(); return }
      attempt.phase = PHASE_RAM
      this.readRam()
    })
  }

  readRam() {
    const attempt = this.active
    if (attempt.offset === attempt.ramSize) {
      if (attempt.ramSize > 0) { this.install(); return }
      const cid = this.engine.nextLocalCid()
      attempt.stage = { cid, start: 0, count: 0 }
      this.engine.output('apply', { type: 'repair_ram_stage', cid,
        run: attempt.run, seq: attempt.seq, checkpointDigest: attempt.checkpointDigest, size: 0, offset: 0, data: Buffer.alloc(0) })
      return
    }
    const start = attempt.offset
    const count = Math.min(attempt.repairPages * 4096, attempt.ramSize - start)
    this.request({ type: 'repair_read', seq: attempt.seq, source: 'ram', start, count, repairNonce: attempt.repairNonce }, reply => {
      if (reply.seq !== attempt.seq || reply.start !== start || !Buffer.isBuffer(reply.data) || reply.data.length !== count) {
        throw new Err.ErrorWithCode('RAM repair group is illegal', Err.RPC_ILLEGAL)
      }
      const cid = this.engine.nextLocalCid()
      attempt.stage = { cid, start, count }
      this.engine.output('apply', { type: 'repair_ram_stage', cid,
        run: attempt.run, seq: attempt.seq, checkpointDigest: attempt.checkpointDigest, size: attempt.ramSize, offset: start, data: reply.data })
    })
  }

  onRamStaged(reply) {
    const attempt = this.active
    if (!attempt || attempt.stage?.cid !== reply.cid) { return }
    if (reply.type === 'err') {
      throw Err.wrapError(reply)
    }
    const { start, count } = attempt.stage
    if (reply.run !== attempt.run || reply.seq !== attempt.seq || reply.offset !== start) {
      throw new Err.ErrorWithCode('RAM staging completion differs', Err.MONSTER_ILLEGAL)
    }
    attempt.stage = null
    attempt.offset += count
    if (attempt.offset === attempt.ramSize) { this.install() }
    else { this.readRam() }
  }

  install() {
    const attempt = this.active
    attempt.phase = PHASE_INSTALL
    attempt.cid = this.engine.nextLocalCid()
    this.engine.output('gate', {
      type: 'repair_install', cid: attempt.cid, run: attempt.run, seq: attempt.seq,
      db1Hash: attempt.db1Hash,
      checkpointDigest: attempt.checkpointDigest,
    })
  }

  acceptInstall(message) {
    const attempt = this.active
    if (!attempt || attempt.phase !== PHASE_INSTALL || attempt.cid !== message.cid ||
        attempt.run !== message.run || attempt.seq !== message.seq || this.engine.now >= attempt.deadline) {
      throw new Err.ErrorWithCode('repair installation is no longer active', Err.MONSTER_ILLEGAL)
    }
    return attempt
  }

  onInstalled(reply) {
    const attempt = this.acceptInstall(reply)
    const moduleHash = reply.moduleHash instanceof Uint8Array ? util.asBuffer(reply.moduleHash) : null
    const ramHash = reply.ramHash instanceof Uint8Array ? util.asBuffer(reply.ramHash) : null
    const expectedModule = util.asBuffer(this.engine.wasmId.moduleHash)
    if (!moduleHash || !ramHash || !moduleHash.equals(expectedModule) ||
        !utilm.digestCheckpoint(reply.run, reply.seq, moduleHash, ramHash).equals(attempt.checkpointDigest)) {
      throw new Err.ErrorWithCode('installed RAM differs from repair checkpoint', Err.MONSTER_ILLEGAL)
    }
    this.engine.ramHash = ramHash
    attempt.phase = PHASE_CONFIRM
    this.request({ type: 'repair_installed', seq: attempt.seq, repairNonce: attempt.repairNonce }, () => {
      if (this.active !== attempt) { return }
      this.completed = { leader: attempt.leader, run: attempt.run, seq: attempt.seq, repairNonce: attempt.repairNonce }
      this.close()
      this.engine.repairNeeded = false
      this.engine.resetElection()
      this.engine.applyNextReady()
    })
  }

  close() {
    const attempt = this.active
    this.active = null
    if (!attempt) { return }
    const engine = this.engine
    engine.executor.cancel(attempt.timer)
    engine.executor.cancel(attempt.retry)
    for (const cid of attempt.requests) {
      const request = engine.requests.get(cid)
      if (request) { engine.executor.cancel(request.timer) }
      engine.requests.delete(cid)
    }
  }
}

export { RepairTarget }
