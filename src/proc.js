import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import { isCid } from './util.js'
import * as utilm from './utilm.js'
import { ProtocolStore } from './storage.js'
import { Executor } from './executor.js'
import { ProcStartup } from './startup.js'
import * as wire from './wire.js'
import * as wirePeer from './wire-peer.js'
import { RepairDb1 } from './repair/repair-db1.js'

class MonsterProc extends EventEmitter {
  constructor(role, id, nodes, localSend, opts={}) {
    super()
    opts = typeof opts === 'function' ? opts() : opts
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (!Array.isArray(nodes) || !nodes.every((node) =>
      typeof node === 'string' && node.length > 0)) {
      throw new Err.ErrorWithCode('nodes must be non-empty string array', Err.ARGUMENT_ILLEGAL)
    }
    if (!nodes.includes(id) || new Set(nodes).size < 3) {
      throw new Err.ErrorWithCode('nodes must contain at least 3 ids including its id', Err.ARGUMENT_ILLEGAL)
    }
    if (nodes.some((node) => ['procA', 'procB', 'apply', 'gate'].includes(node))) {
      throw new Err.ErrorWithCode('node ids must not name local destinations', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof localSend !== 'function') {
      throw new Err.ErrorWithCode('localSend must be a function', Err.ARGUMENT_ILLEGAL)
    }
    this.localTimeout = opts.localTimeout ?? 1_000
    if (!Number.isSafeInteger(this.localTimeout) || this.localTimeout < 1) {
      throw new Err.ErrorWithCode('localTimeout must be a positive safe integer', Err.ARGUMENT_ILLEGAL)
    }
    this.role = role
    this.id = id
    this.nodes = [...new Set(nodes)].sort()
    this.tickCount = 0n
    this.store = new ProtocolStore()
    this.executor = new Executor()
    this.engine = null
    this.random = null
    this._localSend = localSend
    this._startup = new ProcStartup(this, opts)
    this._maxTimeStep = Math.max(10 * this._startup.opts.electionTimeout, 2 * this.localTimeout)
    this._mono = opts._mono ?? (() => process.hrtime.bigint())
    this._monoOrigin = null
    this._lastMonoNs = null
    this._monoTolNs = BigInt(Math.max(100, this.localTimeout)) * 1_000_000n
    this._outputs = null
    this._localEvents = null
    this._watchdog = null
    this._stopped = false
    this._fenced = false
    this._closeError = null
    this._fatalError = null
    this._repair1 = new RepairDb1(this)
  }

  get isOpen() { return this._startup === null && !this._stopped }
  get log() { return this.store.log }
  get db() { return this.store.db }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try {
        listener.call(this, value)
      } catch (err) {
        if (type === 'error') { continue }
        if (this._stopped) { this._emitSafe('error', Err.wrapError(err)) }
        else { this._fatal(err) }
      }
    }
  }

  _fatal(err) {
    if (this._stopped) { return }
    err = Err.wrapError(err)
    this._fatalError = err
    try { this._close(err) } catch { }
  }

  _send(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch((err) => {
        this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Proc send '))
      })
    } catch (err) {
      this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Proc send '))
    }
  }

  _sendBestEffort(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch(() => {})
    } catch {}
  }

  _ack(message, fields={}) {
    this._send({ type: 'ack', cid: message.cid, ...fields })
  }

  _armWatchdog() {
    clearTimeout(this._watchdog)
    this._watchdog = setTimeout(() => {
      this._watchdog = null
      this._fatal(new Err.ErrorWithCode('Gate communication timeout', Err.LOCAL_TIMEOUT))
    }, this.localTimeout)
  }

  queueLocalEvent(type, error) {
    if (this._localEvents === null) {
      throw new Err.ErrorWithCode('Proc local event is outside its input', Err.MONSTER_ILLEGAL)
    }
    this._localEvents.push({ type, error })
  }

  output(to, message) {
    if (this._outputs === null || !this.executor.running || !this.db?.isTransaction) {
      throw new Err.ErrorWithCode('Proc output is outside its input', Err.MONSTER_ILLEGAL)
    }
    const envelope = { to, message }
    const payload = to === 'gate' || to === 'apply' ? wire.encodePayload(envelope) : wirePeer.encodePeer(envelope)
    if (this.role === 'procA') {
      this._outputs.push(payload)
    } else {
      this._outputs.push(wire.checksum(payload))
    }
  }

  outputSample(to, message) {
    if (this._outputs === null || !this.executor.running || !this.db?.isTransaction) {
      throw new Err.ErrorWithCode('Proc output is outside its input', Err.MONSTER_ILLEGAL)
    }
    const payload = wirePeer.encodeGatePeer({ to, message })
    if (this.role === 'procA') {
      this._outputs.push(payload)
    } else {
      this._outputs.push(wire.checksum(payload))
    }
  }

  close() { this._close() }

  _close(error = null) {
    if (this._stopped) {
      if (this._closeError !== null) { throw this._closeError }
      return
    }
    this._stopped = true
    clearTimeout(this._watchdog)
    this._watchdog = null
    this._outputs = null
    this._localEvents = null
    const failures = []
    try { this._repair1.close() } catch (err) { failures.push(Err.wrapError(err)) }
    try {
      this.engine?.stop()
    } catch (err) {
      failures.push(Err.wrapError(err))
    }
    this.executor.clear()
    try {
      this.store.close()
    } catch (err) {
      failures.push(Err.wrapError(err))
    }
    this._closeError = failures[0] ?? null
    if (error !== null) { this._emitSafe('error', error) }
    for (const failure of failures) { this._emitSafe('error', failure) }
    if (this._closeError !== null) { throw this._closeError }
    this._emitSafe('close')
  }

  _input(message, parsed) {
    if (message.tickCount !== this.tickCount + 1n || !(message.timems >= this.executor.timems)) {
      throw new Err.ErrorWithCode('Proc input order is illegal', Err.MONSTER_ILLEGAL)
    }
    if (this.tickCount >= 1n && !(message.timems - this.executor.timems <= this._maxTimeStep)) {
      throw new Err.ErrorWithCode('Proc clock step exceeded bound', Err.MONSTER_ILLEGAL)
    }
    if (message.monoNs / 1_000_000n !== BigInt(message.timems)) {
      throw new Err.ErrorWithCode('Proc monotonic timestamp mismatch', Err.MONSTER_ILLEGAL)
    }
    if (this._lastMonoNs !== null && message.monoNs < this._lastMonoNs) {
      throw new Err.ErrorWithCode('Proc monotonic clock regressed', Err.MONSTER_ILLEGAL)
    }
    const localMono = this._mono()
    if (this._monoOrigin === null) {
      this._monoOrigin = localMono - message.monoNs
    } else {
      const localElapsed = localMono - this._monoOrigin
      const diff = localElapsed > message.monoNs ? localElapsed - message.monoNs : message.monoNs - localElapsed
      if (diff > this._monoTolNs) {
        throw new Err.ErrorWithCode('Gate monotonic clock diverged from Proc clock', Err.MONSTER_ILLEGAL)
      }
    }
    this._lastMonoNs = message.monoNs
    this.tickCount = message.tickCount
    this.engine.tickCount = message.tickCount
    this.engine.monoNs = message.monoNs
    this._outputs = []
    this._localEvents = []
    this.db.exec('BEGIN IMMEDIATE')
    let repairError = null
    this.executor.run(message.timems, () => {
      switch (message.type) {
        case 'start': this.engine.start(parsed.wasmId); break
        case 'cluster_message':
          if (parsed.warning) { this.engine.warn(parsed.warning) }
          else { this.engine.receive(parsed.clusterMessage.from, parsed.clusterMessage) }
          break
        case 'append': this.engine.submit(message.clientId, message.items); break
        case 'sample': this.engine.submitSample(message.data); break
        case 'drain': this.engine.drain(message.clientId); break
        case 'apply_result': this.engine.receiveApply(parsed.applyReply); break
        case 'repair_install_result': this.engine.repairTarget.onInstalled(parsed.repairReply); break
        case 'repair_ram_pin_result': this.engine.receiveRepairRamPinResult(parsed.repairReply); break
        case 'repair_ram_stage_result': this.engine.repairTarget.onRamStaged(parsed.repairReply); break
        case 'repair_ram_read_result': this.engine.receiveRepairRamReadResult(parsed.repairReply); break
        case 'repair_ram_release_result': this.engine.receiveRepairRamReleaseResult(parsed.repairReply); break
        case 'tick': break
      }
    }, () => {
      this.engine.change()
      const error = this.engine.fatalError
      if (error) {
        repairError = error
        this.output('gate', { type: 'fence', code: error.code })
      }
    })
    this.db.exec('COMMIT')
    this.engine.afterCommit?.()
    const outputs = this._outputs
    const localEvents = this._localEvents
    const tickCount = this.tickCount
    const fatalError = this.engine.fatalError
    this._outputs = null
    this._localEvents = null
    if (fatalError && repairError === null) {
      if (isCid(message.cid)) {
        this._sendBestEffort({ type: 'err', cid: message.cid, ...wire.errorToWire(fatalError, false) })
      }
      this._fatal(fatalError)
      return
    }
    if (repairError !== null) {
      // Remain alive for Gate's agreement and Supervisor cleanup.
      this._fenced = true
      try { this.engine.stop() } catch (err) {
        localEvents.push({ type: 'error', error: Err.wrapError(err) })
      }
      this.executor.clear()
    }
    // Complete startup after commit, before synchronous ACK delivery can reenter.
    if (message.type === 'start') { this._startup = null }
    this._armWatchdog()
    // After commit, attempt the completion ACK before running local listeners,
    // which may throw or close Proc.
    this._ack(message, { tickCount, outputs })
    for (const { type, error } of localEvents) { this._emitSafe(type, error) }
    if (repairError !== null) { this._emitSafe('error', repairError) }
  }

  onReceive(frame, from) {
    if (from !== 'gate') {
      if (this._stopped) { return }
      this._emitSafe('warn', new Err.ErrorWithCode(
        `Proc sender ${from} is illegal, expected gate`, Err.RPC_ILLEGAL,
      ))
      return
    }
    let message = null
    try {
      message = wire.decodeFrame(frame)
      if (message?.type === 'close' && isCid(message.cid)) {
        try {
          this.close()
          this._ack(message)
        } catch (err) {
          this._send({ type: 'err', cid: message.cid, ...wire.errorToWire(err) })
        }
        return
      }
      if (this._stopped || this._fenced) { return }
      if (message?.type === 'repair_install' && this.isOpen) {
        utilm.parseProcRequest(message, this.id, this.nodes)
        const target = this.engine.repairTarget.acceptInstall(message)
        this.store.install(Buffer.concat(target.db1), message.run, message.seq, message.digest)
        target.db1 = []
        this.engine.reloadInstalled(message.run, message.seq)
        this._armWatchdog()
        this._ack(message, { run: message.run, seq: message.seq, digest: message.digest })
        return
      }
      const parsed = utilm.parseProcRequest(message, this.id, this.nodes)
      if (this._startup !== null) {
        this._startup.receive(parsed)
      } else {
        if (!utilm.isInputType(message.type) || message.type === 'start') {
          throw new Err.ErrorWithCode('Proc startup is complete', Err.MONSTER_ILLEGAL)
        }
        this._input(message, parsed)
      }
    } catch (err) {
      if (this._stopped) { return }
      err = Err.wrapError(err)
      this._outputs = null
      this._localEvents = null
      if (isCid(message?.cid)) {
        this._sendBestEffort({ type: 'err', cid: message.cid, ...wire.errorToWire(err, false) })
      }
      this._fatal(err)
    }
  }
}

export { MonsterProc }
