import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as util from './util.js'
import * as utilm from './utilm.js'
import * as wire from './wire.js'

const noop = () => {}
const illegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

function createReactor(module) {
  let guest
  return {
    init() {
      guest = new WebAssembly.Instance(module).exports
      guest._initialize()
    },
    step(input, seq, idx) {
      const ptr = guest.input_buffer(input.length) >>> 0
      if (ptr === 0) { throw new RangeError('input exceeds guest buffer capacity') }
      new Uint8Array(guest.memory.buffer, ptr, input.length).set(input)
      const length = guest.step(ptr, input.length, seq, idx) >>> 0
      const output = guest.output_buffer() >>> 0
      return Buffer.from(new Uint8Array(guest.memory.buffer, output, length))
    },
    snapshot() {
      return Buffer.from(new Uint8Array(guest.memory.buffer))
    },
    memorySize() {
      return guest.memory.buffer.byteLength
    },
    memoryHash() {
      return util.hash(Buffer.from(guest.memory.buffer))
    },
    swap(image) {
      const ram = new Uint8Array(guest.memory.buffer)
      if (ram.length !== image.length) { throw new RangeError('snapshot length differs from guest memory size') }
      ram.set(image)
    },
  }
}

class MonsterApply extends EventEmitter {
  constructor(id, localSend, wasm, opts = {}) {
    super()
    if (typeof id !== 'string' || id.length === 0) {
      throw new Err.ErrorWithCode('id must be non-empty string', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof localSend !== 'function') {
      throw new Err.ErrorWithCode('localSend must be a function', Err.ARGUMENT_ILLEGAL)
    }
    if (typeof wasm === 'function') {
      util.validate(util.schemas.hash, opts.moduleHash, 'module hash', Err.ARGUMENT_ILLEGAL)
      this.moduleHash = opts.moduleHash
      this._createGuest = wasm
    } else {
      if (!Buffer.isBuffer(wasm)) {
        throw new Err.ErrorWithCode('wasm must be a Buffer or guest factory', Err.ARGUMENT_ILLEGAL)
      }
      this.moduleHash = util.hash(wasm)
      const module = new WebAssembly.Module(wasm)
      this._createGuest = () => createReactor(module)
    }
    this.id = id
    this.tickCount = 0n
    this.guest = null
    this._localSend = localSend
    this._seed = null
    this._pastHello = false
    this._ready = false
    this._stopped = false
    this._closeWork = null
    this._work = null
    this._fatalError = null
    this._run = null
    this._seq = 0n
    this._snapshot = null
    this._staging = null
  }

  get isOpen() { return this.guest !== null && !this._stopped }

  _throwIfStopped() {
    if (this._stopped) { throw new Err.ErrorWithCode('Apply is stopped', Err.NODE_NOT_OPEN) }
  }

  _emitSafe(type, value) {
    for (const listener of this.rawListeners(type)) {
      try { listener.call(this, value) }
      catch (err) {
        if (type !== 'error') {
          if (this._stopped) { this._emitSafe('error', Err.wrapError(err)) }
          else { this._fatal(err) }
        }
      }
    }
  }

  close() {
    if (this._closeWork !== null) { return this._closeWork }
    this._stopped = true
    this._ready = false
    const active = this._work
    this._closeWork = Promise.resolve(active).catch(noop).then(() => {
      this._snapshot = null
      this._staging = null
      this.guest = null
      this._emitSafe('close')
    })
    this._closeWork.catch(noop)
    return this._closeWork
  }

  _fatal(err) {
    if (this._stopped) { return }
    err = Err.wrapError(err)
    this._fatalError = err
    const closing = this.close()
    this._emitSafe('error', err)
    closing.catch(noop)
  }

  _send(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch((err) => this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Apply send ')))
    } catch (err) { this._fatal(Err.wrapError(err, Err.SEND_ERROR, 'Apply send ')) }
  }

  _sendBestEffort(message) {
    try {
      const work = this._localSend('gate', wire.encodeFrame(message))
      Promise.resolve(work).catch(noop)
    } catch {}
  }

  _ack(message, extra = {}) {
    const reply = { type: 'ack', cid: message.cid }
    if (message.tickCount !== undefined) { reply.tickCount = message.tickCount }
    this._send({ ...reply, ...extra })
  }

  async _execute(message) {
    const outcomes = []
    for (let idx = 0; idx < message.items.length; idx++) {
      this._throwIfStopped()
      const value = await this.guest.step(message.items[idx], message.seq, idx)
      this._throwIfStopped()
      if (!Buffer.isBuffer(value)) {
        throw new Err.ErrorWithCode('WASM step result must be a Buffer', Err.APPLY_ERROR)
      }
      outcomes.push([0, value])
    }
    if (this._snapshot !== null) {
      await new Promise((resolve) => setImmediate(resolve))
      this._throwIfStopped()
    }
    const ramHash = typeof this.guest.memoryHash === 'function'
      ? this.guest.memoryHash()
      : util.hash(this.guest.snapshot())
    const receipt = {
      seq: message.seq,
      entry_hash: message.entryHash,
      local_digest: utilm.digestCmd(message.run, message.seq, this.moduleHash, ramHash, outcomes),
    }
    this._seq = message.seq
    return { receipt, outcomes, ramHash }
  }

  _repair(message) {
    if (this._work !== null && message.type !== 'repair_ram_read' && message.type !== 'repair_ram_release') {
      throw illegal('Apply is already executing')
    }
    const { run, seq } = message
    if (message.type === 'repair_ram_pin') {
      if (this._run !== null && this._run !== run) { throw illegal('RAM checkpoint run differs') }
      this._run = run
      if (this._snapshot?.run !== run || this._snapshot.seq !== seq) {
        if (seq < this._seq) { throw illegal('RAM checkpoint is outside current execution') }
        const image = this.guest.snapshot()
        this._snapshot = { run, seq, image, ramHash: util.hash(image) }
      }
      const snapshot = this._snapshot
      this._ack(message, { run, seq, ramHash: snapshot.ramHash, moduleHash: this.moduleHash, size: snapshot.image.length })
    } else if (message.type === 'repair_ram_read') {
      const snapshot = this._snapshot
      if (snapshot?.run !== run || snapshot.seq !== seq) { throw illegal('RAM checkpoint is unavailable') }
      if (message.offset > snapshot.image.length || message.length > snapshot.image.length - message.offset) {
        throw illegal('RAM checkpoint range is outside image')
      }
      this._ack(message, { run, seq, offset: message.offset,
        data: snapshot.image.subarray(message.offset, message.offset + message.length) })
    } else if (message.type === 'repair_ram_release') {
      if (this._snapshot?.run === run && this._snapshot.seq === seq) { this._snapshot = null }
      this._ack(message)
    } else if (message.type === 'repair_ram_stage') {
      const guestSize = typeof this.guest.memorySize === 'function'
        ? this.guest.memorySize()
        : this.guest.snapshot().length
      if (message.size !== guestSize) {
        throw illegal('RAM transfer size differs from guest memory size')
      }
      if (this._staging === null || message.offset === 0) {
        this._staging = { run, seq, checkpointDigest: message.checkpointDigest,
          image: Buffer.alloc(message.size), offset: 0 }
      }
      const staging = this._staging
      if (staging.run !== run || staging.seq !== seq || staging.image.length !== message.size ||
          !staging.checkpointDigest.equals(message.checkpointDigest) ||
          staging.offset !== message.offset || message.data.length > staging.image.length - staging.offset) {
        throw illegal('RAM transfer does not continue the staged image')
      }
      message.data.copy(staging.image, staging.offset)
      staging.offset += message.data.length
      this._ack(message, { run, seq, offset: message.offset })
    } else if (message.type === 'repair_ram_install') {
      if (this._seq !== 0n || (this._run !== null && this._run !== run)) {
        throw illegal('RAM installation requires a fresh instance for the run')
      }
      const staging = this._staging
      if (staging?.run !== run || staging.seq !== seq || staging.offset !== staging.image.length ||
          !staging.checkpointDigest.equals(message.checkpointDigest)) {
        throw illegal('RAM installation requires its complete staged image')
      }
      this.guest.swap(staging.image)
      const ramHash = typeof this.guest.memoryHash === 'function'
        ? this.guest.memoryHash()
        : util.hash(this.guest.snapshot())
      if (!utilm.digestCheckpoint(run, seq, this.moduleHash, ramHash).equals(message.checkpointDigest)) {
        throw new Err.ErrorWithCode('installed checkpoint digest differs', Err.REPAIR_FAILED)
      }
      this._run = run
      this._seq = seq
      this._staging = null
      this._ack(message, { run, seq, moduleHash: this.moduleHash, ramHash })
    } else {
      throw new Err.ErrorWithCode('unknown Apply repair request', Err.RPC_ILLEGAL)
    }
  }

  async onReceive(frame, from) {
    if (from !== 'gate') {
      if (!this._stopped) {
        this._emitSafe('warn', new Err.ErrorWithCode(`Apply sender ${from} is illegal, expected gate`, Err.RPC_ILLEGAL))
      }
      return
    }
    let message = null
    try {
      message = wire.decodeFrame(frame)
      if (message?.to === 'apply') { message = message.message }
      if (message?.type === 'close' && util.isCid(message.cid)) {
        await this.close()
        this._ack(message)
        return
      }
      if (this._stopped) { return }
      utilm.validateApplyRequest(message)
      if (message.type === 'hello') {
        if (this._pastHello) { throw illegal('Apply received hello after startup') }
        this._seed = message.seed
        this._ack(message)
        return
      }
      if (this._seed === null) { throw illegal('Apply has not received hello') }
      this._pastHello = true
      if (message.type === 'open') {
        if (this.guest !== null) { throw illegal('Apply is already open') }
        this.guest = this._createGuest()
        this.guest.init()
        const ramHash = typeof this.guest.memoryHash === 'function'
          ? this.guest.memoryHash()
          : util.hash(this.guest.snapshot())
        this._ready = true
        this._ack(message, { moduleHash: this.moduleHash, ramHash })
        return
      }
      if (!this._ready) { throw illegal('Apply is not ready') }
      if (message.type.startsWith('repair_')) { this._repair(message); return }
      if (message.type !== 'execute') {
        throw new Err.ErrorWithCode('unknown Apply request', Err.RPC_ILLEGAL)
      }
      if (this._work !== null) { throw illegal('Apply is already executing') }
      if (message.tickCount <= this.tickCount) { throw illegal('Apply execution tickCount is not advancing') }
      if (message.seq <= this._seq) { throw illegal('Apply sequence is not advancing') }
      if (this._run !== null && this._run !== message.run) { throw illegal('Apply run differs') }
      this._run = message.run
      this.tickCount = message.tickCount
      const work = Promise.resolve().then(() => this._execute(message))
      this._work = work
      try {
        const result = await work
        this._throwIfStopped()
        this._work = null
        this._ack(message, result)
      } catch (err) {
        this._throwIfStopped()
        if (err?.code === Err.ARGUMENT_ILLEGAL) { throw err }
        throw Err.wrapError(err, Err.APPLY_ERROR, '(apply) ')
      } finally {
        if (this._work === work) { this._work = null }
      }
    } catch (err) {
      if (this._stopped) { return }
      err = Err.wrapError(err)
      if (util.isCid(message?.cid)) {
        const reply = { type: 'err', cid: message.cid, ...wire.errorToWire(err, false) }
        if (message.tickCount !== undefined) { reply.tickCount = message.tickCount }
        if (message.seq !== undefined) { reply.seq = message.seq }
        this._sendBestEffort(reply)
      }
      this._fatal(err)
    }
  }
}

export { MonsterApply, createReactor }
