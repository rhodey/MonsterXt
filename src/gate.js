import crypto from 'node:crypto'
import { EventEmitter } from 'node:events'
import * as Err from './error.js'
import * as wire from './wire.js'
import * as wirePeer from './wire-peer.js'
import * as utilm from './utilm.js'
import { oneShot, envPositiveInt, MAX_UINT64 } from './util.js'
import { FOLLOWER, LEADER } from './raft.js'
import { GateClock, normalizeSampleOptions } from './clock.js'

const PROCS = ['procA', 'procB']
const COMPONENTS = [...PROCS, 'apply']
const DEFAULT_MAX_INBOX = 1_024
const noop = () => {}
const nodeClosed = () => new Err.ErrorWithCode('node not open', Err.NODE_NOT_OPEN)
const illegal = (message) => new Err.ErrorWithCode(message, Err.ARGUMENT_ILLEGAL)
const rpcIllegal = (message) => new Err.ErrorWithCode(message, Err.RPC_ILLEGAL)
const monsterIllegal = (message) => new Err.ErrorWithCode(message, Err.MONSTER_ILLEGAL)

class Gate extends EventEmitter {
  constructor(id, nodes, send, localSend, opts = {}) {
    super()
    opts = typeof opts === 'function' ? opts() : opts
    if (!opts || typeof opts !== 'object') {
      throw illegal('options must be an object')
    }
    if (typeof id !== 'string' || id.length === 0) {
      throw illegal('id must be non-empty string')
    }
    if (!Array.isArray(nodes) || !nodes.every((node) =>
      typeof node === 'string' && node.length > 0)) {
      throw illegal('nodes must be non-empty string array')
    }
    this.nodes = [...new Set(nodes)].sort()
    if (this.nodes.length < 3 || !this.nodes.includes(id)) {
      throw illegal('nodes must contain at least 3 ids including its id')
    }
    if (this.nodes.some((node) => [...COMPONENTS, 'gate'].includes(node))) {
      throw illegal('node ids must not name local destinations')
    }
    if (typeof send !== 'function' || typeof localSend !== 'function') {
      throw illegal('send and localSend must be functions')
    }
    this.id = id
    this.tickInterval = opts.tickInterval ?? 10
    this.localTimeout = opts.localTimeout ?? 1_000
    this.applyTimeout = opts.applyTimeout ?? null
    this.maxInbox = envPositiveInt('XT_MAX_INBOX', DEFAULT_MAX_INBOX)
    this.maxWaiters = envPositiveInt('XT_MAX_WAITERS', 1_024)
    this._appendTimeout = null
    for (const name of ['tickInterval', 'localTimeout', 'applyTimeout']) {
      if (name === 'applyTimeout' && this.applyTimeout === null) { continue }
      if (!Number.isSafeInteger(this[name]) || this[name] < 1) {
        throw illegal(`${name} must be a positive safe integer`)
      }
    }
    const sampleOpts = normalizeSampleOptions(opts)
    this.maxSamples = sampleOpts.maxSamples
    this.maxSampleBytes = sampleOpts.maxSampleBytes
    this.tickCount = 0n
    this.timems = 0
    this._clockStart = null
    this.state = FOLLOWER
    this.leader = null
    this.term = 0n
    this.seq = -1n
    this.commitSeq = -1n
    this.followers = []
    this._send = send
    this._localSend = localSend
    this._open = false
    this._opening = false
    this._stopped = false
    this._closed = false
    this._openWork = null
    this._closeWork = null
    this._drainWork = null
    this._shutdownError = null
    this._stoppedWait = oneShot()
    this._requests = new Map()
    this._clients = new Map()
    this._eventWaiters = new Set()
    this._closeWaiters = new Set()
    this._helloDone = new Set()
    this._queue = []
    this._current = null
    this._pumpQueued = false
    this._tickQueued = false
    this._tickTimer = null
    this._seed = null
    this.run = null
    this._installWork = null
    this._nextCid = 1n
    this._nextClient = 1n
    this._clock = new GateClock({
      id: this.id,
      nodes: this.nodes,
      maxSamples: this.maxSamples,
      maxSampleBytes: this.maxSampleBytes,
      warn: (err) => this._emitSafe('warn', err),
    })
  }

  get isOpen() { return this._open && !this._stopped }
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

  _sendFailure(err) {
    if (this.isOpen) {
      this._emitSafe('warn', Err.wrapError(err, Err.SEND_ERROR, '(send) '))
    }
  }

  _sendCluster(to, frame) {
    try {
      const sent = this._send(to, frame)
      Promise.resolve(sent).catch((err) => this._sendFailure(err))
    } catch (err) { this._sendFailure(err) }
  }

  _currentMonoNs() {
    const nowNs = process.hrtime.bigint()
    if (this._clockStart === null) { return 0n }
    const elapsedNs = nowNs - this._clockStart
    if (elapsedNs < 0n) { throw monsterIllegal('Gate monotonic clock regressed') }
    return elapsedNs
  }

  _emitClock(run) {
    if (!this.isOpen || run === null || this.run !== run || this.leader === null) { return }
    try {
      if (this._clock.now(this._currentMonoNs(), true) === null) { return }
    } catch (err) {
      if (err?.code === Err.MONSTER_ILLEGAL) { this._fatal(err); return }
      throw err
    }
    this._emitSafe('clock', run)
  }

  _emitEvent(value) {
    utilm.validateEvent(value, this.nodes, this.id)
    const { status, ...message } = value
    for (const key of ['state', 'leader', 'term', 'seq', 'commitSeq', 'followers', 'run']) {
      this[key] = status[key]
    }
    this._clock.onStatus(status)
    if (message.type === 'change') {
      this._emitSafe('change', status)
    } else if (message.type === 'commit') {
      this._emitSafe('commit', message.seq)
    } else if (message.type === 'sync') {
      const values = message.values === null ? null : message.values.map(utilm.asBuffer)
      this._emitSafe('sync', { ...message, values })
    } else {
      this._emitSafe(message.type, message)
    }
  }

  _clientResult(message) {
    utilm.validateClientAckErr(message)
    const pending = this._clients.get(message.clientId)
    if (!pending) { return }
    if (message.type === 'ack' && pending.type === 'append') {
      utilm.validateCommandResult(message, pending.itemCount)
    }
    const finish = () => {
      if (message.type === 'err') { pending.finish(wire.errorFromWire(message.error ?? message)) }
      else { pending.finish(null, message) }
    }
    // Finish drain after publishing this input's remaining outputs.
    if (pending.type === 'drain' && message.type === 'ack') {
      this._current.afterComplete.push(finish)
    } else { finish() }
  }

  _evictDroppable() {
    const index = this._queue.findIndex((entry) =>
      entry.input.type === 'cluster_message' || entry.input.type === 'sample')
    if (index !== -1) {
      this._queue.splice(index, 1)
      return true
    }
    const tickIndex = this._queue.findIndex((entry) => entry.input.type === 'tick')
    if (tickIndex !== -1) {
      this._queue.splice(tickIndex, 1)
      this._tickQueued = false
      return true
    }
    return false
  }

  _enqueue(input) {
    if (this._stopped) { return }
    if (this._queue.length >= this.maxInbox) {
      if (input.type === 'cluster_message') { return }
      if (input.type === 'sample') {
        this._emitSafe('warn', new Err.ErrorWithCode('sample queue full; dropped sample'))
        return
      }
      if (input.type === 'tick') { this._tickQueued = false; return }
      if (!this._evictDroppable()) {
        this._fatal(new Err.ErrorWithCode('Gate ordered input capacity is exhausted', Err.SEND_ERROR))
        return
      }
    }
    this._queue.push({ input, resolve: noop, reject: noop })
    this._schedulePump()
  }

  _nextLocalCid() {
    const cid = this._nextCid
    this._nextCid = cid === MAX_UINT64 ? 1n : cid + 2n
    return cid
  }

  _nextClientId() {
    const id = this._nextClient
    this._nextClient = id === MAX_UINT64 ? 1n : id + 1n
    return id
  }

  _clientApiCall(type, fields = {}) {
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._queue.length >= this.maxInbox || this._clients.size >= this.maxInbox) {
      return Promise.reject(new Err.ErrorWithCode('Gate command capacity is exhausted', Err.SEND_ERROR))
    }
    const clientId = this._nextClientId()
    return new Promise((resolve, reject) => {
      if (this._clients.has(clientId)) {
        reject(monsterIllegal('duplicate client id'))
        return
      }
      let timer = null
      const finish = (err, result) => {
        if (!this._clients.delete(clientId)) { return }
        clearTimeout(timer)
        err ? reject(err) : resolve(result)
      }
      this._clients.set(clientId, { finish, type, itemCount: fields.items?.length })
      if (type === 'append') {
        timer = setTimeout(() => finish(new Err.ErrorWithCode('append timeout', Err.APPEND_TIMEOUT)),
          this._appendTimeout)
      }
      this._enqueue({ type, clientId, ...fields })
    })
  }

  async append(data) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Buffer.isBuffer(data)) { throw illegal('data must be buffer') }
    if (utilm.commandBytes([data], this.nodes) > wire.maxFrameBytes()) {
      throw illegal('command items are illegal')
    }
    const result = await this._clientApiCall('append', { items: [data] })
    return [result.run, result.cmdSeq, result.results[0][1]]
  }

  async appendBatch(items) {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    if (this._drainWork !== null) { throw new Err.ErrorWithCode('node draining', Err.DRAINING) }
    if (!Array.isArray(items) || items.length === 0) {
      throw illegal('data must be non-empty array of buffers')
    }
    for (let i = 0; i < items.length; i++) {
      if (!Object.hasOwn(items, i) || !Buffer.isBuffer(items[i])) {
        throw illegal('data must be non-empty array of buffers')
      }
    }
    if (utilm.commandBytes(items, this.nodes) > wire.maxFrameBytes()) {
      throw illegal('command items are illegal')
    }
    const result = await this._clientApiCall('append', { items })
    return [result.run, result.cmdSeq, result.results.map(([, value]) => value)]
  }

  now() {
    try {
      return this._clock.now(this._currentMonoNs(), this.isOpen)
    } catch (err) {
      if (err?.code === Err.MONSTER_ILLEGAL) { this._fatal(err) }
      throw err
    }
  }

  sample(data) {
    if (!this._clock.enabled) {
      throw illegal('clock and sampling are disabled')
    }
    if (!Buffer.isBuffer(data)) {
      throw illegal('sample must be buffer')
    }
    if (!this.isOpen || !this._clock.hasLease) { return }
    this._enqueue({ type: 'sample', data })
  }

  samples() {
    try {
      return this._clock.samples(this.isOpen)
    } catch (err) {
      if (err?.code === Err.MONSTER_CORRUPT || err?.code === Err.FRAME_CORRUPT) {
        this._fatal(err)
      }
      throw err
    }
  }

  awaitEvent(type, matches = () => true) {
    if (type === 'clock' && !this._clock.enabled) {
      return Promise.reject(illegal('clock and sampling are disabled'))
    }
    const isClose = type === 'close'
    if (!isClose && !this.isOpen) {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const waiters = isClose ? this._closeWaiters : this._eventWaiters
    if (waiters.size >= this.maxWaiters) {
      return Promise.reject(new Err.ErrorWithCode('Gate waiter capacity is exhausted', Err.SEND_ERROR))
    }
    const wait = oneShot()
    const finish = (settle, value) => {
      if (!settle(value)) { return }
      this.removeListener(type, listener)
      waiters.delete(fail)
    }
    const fail = (err) => finish(wait.reject, err)
    const listener = (value) => {
      try {
        if (matches(value)) { finish(wait.resolve, value) }
      } catch (err) { fail(err) }
    }
    try {
      waiters.add(fail)
      this.on(type, listener)
      if (isClose && this._closed) { listener() }
      else if (isClose && this._closeWork !== null) { this._closeWork.catch(fail) }
      else if (type === 'clock' && this._clock.hasLease && this.run !== null && this.leader !== null && this.now() !== null) {
        listener(this.run)
      }
    } catch (err) {
      waiters.delete(fail)
      wait.reject(err)
    }
    return wait.promise
  }

  async awaitLeader() {
    if (!this.isOpen) { throw this._shutdownError ?? nodeClosed() }
    const ready = () => this.state === LEADER ||
      (this.state === FOLLOWER && this.leader !== null)
    if (ready()) { return }
    await this.awaitEvent('change', ready)
  }

  _stop(err) {
    this._stopped = true
    this._open = false
    this._opening = false
    this._shutdownError = err
    this._stoppedWait.resolve(err)
    clearTimeout(this._tickTimer)
    this._tickTimer = null
    this._clock.reset()
    for (const request of [...this._requests.values()]) { request.finish(err) }
    for (const pending of [...this._clients.values()]) { pending.finish(err) }
    for (const fail of [...this._eventWaiters]) { fail(err) }
    for (const work of this._queue.splice(0)) { work.reject(err) }
  }

  stop() {
    if (!this._stopped) { this._stop(nodeClosed()) }
  }

  _fatal(error) {
    if (this._stopped) { return }
    const err = Err.wrapError(error)
    this._stop(err)
    this._emitSafe('error', err)
  }

  _request(to, message, timeout = this.localTimeout, frame = null) {
    if (this._stopped && message.type !== 'close') {
      return Promise.reject(this._shutdownError ?? nodeClosed())
    }
    const cid = message.cid ?? this._nextLocalCid()
    message = { ...message, cid }
    const key = `${to}:${cid}`
    return new Promise((resolve, reject) => {
      if (this._requests.has(key)) {
        reject(monsterIllegal('duplicate local request cid'))
        return
      }
      const finish = (err, reply) => {
        const request = this._requests.get(key)
        if (request?.finish !== finish) { return }
        this._requests.delete(key)
        clearTimeout(request.timer)
        err ? reject(err) : resolve(reply)
      }
      const code = message.type === 'execute' ? Err.APPLY_TIMEOUT : Err.LOCAL_TIMEOUT
      const timer = setTimeout(() => finish(new Err.ErrorWithCode(
        `${to} ${message.type} timeout`, code,
      )), timeout)
      this._requests.set(key, { finish, timer, message })
      try {
        const sent = this._localSend(to, frame ?? wire.encodeFrame(message))
        Promise.resolve(sent).catch((err) => finish(Err.wrapError(
          err, Err.SEND_ERROR, '(localSend) ',
        )))
      } catch (err) {
        finish(Err.wrapError(err, Err.SEND_ERROR, '(localSend) '))
      }
    })
  }

  _startupRequest(type, components = PROCS) {
    return Promise.all(components.map((to) => this._request(to, { type })))
  }

  async _hello(to) {
    while (!this._stopped) {
      try {
        const message = { type: 'hello', seed: this._seed }
        const reply = await this._request(to, message)
        this._helloDone.add(to)
        return reply
      } catch (err) {
        if (err.code !== Err.LOCAL_TIMEOUT || this._stopped) { throw err }
      }
    }
    throw this._shutdownError ?? nodeClosed()
  }

  _closeComponents() {
    if (this._closeWork !== null) { return this._closeWork }
    // Publish the promise before synchronous owner listeners can call close again.
    this._closeWork = Promise.resolve().then(async () => {
      if (this._installWork !== null) { await this._installWork.catch(noop) }
      const results = await Promise.allSettled([...this._helloDone].map((to) =>
        this._request(to, { type: 'close' })))
      const rejected = results.find((result) => result.status === 'rejected')
      if (rejected) { throw rejected.reason }
      this._closed = true
      this._emitSafe('close')
    }).catch((err) => {
      for (const fail of [...this._closeWaiters]) { fail(err) }
      throw err
    })
    return this._closeWork
  }

  close() {
    this.stop()
    return this._closeComponents()
  }

  drainCmd() {
    if (this._drainWork !== null) { return this._drainWork }
    if (!this.isOpen) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._queue.length >= this.maxInbox || this._clients.size >= this.maxInbox) {
      return Promise.reject(new Err.ErrorWithCode('Gate command capacity is exhausted', Err.SEND_ERROR))
    }
    this._drainWork = this._clientApiCall('drain').then(() => this.close())
    this._drainWork.catch(noop)
    return this._drainWork
  }

  _scheduleTick() {
    if (!this.isOpen) { return }
    this._tickTimer = setTimeout(() => {
      this._tickTimer = null
      if (!this.isOpen) { return }
      if (!this._tickQueued) {
        this._tickQueued = true
        this._enqueue({ type: 'tick' })
      }
      this._scheduleTick()
    }, this.tickInterval)
  }

  _release(payload, hash) {
    if (wirePeer.isGatePeer(payload)) {
      const { to } = wirePeer.decodeGatePeer(payload)
      const frame = wire.framePayload(payload, hash)
      if (to === this.id) {
        this._clock.pushFrame(frame, payload, { local: true })
        return
      }
      if (!this.nodes.includes(to)) throw rpcIllegal('output has invalid destination')
      this._sendCluster(to, frame)
      return
    }
    const peer = wirePeer.peerDestination(payload)
    if (peer !== null) {
      if (!this.nodes.includes(peer) || peer === this.id) throw rpcIllegal('output has invalid destination')
      this._sendCluster(peer, wire.framePayload(payload, hash))
      return
    }
    const { to, message } = utilm.parseOutput(payload)
    if (to === 'apply') {
      utilm.validateApplyRequest(message)
      const execute = message.type === 'execute'
      this._request('apply', message, execute ? this.applyTimeout : this.localTimeout,
        wire.framePayload(payload, hash)).then((replyFrame) => {
        if (this._stopped) { return }
        this._enqueue({ type: execute ? 'apply_result' : `${message.type}_result`, frame: replyFrame })
      }, (err) => this._fatal(err))
    } else if (to === 'gate') {
      if (message.type === 'repair_install') {
        this._installWork = this._install(message)
        this._installWork.catch((err) => this._fatal(err))
      } else if (message.type === 'fence') {
        throw new Err.ErrorWithCode('member requires restart', message.code)
      } else if (message.type === 'clock_lease') {
        const readyRun = this._clock.applyLease(message)
        if (readyRun !== null) { this._emitClock(readyRun) }
      } else if (message.type === 'clock_clear') {
        this._clock.clearLease()
      } else if (message.type === 'ack' || message.type === 'err') {
        this._clientResult(message)
      } else { this._emitEvent(message) }
    } else { throw rpcIllegal('output has invalid destination') }
  }

  async _install(message) {
    const { cid, run, seq, db1Hash, checkpointDigest } = message
    const results = await Promise.all(PROCS.map((role) => this._request(role, {
      type: 'repair_install', cid, run, seq, digest: db1Hash,
    })))
    if (!results[0].digest.equals(results[1].digest)) {
      throw new Err.ErrorWithCode('installed DB1 images disagree', Err.LOCAL_DISAGREE)
    }
    const installedFrame = await this._request('apply', {
      type: 'repair_ram_install', cid, run, seq, checkpointDigest,
    }, this.applyTimeout)
    const installed = wire.decodeFrame(installedFrame)
    if (installed.type === 'err') { throw wire.errorFromWire(installed) }
    if (installed.run !== run || installed.seq !== seq ||
        !utilm.digestCheckpoint(run, seq, installed.moduleHash, installed.ramHash).equals(checkpointDigest)) {
      throw monsterIllegal('installed RAM differs from repair checkpoint')
    }
    this._enqueue({ type: 'repair_install_result', frame: installedFrame })
  }

  async _runInput(input) {
    let frame
    try { frame = wire.encodeFrame(input) }
    catch (err) { throw Err.wrapError(err, Err.SEND_ERROR, '(localSend) ') }
    try {
      const [a, b] = await Promise.all(PROCS.map((to) =>
        this._request(to, input, this.localTimeout, frame)))
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      if (a.outputs.length !== b.outputs.length) {
        throw new Err.ErrorWithCode('Proc outputs disagree', Err.LOCAL_DISAGREE)
      }
      // Check the complete list before releasing any output. The outgoing
      // checksum comes from B's independent encoding.
      const hashes = a.outputs.map((payload, i) => {
        const hash = b.outputs[i]
        if (!wire.checksum(payload).equals(hash)) {
          throw new Err.ErrorWithCode('Proc outputs disagree', Err.LOCAL_DISAGREE)
        }
        return hash
      })
      for (let i = 0; i < a.outputs.length; i += 1) {
        if (this._stopped) { break }
        this._release(a.outputs[i], hashes[i])
      }
    } catch (err) {
      this._fatal(err)
      throw err
    }
  }

  _nextMono() {
    const nowNs = process.hrtime.bigint()
    if (this._clockStart === null) {
      if (this.tickCount !== 1n) { throw monsterIllegal('Gate monotonic clock start is missing') }
      this._clockStart = nowNs
    }
    const monoNs = nowNs - this._clockStart
    if (monoNs < 0n) { throw monsterIllegal('Gate monotonic clock regressed') }
    const timems = Number(monoNs / 1_000_000n)
    if (!Number.isSafeInteger(this.timems) || this.timems < 0 ||
        !Number.isSafeInteger(timems) || timems < this.timems) {
      throw monsterIllegal('Gate monotonic clock regressed')
    }
    const maxStep = Math.max(10 * this._appendTimeout, 2 * this.localTimeout)
    if (this.tickCount > 1n && !(timems - this.timems <= maxStep)) {
      throw monsterIllegal('Gate clock step exceeded bound')
    }
    this.timems = timems
    return { timems, monoNs }
  }

  _schedulePump() {
    if (!this.isOpen || this._current !== null || this._pumpQueued) { return }
    this._pumpQueued = true
    queueMicrotask(() => {
      this._pumpQueued = false
      if (!this.isOpen || this._current !== null) { return }
      const work = this._queue.shift()
      if (!work) { return }
      work.afterComplete = []
      this._current = work
      if (work.input.type === 'tick') { this._tickQueued = false }
      this.tickCount += 1n
      let clock
      try {
        clock = this._nextMono()
      } catch (err) {
        work.reject(err)
        this._current = null
        this._fatal(err)
        return
      }
      const input = {
        cid: this._nextLocalCid(), tickCount: this.tickCount,
        timems: clock.timems, monoNs: clock.monoNs, ...work.input,
      }
      this._runInput(input).then(() => {
        work.resolve()
        this._current = null
        for (const finish of work.afterComplete) { finish() }
        this._schedulePump()
      }, (err) => {
        work.reject(err)
        this._current = null
        this._fatal(err)
      })
    })
  }

  onReceive(frame, from = null) {
    if (from !== null) { return this._receiveLocal(frame, from) }
    if (this._stopped || (!this._opening && !this._open)) { return }
    let payload
    try {
      payload = wire.verifyFrame(frame)
    } catch (err) {
      this._emitSafe('warn', Err.wrapError(err, null, 'cluster frame: '))
      return
    }
    if (wirePeer.isGatePeer(payload)) {
      this._clock.pushFrame(frame, payload, { local: false })
      return
    }
    this._enqueue({ type: 'cluster_message', frame })
  }

  _receiveLocal(frame, from) {
    if (this._stopped && this._requests.size === 0) { return }
    if (!this._opening && !this._open && !this._stopped) { return }
    if (!COMPONENTS.includes(from)) {
      this._emitSafe('warn', rpcIllegal('local reply has invalid sender'))
      return
    }
    try {
      const message = wire.decodeFrame(frame)
      utilm.validateAckErr(message)
      const request = this._requests.get(`${from}:${message.cid}`)
      if (!request) { return }
      utilm.validateLocalAckErr(message, request.message, from)
      if (request.message.type === 'hello' && message.type === 'ack') { this._helloDone.add(from) }
      if (from === 'apply' && request.message.type === 'open' && message.type === 'ack') {
        // Open ACK frame stays untouched so Procs independently verify Apply's WASM identity checksum.
        request.finish(null, utilm.asBuffer(frame))
        return
      }
      if (from === 'apply' && (request.message.type === 'execute' || request.message.type.startsWith('repair_'))) {
        // Execution and repair ACK/ERR frames stay untouched so Procs independently verify Apply's checksum.
        request.finish(null, utilm.asBuffer(frame))
        return
      }
      const error = message.type === 'err' ? wire.errorFromWire(message.error ?? message) : null
      request.finish(error, message)
    } catch (err) {
      this._fatal(err)
    }
  }

  open() {
    if (this._stopped) { return Promise.reject(this._shutdownError ?? nodeClosed()) }
    if (this._openWork !== null) { return this._openWork }
    this._opening = true
    do { this._seed = crypto.randomBytes(16) } while (this._seed.every((byte) => byte === 0))
    this._openWork = (async () => {
      const hellos = await Promise.all(COMPONENTS.map((to) => this._hello(to)))
      const settings = hellos.slice(0, PROCS.length)
      const encoded = settings.map(({ appendTimeout, repair, clockSyncInterval }) =>
        wire.encodePayload({ appendTimeout, repair, clockSyncInterval }))
      if (!encoded.every((value) => value.equals(encoded[0]))) {
        throw new Err.ErrorWithCode('local startup settings disagree', Err.LOCAL_DISAGREE)
      }
      this._appendTimeout = settings[0].appendTimeout
      this.applyTimeout ??= 2 * this._appendTimeout
      this._clock.setEnabled(settings[0].clockSyncInterval > 0)
      await this._startupRequest('open')
      const wasmIdFrame = await this._request('apply', { type: 'open' })
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      if (this._queue.length >= this.maxInbox && !this._evictDroppable()) {
        throw new Err.ErrorWithCode('Gate ordered input capacity is exhausted', Err.SEND_ERROR)
      }
      this._open = true
      await new Promise((resolve, reject) => {
        this._queue.unshift({ input: { type: 'start', frame: wasmIdFrame }, resolve, reject })
        this._schedulePump()
      })
      if (this._stopped) { throw this._shutdownError ?? nodeClosed() }
      this._opening = false
      this._scheduleTick()
    })().catch((err) => { this._fatal(err); throw err })
    return this._openWork
  }
}

export { Gate }
