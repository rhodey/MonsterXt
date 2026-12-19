import * as Err from './error.js'
import * as util from './util.js'
import { errorToWire, errorFromWire } from './wire.js'

const FOLLOWER = 'follower'
const CANDIDATE = 'candidate'
const LEADER = 'leader'
const ONE_WAY_TYPES = new Set([
  'commit',
  'monster_outcome',
  'monster_outcome_request',
  'monster_trap',
  'repair_cancel'
])

const min = (a, b) => (a < b ? a : b)
const max = (a, b) => (a > b ? a : b)
const failure = (message, code) => new Err.ErrorWithCode(message, code)
const illegal = (message) => failure(message, Err.ARGUMENT_ILLEGAL)

// Internal Raft engine. All methods run synchronously in a Proc input's
// executor and DB1 transaction; remote waits are registered continuations.
class RaftEngine {
  constructor(proc, opts = {}) {
    const { id, nodes } = proc
    if (typeof id !== 'string' || id.length === 0) {
      throw illegal('id must be non-empty string')
    }
    if (!Array.isArray(nodes) || !nodes.every((node) => typeof node === 'string' && node.length > 0)) {
      throw illegal('nodes must be non-empty string array')
    }
    this.nodes = [...new Set(nodes)].sort()
    if (this.nodes.length < 3 || !this.nodes.includes(id)) {
      throw illegal('nodes must contain at least 3 ids including its id')
    }
    this.id = id
    this.proc = proc
    this.run = null
    this.ready = false
    this.repairNeeded = false
    this.runActive = false
    this.admitted = new Set()
    this.voteCid = null
    this.store = proc.store
    this.log = this.store.log
    this.executor = proc.executor
    this.random = proc.random
    this.nextCid = BigInt(this.random.int(1, 0xffffffff))
    this.output = proc.output.bind(proc)
    this.queueLocalEvent = proc.queueLocalEvent.bind(proc)
    this.opts = util.normalizeRaftOptions(opts)
    const minQuorum = Math.floor(this.nodes.length / 2) + 1
    this.quorum = opts.quorum ?? minQuorum
    if (!Number.isSafeInteger(this.quorum) || this.quorum < minQuorum || this.quorum > this.nodes.length) {
      throw illegal(`quorum must be an integer from ${minQuorum} to ${this.nodes.length}`)
    }
    this.retryms = util.raftRetryMs(this.opts.electionTimeout)
    this.rpcTimeout = util.raftRpcTimeout(this.opts.electionTimeout)
    this.state = FOLLOWER
    this.leader = null
    this.term = this.log.elec.term
    this.votedFor = this.log.elec.votedFor
    this.commitSeq = this.store.load().applied_seq
    this.commitTerm = this.commitSeq >= 0n ? (this.log.termAt(this.commitSeq) ?? -1n) : -1n
    this.appliedSeq = this.commitSeq
    this.requests = new Map()
    this.replication = new Map()
    this.appendWaiters = new Set()
    this.pongs = new Map()
    this.votes = new Set()
    this.electionTimer = null
    this.voteTimer = null
    this.heartbeatTimer = null
    this.lastChange = null
    this.stopped = false
    this._nextLocalCid = 2n
  }

  get now() {
    return this.executor.timems
  }
  get seq() {
    return this.log.seq
  }
  get followers() {
    if (this.state !== LEADER) {
      return []
    }
    return this.nodes.filter(
      (id) => id !== this.id && this.now - (this.pongs.get(id) ?? -Infinity) < this.opts.electionTimeout
    )
  }
  applyNextReady() {}
  leaderChanged() {}
  replicationCancelled() {}
  replicated() {}

  entry(seq) {
    if (seq < 0n || seq > this.log.seq || seq < this.log.begin) {
      return null
    }
    return this.log.iter(seq, { iterStepSize: 1 }).next().value ?? null
  }
  warn(err) {
    this.queueLocalEvent('warn', err)
  }

  nextRpcCid() {
    const cid = this.nextCid
    this.nextCid = cid === util.MAX_UINT64 ? 1n : cid + 1n
    return cid
  }

  nextLocalCid() {
    const cid = this._nextLocalCid
    this._nextLocalCid = cid >= util.MAX_UINT64 - 1n ? 2n : cid + 2n
    return cid
  }

  send(to, message) {
    if (message.type === 'append') {
      message = { ...message, repairRequired: this.runActive && !this.admitted.has(to) }
    }
    const envelope = {
      ...message,
      from: this.id,
      run: message.run ?? this.run
    }
    if (!ONE_WAY_TYPES.has(message.type)) {
      envelope.cid = message.cid ?? this.nextRpcCid()
    } else {
      delete envelope.cid
    }
    this.output(to, envelope)
  }

  startRun(run) {
    this.store.resetRun(run)
    this.log = this.store.log
    this.run = run
    this.commitSeq = this.appliedSeq = 0n
    this.commitTerm = 0n
    this.ready = true
    this.runActive = false
  }
  readyChanged() {}
  requireRepair() {}

  rpcError(to, cid, err, extra = {}) {
    this.send(to, { type: 'err', cid, term: this.term, ...errorToWire(err, false), ...extra })
  }

  event(type, fields = {}) {
    // Capture status before later work in this input advances it.
    const status = {
      state: this.state,
      leader: this.leader,
      term: this.term,
      seq: this.seq,
      commitSeq: this.commitSeq,
      followers: this.followers,
      run: this.run
    }
    if (type === 'change') {
      const last = this.lastChange
      if (
        last &&
        status.state === last.state &&
        status.leader === last.leader &&
        status.term === last.term &&
        status.run === last.run &&
        status.seq === last.seq &&
        status.commitSeq === last.commitSeq &&
        status.followers.length === last.followers.length &&
        status.followers.every((id, index) => id === last.followers[index])
      ) {
        return
      }
    }
    this.output('gate', { type, ...fields, status })
    if (type === 'change') {
      this.lastChange = status
    }
  }
  change() {
    this.event('change')
  }

  finishAppend(waiter, err = null) {
    if (!this.appendWaiters.delete(waiter)) {
      return
    }
    this.executor.cancel(waiter.timer)
    this.executor.enqueue(() => waiter.callback(err, waiter.seq))
  }

  request(to, message, timeout, callback, validate = () => true, timeoutError = null) {
    const cid = this.nextRpcCid()
    const timer = this.executor.after(timeout, () => {
      if (!this.requests.delete(cid)) {
        return
      }
      callback(timeoutError ?? failure(`${message.type} timeout`, Err.RPC_TIMEOUT))
    })
    this.requests.set(cid, { to, timer, callback, validate, message: { ...message, cid } })
    this.send(to, { ...message, cid })
    return cid
  }

  stop() {
    this.stopped = true
    this.executor.cancel(this.voteTimer)
    this.requests.clear()
    this.appendWaiters.clear()
    this.replication.clear()
  }

  resetElection() {
    this.executor.cancel(this.electionTimer)
    if (this.state === LEADER || this.repairNeeded) {
      return
    }
    const delay =
      this.opts.electionTimeout +
      this.random.int(0, Math.max(0, Math.floor(this.opts.electionTimeout * 0.2) - 1))
    this.electionTimer = this.executor.after(delay, () => {
      this.voteSelf()
      this.resetElection()
    })
  }

  start() {
    this.resetElection()
  }

  cancelLeadership(err) {
    this.executor.cancel(this.voteTimer)
    this.executor.cancel(this.heartbeatTimer)
    for (const state of this.replication.values()) {
      state.cancelled = true
      this.executor.cancel(state.retryTimer)
      for (const cid of [state.cid, ...state.heartbeatCids]) {
        const waiting = this.requests.get(cid)
        if (waiting) {
          this.executor.cancel(waiting.timer)
        }
        this.requests.delete(cid)
      }
      state.heartbeatCids.clear()
    }
    this.replication.clear()
    for (const waiter of [...this.appendWaiters]) {
      this.finishAppend(waiter, err)
    }
  }

  follower(leader = null, reset = true) {
    this.state = FOLLOWER
    this.leader = leader
    this.cancelLeadership(failure('node not leader', Err.NOT_LEADER))
    this.pongs.clear()
    this.votes.clear()
    if (reset) {
      this.resetElection()
    }
    this.leaderChanged()
  }

  advanceTerm(term, leader = null, reset = true) {
    if (!util.isTerm(term) || term <= this.term) {
      return false
    }
    this.term = term
    this.votedFor = null
    this.log.election(this.term, null)
    this.follower(leader, reset)
    return true
  }

  voteSelf() {
    if (this.repairNeeded || this.fatalError) return
    if (!util.isTerm(this.term + 1n)) {
      throw failure('election term exhausted', Err.RAFT_ILLEGAL)
    }
    this.cancelLeadership(failure('node not leader', Err.NOT_LEADER))
    this.term++
    this.state = CANDIDATE
    this.leader = null
    this.votedFor = this.id
    this.votes = new Set([this.id])
    this.pongs.clear()
    this.log.election(this.term, this.id)
    this.leaderChanged()
    this.voteCid = this.nextRpcCid()
    const message = {
      type: 'vote_request',
      cid: this.voteCid,
      term: this.term,
      termP: this.log.term,
      seqP: this.seq
    }
    const ask = () => {
      for (const to of this.nodes) {
        if (to !== this.id) this.send(to, message)
      }
    }
    ask()
    const retryInterval = this.opts.electionTimeout * 0.3
    this.voteTimer = this.executor.after(retryInterval, ask, retryInterval)
  }

  voteRequest(from, msg) {
    const { term, termP, seqP } = msg
    let valid = false
    try {
      util.validate(util.raftSchemas.voteRequest, msg, `vote_request from ${from}`)
      valid = true
    } catch (err) {
      this.warn(err)
    }
    let granted = false
    const donorLive = this.repairTarget?.isDonorLive() ?? false
    const runOk = this.repairNeeded ? (msg.run === null && !donorLive) : msg.run === this.run
    if (valid && term >= this.term && runOk) {
      const wasLeader = this.state === LEADER
      this.advanceTerm(term, null, wasLeader)
      const logOk =
        this.repairNeeded ||
        (term >= termP && (termP > this.log.term || (termP === this.log.term && seqP >= this.seq)))
      granted = !this.fatalError && (this.votedFor === null || this.votedFor === from) && logOk
      if (granted) {
        if (this.state !== FOLLOWER) {
          this.follower(null)
        }
        this.votedFor = from
        this.log.election(this.term, from)
        this.resetElection()
      }
    }
    if (util.isCid(msg.cid)) {
      this.send(from, {
        type: 'vote',
        cid: msg.cid,
        term: this.term,
        voteGranted: granted
      })
    }
  }

  voteReply(from, msg) {
    try {
      util.validate(util.raftSchemas.vote, msg, `vote from ${from}`)
    } catch (err) {
      this.warn(err)
      return
    }
    if (this.advanceTerm(msg.term, null, this.state === LEADER)) {
      return
    }
    if (this.state !== CANDIDATE || msg.term !== this.term || !msg.voteGranted) {
      return
    }
    if (msg.cid !== this.voteCid) {
      return
    }
    this.votes.add(from)
    this.pongs.set(from, this.now)
    if (this.votes.size < this.quorum) {
      return
    }
    this.state = LEADER
    this.leader = this.id
    this.executor.cancel(this.electionTimer)
    this.executor.cancel(this.voteTimer)
    const resuming = this.run !== null
    if (!resuming) {
      this.startRun(this.random.nonce())
      this.commitTerm = this.term
      this.admitted = new Set([this.id])
    } else {
      this.admitted = this.runActive ? new Set(this.nodes) : new Set([this.id])
    }
    for (const to of this.nodes) {
      if (to !== this.id) {
        this.replication.set(to, {
          to,
          term: this.term,
          nextIndex: this.seq + 1n,
          matchIndex: -1n,
          cid: null,
          retryTimer: null,
          cancelled: false,
          heartbeatCids: new Set()
        })
      }
    }
    this.heartbeatTimer = this.executor.after(
      this.opts.electionTimeout * 0.3,
      () => this.heartbeat(),
      this.opts.electionTimeout * 0.3
    )
    if (resuming) {
      if (this.seq > 0n) {
        this.appendNoop()
      } else {
        this.commitTerm = this.term
      }
    }
    this.leaderChanged()
    this.readyChanged()
  }

  appendEntry(entry, callback) {
    return this.appendEntries([entry], callback)
  }

  appendEntries(entries, callback) {
    if (this.state !== LEADER) {
      callback(failure('node not leader', Err.NOT_LEADER))
      return
    }
    this.log.appendBatch(entries.map((entry) => ({ term: this.term, entry })))
    const seq = this.seq
    const waiter = { seq, term: this.term, callback, timer: null }
    waiter.timer = this.executor.after(this.opts.appendTimeout, () =>
      this.finishAppend(waiter, failure('quorum append timeout', Err.APPEND_TIMEOUT))
    )
    this.appendWaiters.add(waiter)
    for (const state of this.replication.values()) {
      this.replicate(state)
    }
    return seq
  }

  appendNoop() {
    if (this.state !== LEADER || this.commitTerm === this.term) {
      return
    }
    const term = this.term
    this.appendEntry(Buffer.alloc(0), (err) => {
      if (!err || this.state !== LEADER || this.term !== term || this.commitTerm === term) {
        return
      }
      this.warn(err)
      this.executor.after(this.retryms, () => {
        if (this.state === LEADER && this.term === term) {
          this.appendNoop()
        }
      })
    })
  }

  checkCommit() {
    if (this.state !== LEADER) {
      return
    }
    const matches = [
      this.seq,
      ...this.followers.map((id) => this.replication.get(id)?.matchIndex ?? -1n)
    ].sort((a, b) => (a > b ? -1 : a < b ? 1 : 0))
    const seq = matches[this.quorum - 1] ?? -1n
    if (seq <= this.commitSeq) {
      return
    }
    const term = this.log.termAt(seq)
    if (term === null) {
      throw failure(`check commit ${seq} not found`, Err.LOG_CORRUPT)
    }
    if (term !== this.term) {
      return
    }
    this.advanceCommit(seq)
    for (const waiter of [...this.appendWaiters]) {
      if (waiter.seq <= seq) {
        this.finishAppend(waiter)
      }
    }
    // Applying SYNC can immediately send the next CMD with this commit position.
    this.executor.enqueue(() => this.notifyCommit(seq))
  }

  notifyCommit(seq) {
    if (this.state !== LEADER || this.commitSeq !== seq) return
    const followers = this.followers
    for (const state of this.replication.values()) {
      if (state.cancelled || !this.admitted.has(state.to)) {
        if (followers.includes(state.to) && state.heartbeatCids.size < 4) {
          this.heartbeatFollower(state)
        }
        continue
      }
      const append = this.requests.get(state.cid)?.message
      if (state.matchIndex >= seq && append?.commitSeq === seq) continue
      this.send(state.to, { type: 'commit', term: this.term, seq })
    }
  }

  heartbeatFollower(state) {
    if (this.state !== LEADER || state.term !== this.term || !this.ready) {
      return
    }
    const term = this.term
    const msg = {
      type: 'append',
      term,
      seqP: this.seq,
      termP: this.log.term,
      commitSeq: this.commitSeq,
      replCancelled: state.cancelled,
      repairRequired: this.runActive && !this.admitted.has(state.to),
      runActive: this.runActive
    }
    // Heartbeats continue while data replication waits, retries, or is cancelled.
    const onReply = (err, reply) => {
      state.heartbeatCids.delete(cid)
      if (this.state !== LEADER || this.term !== term) {
        return
      }
      if (reply && reply.term !== term) {
        err = failure('node term different', Err.TERM_DIFF)
      }
      if (err) {
        this.warn(err)
        return
      }
      this.pongs.set(state.to, this.now)
      if (
        !this.runActive &&
        !this.admitted.has(state.to) &&
        reply.ready === true
      ) {
        this.admitted.add(state.to)
        state.matchIndex = 0n
        state.nextIndex = 1n
        this.executor.enqueue(() => this.readyChanged())
      }
      if (state.matchIndex < this.seq) {
        state.nextIndex = min(state.nextIndex, this.seq)
      }
      this.checkCommit()
      this.executor.enqueue(() => this.replicate(state))
    }
    const validateReply = (reply) => {
      if (reply.type === 'err') {
        return true
      }
      if (reply.term < term) {
        return false
      }
      util.validate(util.schemas.seq, reply.seq, 'heartbeat ACK seq')
      return true
    }
    const cid = this.request(
      state.to,
      msg,
      this.opts.electionTimeout,
      onReply,
      validateReply,
      failure('heartbeat timeout', Err.HEARTBEAT_TIMEOUT)
    )
    state.heartbeatCids.add(cid)
  }

  heartbeat() {
    if (this.state !== LEADER) {
      return
    }
    if (this.followers.length + 1 < this.quorum) {
      this.follower()
      return
    }
    for (const state of this.replication.values()) {
      this.heartbeatFollower(state)
    }
  }

  replicate(state) {
    if (this.state !== LEADER || state.term !== this.term || state.cancelled || state.cid || !this.ready) {
      return
    }
    if (!this.admitted.has(state.to)) return
    if (state.retryTimer !== null) {
      return
    }
    const begin = state.nextIndex
    if (begin > this.seq) {
      return
    }
    const seqP = begin - 1n
    const requiredSeq = max(seqP, 0n)
    if (requiredSeq < this.log.begin) {
      state.cancelled = true
      this.warn(failure(`replication wants forgotten ${requiredSeq} have ${this.log.begin}`, Err.REPL_FORGOT))
      return
    }
    const termP = seqP < 0n ? -1n : this.log.termAt(seqP)
    if (seqP >= 0n && termP === null) {
      throw failure(`replication predecessor ${seqP} not found`, Err.LOG_CORRUPT)
    }
    const data = []
    let bytes = 0
    let rows = 0
    // Choose the page before reading payloads, allowing one oversized entry.
    for (const size of this.log.sizes(begin, this.opts.rpcMax)) {
      if (rows > 0 && bytes + size > this.opts.rpcMaxBytes) {
        break
      }
      bytes += size
      rows++
    }
    if (rows === 0) {
      throw failure('replication page is missing', Err.LOG_CORRUPT)
    }
    for (const record of this.log.iter(begin, { iterStepSize: rows })) {
      data.push(record)
      if (data.length >= rows) {
        break
      }
    }
    if (data.length === 0) {
      throw failure('replication page is missing', Err.LOG_CORRUPT)
    }
    const term = this.term
    const msg = {
      type: 'append',
      term,
      seqP,
      termP,
      commitSeq: this.commitSeq,
      data,
      repairRequired: false,
      runActive: this.runActive
    }
    const matched = seqP + BigInt(data.length)
    const onReply = (err, reply) => {
      this.executor.cancel(state.retryTimer)
      state.retryTimer = null
      state.cid = null
      if (this.state !== LEADER || this.term !== term || state.cancelled) {
        return
      }
      if (reply && reply.term !== term) {
        err = failure('node term different', Err.TERM_DIFF)
      }
      if (err) {
        this.warn(err)
        if (err.code === Err.REPL_FORGOT) {
          state.cancelled = true
          return
        }
        if (err.code === Err.REPL_BACKTRACK) {
          if (seqP < 0n) {
            state.cancelled = true
            this.warn(failure('genesis rejected', Err.RAFT_ILLEGAL))
            return
          }
          this.pongs.set(state.to, this.now)
          let next = begin - 1n
          if (reply?.term === term && util.isSeq(reply.logSeq)) {
            next = min(next, reply.logSeq + 1n)
          }
          state.nextIndex = min(state.nextIndex, next)
          this.executor.enqueue(() => this.replicate(state))
        } else {
          state.retryTimer = this.executor.after(this.retryms, () => {
            state.retryTimer = null
            this.replicate(state)
          })
        }
        return
      }
      this.pongs.set(state.to, this.now)
      state.matchIndex = max(state.matchIndex, matched)
      state.nextIndex = max(state.nextIndex, matched + 1n)
      this.replicated(state.to)
      this.checkCommit()
      this.executor.enqueue(() => this.replicate(state))
    }
    const validateReply = (reply) => {
      if (reply.type === 'err') {
        return true
      }
      if (reply.term < term) {
        return false
      }
      util.validate(util.schemas.nonnegativeSeq, reply.seq, 'append ACK seq')
      return true
    }
    const cid = this.request(state.to, msg, this.opts.appendTimeout, onReply, validateReply)
    state.cid = cid
    const retryInterval = this.opts.appendTimeout * 0.3
    state.retryTimer = this.executor.after(retryInterval,
      () => this.send(state.to, { ...msg, cid }), retryInterval)
  }

  appendRequest(from, msg) {
    const { cid, term, termP, seqP, commitSeq, data } = msg
    try {
      util.validate(util.raftSchemas.append, msg, 'append')
      if (data !== undefined && !util.isSeq(seqP + BigInt(data.length))) {
        throw failure('append sequence is illegal', Err.RPC_ILLEGAL)
      }
      if (data !== undefined && data.some((record) => record.term > term)) {
        throw failure('append entry term is illegal', Err.RPC_ILLEGAL)
      }
    } catch (err) {
      if (util.isCid(cid)) {
        this.rpcError(from, cid, err)
      } else {
        this.warn(Err.wrapError(err, null, `from ${from}: `))
      }
      return
    }
    if (term < this.term) {
      this.rpcError(from, cid, failure('term is lesser', Err.TERM_DIFF))
      return
    }
    if (this.run !== null && this.run !== msg.run) {
      this.fatal(failure('new leader replaces application run', Err.NOT_LEADER))
      return
    }
    this.advanceTerm(term, from)
    if (this.fatalError) return
    if (this.state !== FOLLOWER || this.leader !== from) {
      this.follower(from)
    }
    const needsRepair = msg.repairRequired || (this.run === null && msg.runActive)
    if (this.run === null) {
      if (needsRepair) {
        this.run = msg.run
        this.repairNeeded = true
      } else this.startRun(msg.run)
    }
    this.resetElection()
    if (needsRepair) {
      this.requireRepair(from, msg)
      return
    }
    if (this.repairNeeded) {
      this.requireRepair(from, msg)
      return
    }
    if (!this.ready) return
    this.runActive ||= msg.runActive
    if (msg.replCancelled) {
      this.replicationCancelled()
      return
    }
    let matched = this.seq === seqP && this.log.term === termP
    if (data !== undefined) {
      if (!matched) {
        if (this.log.begin > 0n && max(seqP, 0n) < this.log.begin) {
          const err = failure(`rx append wants forgotten ${seqP} have ${this.log.begin}`, Err.REPL_FORGOT)
          this.warn(err)
          this.rpcError(from, cid, err)
          return
        }
        const prev = this.log.termAt(seqP)
        if ((seqP >= 0n && prev === null) || (seqP < 0n ? -1n : prev) !== termP) {
          this.rpcError(from, cid, failure(`predecessor mismatch at ${seqP}`, Err.REPL_BACKTRACK), {
            logSeq: this.seq
          })
          return
        }
        let same = 0
        for (; same < data.length; same++) {
          const have = this.entry(seqP + 1n + BigInt(same))
          if (!have || have.term !== data[same].term || !have.entry.equals(data[same].entry)) {
            break
          }
        }
        if (same < data.length) {
          const trim = seqP + BigInt(same)
          if (trim < this.commitSeq) {
            throw failure(`rx append cannot trim committed ${this.commitSeq} to ${trim}`, Err.RAFT_ILLEGAL)
          }
          this.log.trim(trim)
          this.log.appendBatch(data.slice(same), trim + 1n)
        }
      } else {
        this.log.appendBatch(data, seqP + 1n)
      }
      matched = true
    }
    if (matched) this.advanceCommit(min(commitSeq, seqP + BigInt(data?.length ?? 0)))
    this.send(from, {
      type: 'ack',
      cid,
      term: this.term,
      seq: seqP + 1n,
      ready: !this.runActive
    })
  }

  advanceCommit(seq) {
    if (seq <= this.commitSeq) return
    const term = this.log.termAt(seq)
    if (term === null) {
      throw failure(`advance commit ${seq} not found`, Err.LOG_CORRUPT)
    }
    this.commitSeq = seq
    this.commitTerm = term
    this.event('commit', { seq })
    this.executor.enqueue(() => this.applyNextReady())
  }

  receiveCommit(from, msg) {
    try {
      util.validate(util.raftSchemas.commit, msg, 'commit')
    } catch (err) {
      this.warn(err)
      return
    }
    if (this.state === FOLLOWER && this.leader === from && msg.term === this.term &&
        this.ready && !this.repairNeeded && msg.seq === this.seq && this.log.term === msg.term) {
      this.advanceCommit(msg.seq)
    }
  }

  receive(from, message) {
    if (this.stopped || !this.nodes.includes(from) || from === this.id) {
      return true
    }
    try {
      util.validate(util.peerSchema, message, 'peer message')
    } catch (err) {
      this.warn(err)
      return true
    }
    if (!['vote_request', 'vote', 'append', 'err'].includes(message.type) && message.run !== this.run) return true
    if (message.type === 'ack' || message.type === 'err') {
      let waiting
      try {
        util.validate(util.raftSchemas.ack_err, message, 'ack_err')
        waiting = this.requests.get(message.cid)
        if (!waiting || waiting.to !== from || !waiting.validate(message)) {
          return true
        }
      } catch (err) {
        this.warn(Err.wrapError(err, null, `${message.type} from ${from}: `))
        return true
      }
      if (message.term > this.term) {
        this.advanceTerm(message.term, null, this.state === LEADER)
      }
      if (!this.requests.delete(message.cid)) {
        return true
      }
      this.executor.cancel(waiting.timer)
      this.executor.enqueue(() =>
        waiting.callback(message.type === 'err' ? errorFromWire(message) : null, message)
      )
    } else if (message.type === 'vote_request') {
      this.voteRequest(from, message)
    } else if (message.type === 'vote') {
      this.voteReply(from, message)
    } else if (message.type === 'append') {
      this.appendRequest(from, message)
    } else if (message.type === 'commit') {
      this.receiveCommit(from, message)
    } else {
      return false
    }
    return true
  }
}

export { RaftEngine, FOLLOWER, CANDIDATE, LEADER }
