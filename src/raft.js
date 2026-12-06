import * as Err from './error.js'
import * as util from './util.js'
import { errorToWire, errorFromWire } from './wire.js'

const FOLLOWER = 'follower'
const CANDIDATE = 'candidate'
const LEADER = 'leader'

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
    this.memberNonce = proc.memberNonce
    this.peerNonces = new Map()
    this.discoveries = new Map()
    this.peerChallenges = new Map()
    this.run = null
    this.ready = false
    this.repairNeeded = false
    this.established = false
    this.admitted = new Map()
    this.voteCid = null
    this.store = proc.store
    this.log = this.store.log
    this.executor = proc.executor
    this.random = proc.random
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

  send(to, message) {
    const cid = message.cid ?? this.random.cid()
    const toNonce = this.peerNonces.get(to) ?? null
    if (message.type === 'append') {
      message = { ...message, repairRequired: this.established && this.admitted.get(to) !== toNonce }
    }
    const request = this.requests.get(cid)
    if (request?.to === to) request.memberNonce = toNonce
    if (!request && (toNonce === null || message.type === 'vote_request') && message.type !== 'nonce') {
      const key = JSON.stringify([to, cid])
      const previous = this.discoveries.get(key)
      if (previous) this.executor.cancel(previous.timer)
      const timer = this.executor.after(this.rpcTimeout, () => this.discoveries.delete(key))
      this.discoveries.set(key, { to, message: { ...message, cid }, timer, memberNonce: toNonce })
    }
    this.output(to, {
      ...message,
      cid,
      from: this.id,
      memberNonce: this.memberNonce,
      toNonce,
      run: message.run ?? this.run
    })
  }

  learnPeer(from, memberNonce) {
    if (this.peerNonces.get(from) === memberNonce) return
    this.peerNonces.set(from, memberNonce)
    this.votes.delete(from)
    this.admitted.delete(from)
    // The discovery reply proves contact with this startup, not readiness or log progress.
    this.pongs.set(from, this.now)
    const state = this.replication.get(from)
    if (state) {
      this.executor.cancel(state.retryTimer)
      state.retryTimer = null
      state.cancelled = false
      state.matchIndex = -1n
      state.nextIndex = this.seq + 1n
    }
  }

  discover(from, message) {
    const challenge = this.peerChallenges.get(from)
    if (challenge?.cid === message.cid) {
      if (message.requestedNonce !== challenge.message.memberNonce) return
      this.executor.cancel(challenge.timer)
      this.peerChallenges.delete(from)
      const current = this.peerNonces.get(from) ?? null
      if (current !== challenge.memberNonce && current !== message.memberNonce) return
      this.learnPeer(from, message.memberNonce)
      if (challenge.message.memberNonce === message.memberNonce) {
        this.executor.enqueue(() => this.receive(from, challenge.message))
      }
      return
    }
    const key = JSON.stringify([from, message.cid])
    const waiting = this.discoveries.get(key) ?? this.requests.get(message.cid)
    const original = waiting?.message
    if (!original || waiting.to !== from || message.requestedNonce !== waiting.memberNonce) return
    if (original.type === 'vote_request' && (this.state !== CANDIDATE || original.cid !== this.voteCid))
      return
    const current = this.peerNonces.get(from) ?? null
    if (current !== waiting.memberNonce && current !== message.memberNonce) return
    if (this.discoveries.delete(key)) this.executor.cancel(waiting.timer)
    this.learnPeer(from, message.memberNonce)
    this.send(from, original)
  }

  confirmPeer(from, message) {
    if (this.peerNonces.get(from) === message.memberNonce) return true
    if (this.peerChallenges.has(from)) return false
    const cid = this.random.cid()
    const timer = this.executor.after(this.rpcTimeout, () => this.peerChallenges.delete(from))
    this.peerChallenges.set(from, { cid, timer, message, memberNonce: this.peerNonces.get(from) ?? null })
    this.output(from, {
      type: 'nonce_request',
      cid,
      from: this.id,
      memberNonce: this.memberNonce,
      toNonce: message.memberNonce,
      run: this.run
    })
    return false
  }

  startRun(run) {
    this.store.resetRun(run)
    this.log = this.store.log
    this.run = run
    this.commitSeq = this.appliedSeq = 0n
    this.ready = true
    this.established = false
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
    const cid = message.cid ?? this.random.cid()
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
    for (const { timer } of this.discoveries.values()) this.executor.cancel(timer)
    for (const { timer } of this.peerChallenges.values()) this.executor.cancel(timer)
    this.discoveries.clear()
    this.peerChallenges.clear()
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
      if (this.run !== null) {
        this.fatal(failure('follower lost its run', Err.NOT_LEADER))
        return
      }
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
    const wasLeader = this.state === LEADER
    this.state = FOLLOWER
    this.leader = leader
    this.cancelLeadership(failure('node not leader', Err.NOT_LEADER))
    this.pongs.clear()
    this.votes.clear()
    if (reset) {
      this.resetElection()
    }
    this.leaderChanged()
    if (wasLeader && this.run !== null) this.fatal(failure('leader lost its run', Err.NOT_LEADER))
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
    this.voteCid = this.random.cid()
    const message = { type: 'vote_request', cid: this.voteCid, term: this.term }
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
    const { term } = msg
    let valid = false
    try {
      util.validate(util.raftSchemas.voteRequest, msg, `vote_request from ${from}`)
      valid = true
    } catch (err) {
      this.warn(err)
    }
    let granted = false
    if (valid && term >= this.term) {
      const wasLeader = this.state === LEADER
      this.advanceTerm(term, null, wasLeader)
      // A new election starts a fresh application run. Old-run log length does not qualify votes.
      granted = !this.fatalError && (this.votedFor === null || this.votedFor === from)
      if (granted) {
        if (this.state !== FOLLOWER) {
          this.follower(null)
        }
        this.votedFor = from
        this.log.election(this.term, from)
        this.resetElection()
      }
    }
    this.send(from, {
      type: 'vote',
      cid: msg.cid,
      term: this.term,
      voteGranted: granted
    })
  }

  voteReply(from, msg) {
    try {
      util.validate(util.raftSchemas.vote, msg, `vote from ${from}`)
    } catch (err) {
      this.warn(err)
      return
    }
    if (this.advanceTerm(msg.term)) {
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
    this.startRun(this.memberNonce)
    this.admitted = new Map([[this.id, this.memberNonce]])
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
    this.log.appendBatch(entries.map((entry) => ({ entry })))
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
    for (const state of this.replication.values()) {
      if (state.cancelled || !this.admitted.has(state.to)) {
        this.heartbeatFollower(state)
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
      commitSeq: this.commitSeq,
      replCancelled: state.cancelled,
      repairRequired: this.established && this.admitted.get(state.to) !== this.peerNonces.get(state.to),
      established: this.established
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
        !this.established &&
        this.admitted.get(state.to) !== reply.memberNonce &&
        reply.ready === true
      ) {
        this.admitted.set(state.to, reply.memberNonce)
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
    if (this.admitted.get(state.to) !== this.peerNonces.get(state.to)) return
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
    for (const record of this.log.iter(begin, { iterStepSize: rows })) {
      data.push(record)
      if (data.length >= rows) {
        break
      }
    }
    const term = this.term
    const msg = {
      type: 'append',
      term,
      seqP,
      commitSeq: this.commitSeq,
      data,
      repairRequired: false,
      established: this.established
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
    const { cid, term, seqP, commitSeq, data } = msg
    try {
      util.validate(util.raftSchemas.append, msg, 'append')
      if (data !== undefined && !util.isSeq(seqP + BigInt(data.length))) {
        throw failure('append sequence is illegal', Err.RPC_ILLEGAL)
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
    if ((this.run !== null && this.run !== msg.run) || (this.state === LEADER && from !== this.id)) {
      this.fatal(failure('new leader replaces application run', Err.NOT_LEADER))
      return
    }
    this.advanceTerm(term, from)
    if (this.fatalError) return
    if (this.state !== FOLLOWER || this.leader !== from) {
      this.follower(from)
    }
    if (this.run === null) {
      if (msg.repairRequired) {
        this.run = msg.run
        this.repairNeeded = true
      } else this.startRun(msg.run)
    }
    this.resetElection()
    if (msg.repairRequired) {
      this.requireRepair(from, msg)
      return
    }
    if (this.repairNeeded) return
    if (!this.ready) return
    this.established ||= msg.established
    if (msg.replCancelled) {
      this.replicationCancelled()
      return
    }
    let matched = this.seq === seqP
    if (data !== undefined) {
      if (!matched) {
        if (this.log.begin > 0n && max(seqP, 0n) < this.log.begin) {
          const err = failure(`rx append wants forgotten ${seqP} have ${this.log.begin}`, Err.REPL_FORGOT)
          this.warn(err)
          this.rpcError(from, cid, err)
          return
        }
        if (seqP >= 0n && !this.entry(seqP)) {
          this.rpcError(from, cid, failure(`predecessor mismatch at ${seqP}`, Err.REPL_BACKTRACK), {
            logSeq: this.seq
          })
          return
        }
        let same = 0
        for (; same < data.length; same++) {
          const have = this.entry(seqP + 1n + BigInt(same))
          if (!have || !have.entry.equals(data[same].entry)) {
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
      ready: !this.established
    })
  }

  advanceCommit(seq) {
    if (seq <= this.commitSeq) return
    this.commitSeq = seq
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
        this.ready && !this.repairNeeded && msg.seq === this.seq) {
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
    if (message.toNonce !== this.memberNonce || message.type === 'nonce_request') {
      if (util.isCid(message.cid) && message.type !== 'nonce') {
        this.output(from, {
          type: 'nonce',
          cid: message.cid,
          from: this.id,
          memberNonce: this.memberNonce,
          toNonce: message.memberNonce,
          requestedNonce: message.toNonce,
          run: this.run
        })
      }
      return true
    }
    if (message.type === 'nonce') {
      this.discover(from, message)
      return true
    }
    if (!['vote_request', 'vote', 'append'].includes(message.type) && message.run !== this.run) return true
    if (!['ack', 'err', 'vote'].includes(message.type) && !this.confirmPeer(from, message)) return true
    if (message.type === 'ack' || message.type === 'err') {
      let waiting
      try {
        util.validate(util.raftSchemas.ack_err, message, 'ack_err')
        waiting = this.requests.get(message.cid)
        if (
          !waiting ||
          waiting.to !== from ||
          waiting.memberNonce !== message.memberNonce ||
          this.peerNonces.get(from) !== message.memberNonce ||
          !waiting.validate(message)
        ) {
          return true
        }
      } catch (err) {
        this.warn(Err.wrapError(err, null, `${message.type} from ${from}: `))
        return true
      }
      if (message.term > this.term) {
        this.advanceTerm(message.term)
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
      if (this.peerNonces.get(from) !== message.memberNonce) return true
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
