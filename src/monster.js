import { pack } from 'msgpackr'
import { RaftEngine, LEADER } from './raft.js'
import * as Err from './error.js'
import * as util from './util.js'
import * as utilm from './utilm.js'
import * as sql from './utils.js'
import { errorFromWire, errorToWire, maxFrameBytes } from './wire.js'
import { ProcClock } from './clock.js'

const MONSTER_OUTCOME = 'monster_outcome'
const MONSTER_OUTCOME_REQUEST = 'monster_outcome_request'

const PHASE_CMD = 'cmd'
const PHASE_DECISION = 'decision'
const PHASE_SYNC = 'sync'

const failure = (message, code) => new Err.ErrorWithCode(message, code)

// Monster's pending operations are resumed only by later executor inputs.
class MonsterEngine extends RaftEngine {
  constructor(proc, opts = {}) {
    super(proc, opts)
    const meta = this.store.load()
    this.repairState = Number(meta.repair_state)
    this.pendingCommand =
      meta.pending_cmd_seq === null
        ? null
        : {
            cmdSeq: meta.pending_cmd_seq,
            localDigest: utilm.asBuffer(meta.applied_local_digest),
            values: null
          }
    this.keep = utilm.normalizeKeepOptions(this.opts)
    this.failedReports = new Set()
    this.decisionTimer = null
    this.pendingApply = null
    this.reports = new Map()
    this.commands = []
    this.leaderCommand = null
    this.reportTimer = null
    this.draining = false
    this.drainRequests = []
    this.fatalError = null
    this.tickCount = 0n
    this.monoNs = 0n
    this.maxCommands = util.envPositiveInt('XT_MAX_COMMANDS', 1_024)
    this.maxRequests = util.envPositiveInt('XT_MAX_REQUESTS', 1_024)
    this._forwarded = 0
    this.clock = new ProcClock(this)
  }

  stop() {
    this._forwarded = 0
    this.clock?.reset()
    super.stop()
  }

  change() {
    super.change()
    if (!this.stopped && this.fatalError === null && this.lastChange !== null) {
      this.clock.onStatus(this.lastChange, this.monoNs)
    }
  }

  submitSample(data) {
    if (this.stopped || this.fatalError !== null) { return }
    this.clock.sample(data, this.monoNs)
  }

  readyChanged() {
    if (this.state === LEADER) {
      for (const state of this.replication.values()) this.heartbeatFollower(state)
      this.pumpLeader()
    }
  }

  repairError(state = this.repairState) {
    if (state !== Err.REPAIR_NO_QUORUM && state !== Err.REPAIR_OUTSIDE && state !== Err.REPAIR_NO_REPL) {
      throw failure('repair state is illegal', Err.MONSTER_ILLEGAL)
    }
    return failure('repair required', state)
  }

  available() {
    if (this.repairState !== Err.REPAIR_NONE) {
      throw this.repairError()
    }
    if (this.repairNeeded) {
      throw failure('node needs repair', Err.NO_LEADER)
    }
    if (this.draining) {
      throw failure('commands are draining', Err.DRAINING)
    }
  }

  fatal(err) {
    if (this.fatalError) {
      return
    }
    this.fatalError = err
    this.executor.clear()
  }

  writeOne(query, args, context) {
    try {
      if (this.store.db.prepare(query).run(...args).changes !== 1n) {
        throw failure('update count not one', Err.SQLITE_ERROR)
      }
    } catch (err) {
      throw Err.wrapError(err, Err.SQLITE_ERROR, `DB1 ${context} `)
    }
  }

  advanceApplied(seq, hash) {
    this.writeOne(
      `UPDATE monsterft_meta SET applied_seq = ?, applied_entry_hash = ?
      WHERE id = 1`,
      [seq, hash],
      'advance applied'
    )
    this.appliedSeq = seq
  }

  prune() {
    if (this.keep === null || this.log.begin < 0n || this.pendingCommand !== null) {
      return
    }
    if (this.appliedSeq - this.log.begin + 1n < this.keep.trigger) {
      return
    }
    try {
      // The checkpoint and this deletion commit in the same DB1 transaction.
      this.store.db.prepare('DELETE FROM raft_log WHERE seq < ?').run(this.appliedSeq - this.keep.target + 1n)
      this.log.readHead()
    } catch (err) {
      const code = err instanceof Err.ErrorWithCode ? err.code : Err.SQLITE_ERROR
      throw Err.wrapError(err, code, 'DB1 retention ')
    }
  }

  start(wasmId) {
    this.wasmId = wasmId
    this.ramHash = util.asBuffer(wasmId.ramHash)
    if (this.repairState !== Err.REPAIR_NONE) {
      this.fatal(this.repairError())
      return
    }
    this.prune()
    super.start()
  }

  reply(request, err, cmdSeq, outcomes) {
    if (!request || request.replied) {
      return
    }
    request.replied = true
    const message = err
      ? {
          type: 'err',
          term: this.term,
          ...errorToWire(err, false)
        }
      : { type: 'ack', term: this.term, run: this.run, cmdSeq, results: outcomes }
    if (request.to === 'gate') {
      this.output('gate', { ...message, clientId: request.clientId })
    } else {
      this.send(request.to, { ...message, cid: request.cid })
    }
  }

  protocolFailure(leaderCommand, err) {
    if (this.leaderCommand !== leaderCommand) {
      return
    }
    if (leaderCommand.request?.replied || !leaderCommand.request) {
      this.warn(err)
    }
    this.reply(leaderCommand.request, err)
    if (this.state === LEADER && this.term === leaderCommand.term) {
      this.follower()
    }
  }

  replicationCancelled() {
    this.writeOne(
      `UPDATE monsterft_meta SET repair_state = ${Err.REPAIR_NO_REPL} WHERE id = 1`,
      [],
      'write repair'
    )
    this.repairState = Err.REPAIR_NO_REPL
    this.fatal(this.repairError())
  }

  finishDrain() {
    if (!this.draining || this.pendingApply !== null || this.pendingCommand !== null) {
      return false
    }
    for (const clientId of this.drainRequests.splice(0)) {
      this.output('gate', { type: 'ack', clientId })
    }
    return true
  }

  drain(clientId) {
    this.draining = true
    this.drainRequests.push(clientId)
    for (const request of this.commands.splice(0)) {
      this.reply(request, failure('commands are draining', Err.DRAINING))
    }
    this.finishDrain()
  }

  execute(seq, hash, entry) {
    const cid = this.nextLocalCid()
    // Reports belong to this execution, including any received before Apply finishes.
    this.reports.clear()
    this.failedReports.clear()
    this.pendingApply = {
      cid,
      run: this.run,
      seq,
      hash,
      tickCount: this.tickCount,
      count: entry.items.length
    }
    this.output('apply', {
      type: 'execute',
      cid,
      run: this.run,
      tickCount: this.tickCount,
      seq,
      entryHash: hash,
      items: entry.items,
      matchIndex: entry.matchIndex
    })
  }

  nextCommand() {
    if (this.draining) {
      return null
    }
    return this.commands.shift() ?? null
  }

  syncAgrees(entry, digest) {
    if (!entry.quorum) {
      return false
    }
    const matches = utilm.asBuffer(digest).equals(utilm.asBuffer(entry.digest))
    if (entry.agree.includes(this.id) && !matches) {
      throw failure('SYNC agree contradicts local digest', Err.MONSTER_CORRUPT)
    }
    if (entry.disagree.includes(this.id) && matches) {
      throw failure('SYNC disagree contradicts local digest', Err.MONSTER_CORRUPT)
    }
    return matches
  }

  writeCommandDecision(entry, seq, hash, repair) {
    this.writeOne(
      `UPDATE monsterft_meta SET pending_cmd_seq = NULL,
      applied_seq = ?, applied_entry_hash = ?, repair_state = ?
      WHERE id = 1 AND pending_cmd_seq = ?`,
      [seq, hash, repair, entry.cmdSeq],
      'write CMD decision'
    )
  }

  applySync(entry, seq, hash) {
    const { agree, disagree } = utilm.validateSyncEntry(this, entry)
    const command = this.pendingCommand
    if (command === null || command.cmdSeq !== entry.cmdSeq) {
      throw failure('SYNC entry is missing CMD', Err.MONSTER_CORRUPT)
    }
    const repair = !entry.quorum
      ? Err.REPAIR_NO_QUORUM
      : this.syncAgrees(entry, command.localDigest)
        ? Err.REPAIR_NONE
        : Err.REPAIR_OUTSIDE
    this.writeCommandDecision(entry, seq, hash, repair)
    this.pendingCommand = null
    this.appliedSeq = seq
    this.repairState = repair
    this.reports.clear()
    this.failedReports.clear()
    const values = repair === Err.REPAIR_NONE ? (command.values ?? null) : null
    this.event('sync', { cmdSeq: entry.cmdSeq, syncSeq: seq, quorum: entry.quorum, agree, disagree, values })
    if (repair !== Err.REPAIR_NONE) {
      this.fatal(this.repairError())
    }
  }

  rememberReport(from, digest) {
    if (!this.reports.has(from) && !this.failedReports.has(from)) {
      this.reports.set(from, utilm.asBuffer(digest))
    }
    if (this.leaderCommand?.phase === PHASE_DECISION) {
      this.executor.enqueue(() => this.decide())
    }
  }

  announceOutcome() {
    const command = this.pendingCommand
    if (!command) {
      return
    }
    if (this.state === LEADER) {
      this.rememberReport(this.id, command.localDigest)
    } else if (this.leader !== null) {
      this.send(this.leader, { type: MONSTER_OUTCOME, cmdSeq: command.cmdSeq, digest: command.localDigest })
    }
  }

  appendCommand(request, sync = null) {
    const entries = sync === null ? [] : [pack(sync)]
    const leaderCommand = { term: this.term, request, cmdSeq: null, outcomes: null, phase: PHASE_CMD }
    this.leaderCommand = leaderCommand
    const previousSeq = this.seq + BigInt(entries.length)
    const matchIndex = this.nodes.map((id) =>
      id === this.id ? previousSeq : (this.replication.get(id)?.matchIndex ?? -1n)
    )
    entries.push(pack({ type: 'cmd', items: request.items, matchIndex }))
    this.runActive = true
    leaderCommand.cmdSeq = this.appendEntries(entries, (err) => {
      if (err) {
        this.protocolFailure(leaderCommand, err)
      } else {
        this.pumpLeader()
      }
    })
  }

  decide() {
    const command = this.leaderCommand
    if (!command || command.phase !== PHASE_DECISION || this.state !== LEADER || command.term !== this.term)
      return
    const local = this.pendingCommand.localDigest
    const agree = [...this.reports]
      .filter(([, digest]) => digest.equals(local))
      .map(([id]) => id)
      .sort()
    const disagree = [...this.reports].filter(([, digest]) => !digest.equals(local)).map(([id]) => id)
    disagree.push(...this.failedReports)
    disagree.sort()
    const missing = this.nodes.length - this.reports.size - this.failedReports.size
    if (agree.length < this.quorum) {
      if (agree.length + missing < this.quorum) {
        this.fatal(this.repairError(Err.REPAIR_NO_QUORUM))
      }
      return
    }
    this.executor.cancel(this.reportTimer)
    this.executor.cancel(this.decisionTimer)
    this.reportTimer = this.decisionTimer = null
    const sync = { type: 'sync', cmdSeq: command.cmdSeq, quorum: true, digest: local, agree, disagree }
    this.reply(command.request, null, command.cmdSeq, command.outcomes)
    const next = this.nextCommand(this.pendingCommand)
    if (next) {
      this.appendCommand(next, sync)
      return
    }
    command.phase = PHASE_SYNC
    command.syncSeq = null
    command.syncSeq = this.appendEntry(pack(sync), (err) => {
      if (err) this.protocolFailure(command, err)
      else this.pumpLeader()
    })
  }

  awaitDecision() {
    this.rememberReport(this.id, this.pendingCommand.localDigest)
    this.decide()
    if (this.leaderCommand?.phase !== PHASE_DECISION) {
      return
    }
    const ask = () => {
      if (this.state !== LEADER || this.leaderCommand?.phase !== PHASE_DECISION) {
        return
      }
      for (const to of this.nodes) {
        if (to !== this.id && !this.reports.has(to)) {
          this.send(to, { type: MONSTER_OUTCOME_REQUEST, cmdSeq: this.leaderCommand.cmdSeq })
        }
      }
    }
    // An inherited CMD has no caller; its followers may have already announced.
    if (!this.leaderCommand.request) {
      ask()
    }
    this.executor.cancel(this.reportTimer)
    this.reportTimer = this.executor.after(this.retryms, ask, this.retryms)
    this.executor.cancel(this.decisionTimer)
    this.decisionTimer = this.executor.after(this.opts.appendTimeout, () => {
      if (this.leaderCommand?.phase === PHASE_DECISION)
        this.fatal(failure('command outcome timeout', Err.REPAIR_OUTCOME_TIMEOUT))
    })
  }

  leaderChanged() {
    if (!this.commands) {
      return
    }
    if (this.state !== LEADER || (this.leaderCommand && this.leaderCommand.term !== this.term)) {
      const err = failure('node not leader', Err.NOT_LEADER)
      this.executor.cancel(this.reportTimer)
      this.executor.cancel(this.decisionTimer)
      this.reportTimer = null
      this.decisionTimer = null
      this.reply(this.leaderCommand?.request, err)
      this.leaderCommand = null
      for (const request of this.commands.splice(0)) {
        this.reply(request, err)
      }
      return
    }
    this.executor.enqueue(() => this.pumpLeader())
  }

  pumpLeader() {
    if (this.stopped || this.fatalError || this.state !== LEADER || !this.ready || this.repairNeeded) {
      return
    }
    if (!this.runActive && this.admitted.size < this.quorum) return
    if (this.leaderCommand) {
      if (this.leaderCommand.term !== this.term) {
        return
      }
      if (
        this.leaderCommand.phase === PHASE_CMD &&
        this.pendingCommand?.cmdSeq === this.leaderCommand.cmdSeq
      ) {
        this.leaderCommand.phase = PHASE_DECISION
        this.awaitDecision()
      } else if (
        this.leaderCommand.phase === PHASE_SYNC &&
        this.leaderCommand.syncSeq !== null &&
        this.appliedSeq >= this.leaderCommand.syncSeq
      ) {
        this.leaderCommand = null
        this.pumpLeader()
      }
      return
    }
    if (this.commitTerm !== this.term || this.appliedSeq < this.commitSeq || this.pendingApply) {
      return
    }
    if (this.repairState !== Err.REPAIR_NONE) {
      for (const request of this.commands.splice(0)) {
        this.reply(request, this.repairError())
      }
      return
    }
    if (this.pendingCommand !== null) {
      this.leaderCommand = {
        term: this.term,
        cmdSeq: this.pendingCommand.cmdSeq,
        request: null,
        phase: PHASE_DECISION
      }
      this.awaitDecision()
      return
    }
    if (this.finishDrain()) {
      return
    }
    const command = this.nextCommand()
    if (!command) {
      return
    }
    this.appendCommand(command)
  }

  applyBlocked() {
    return false
  }
  applyControl() {
    return false
  }

  applyNextReady() {
    if (
      this.stopped ||
      this.fatalError ||
      !this.ready ||
      this.repairNeeded ||
      this.pendingApply !== null ||
      this.applyBlocked()
    ) {
      return
    }
    while (this.appliedSeq < this.commitSeq) {
      const seq = this.appliedSeq + 1n
      const record = this.entry(seq)
      if (!record) {
        throw failure(`apply entry ${seq} not found`, Err.MONSTER_CORRUPT)
      }
      const hash = utilm.digestEntry(this.run, seq, record.entry)
      if (record.entry.length === 0) {
        this.advanceApplied(seq, hash)
      } else {
        const entry = utilm.decodeEntry(record.entry)
        if (this.applyControl(record, seq, hash, entry)) {
          return
        }
        if (entry.type === 'cmd') {
          if (this.draining) {
            this.finishDrain()
            return
          }
          if (this.repairState !== Err.REPAIR_NONE) {
            this.fatal(this.repairError())
            return
          }
          utilm.validateCmdEntry(this, entry, seq)
          if (this.pendingCommand !== null) {
            throw failure('CMD entry while another CMD is pending', Err.MONSTER_CORRUPT)
          }
          this.execute(seq, hash, entry)
          return
        }
        this.applySync(entry, seq, hash)
        if (this.fatalError) {
          return
        }
      }
      this.prune()
      if (this.finishDrain()) {
        return
      }
    }
    this.pumpLeader()
    this.finishDrain()
  }

  recordApply(receipt, outcomes) {
    sql.copyApplyInto(this.store.db, receipt)
  }

  receiveApply(reply) {
    const pending = this.pendingApply
    if (!pending || reply.cid !== pending.cid || reply.tickCount !== pending.tickCount) {
      throw failure('Apply reply has no matching request', Err.MONSTER_ILLEGAL)
    }
    if (reply.type === 'err') {
      const error = errorFromWire(reply.error ?? reply)
      if (this.state !== LEADER && this.leader !== null) {
        this.send(this.leader, { type: 'monster_trap', cmdSeq: pending.seq })
      }
      this.fatal(error)
      return
    }
    const receipt = sql.validateReceipt(reply.receipt)
    if (receipt.seq !== pending.seq) {
      throw failure('Apply receipt sequence does not match execution', Err.MONSTER_ILLEGAL)
    }
    if (!utilm.asBuffer(receipt.entry_hash).equals(pending.hash)) {
      throw failure('Apply receipt entry hash does not match execution', Err.MONSTER_ILLEGAL)
    }
    util.validate(utilm.monsterSchemas.outcomes, reply.outcomes, 'Apply outcomes', Err.RPC_ILLEGAL)
    if (reply.outcomes.length !== pending.count) {
      throw failure('Apply outcome count does not match execution', Err.MONSTER_ILLEGAL)
    }
    util.validate(util.schemas.hash, reply.ramHash, 'Apply RAM hash')
    const ramHash = util.asBuffer(reply.ramHash)
    const expected = utilm.digestCmd(pending.run, receipt.seq, util.asBuffer(this.wasmId.moduleHash), ramHash, reply.outcomes)
    if (!utilm.asBuffer(receipt.local_digest).equals(expected)) {
      throw failure('Apply receipt digest does not match execution outcomes', Err.MONSTER_ILLEGAL)
    }
    this.ramHash = ramHash
    this.recordApply(receipt, reply.outcomes)
    this.appliedSeq = receipt.seq
    this.pendingApply = null
    this.pendingCommand = {
      cmdSeq: receipt.seq,
      localDigest: utilm.asBuffer(receipt.local_digest),
      values: reply.outcomes.map(([, value]) => utilm.asBuffer(value))
    }
    if (this.leaderCommand?.cmdSeq === receipt.seq) {
      this.leaderCommand.outcomes = reply.outcomes
    }
    this.event('cmd', { cmdSeq: receipt.seq, cmdCount: pending.count })
    this.announceOutcome()
    this.prune()
    this.applyNextReady()
  }

  submit(clientId, items) {
    const request = { to: 'gate', clientId, items, replied: false }
    try {
      this.available()
      if (utilm.commandBytes(items, this.nodes) > maxFrameBytes()) {
        throw failure('command items are illegal', Err.RPC_ILLEGAL)
      }
      if (this.state !== LEADER && this.leader === null) {
        throw failure('forward no leader', Err.NO_LEADER)
      }
    } catch (err) {
      this.reply(request, err)
      return
    }
    if (this.state === LEADER) {
      if (this.commands.length >= this.maxCommands) {
        this.reply(request, failure('leader command queue is full', Err.SEND_ERROR))
        return
      }
      this.commands.push(request)
      this.pumpLeader()
    } else {
      if (this._forwarded >= this.maxRequests) {
        this.reply(request, failure('forwarded command request queue is full', Err.SEND_ERROR))
        return
      }
      this._forwarded++
      let settled = false
      const onReply = (err, reply) => {
        if (!settled) { settled = true; this._forwarded = Math.max(0, this._forwarded - 1) }
        if (err) {
          // This stack came from another node.
          if (!request.replied) {
            request.replied = true
            this.output('gate', {
              type: 'err',
              clientId: request.clientId,
              ...errorToWire(err, typeof reply?.stack === 'string')
            })
          }
        } else {
          this.reply(request, null, reply.cmdSeq, reply.results)
        }
      }
      const validateReply = (reply) => {
        if (reply.type === 'err') {
          return true
        }
        utilm.validateCommandResult(reply, items.length, Err.RPC_ILLEGAL)
        return true
      }
      this.request(
        this.leader,
        { type: 'fwd_cmd', term: this.term, items },
        this.opts.appendTimeout,
        onReply,
        validateReply,
        failure('fwd_cmd timeout', Err.APPEND_TIMEOUT)
      )
    }
  }

  receiveControl() {
    return false
  }

  receive(from, msg) {
    if (super.receive(from, msg)) {
      return
    }
    if (this.receiveControl(from, msg)) return
    if (msg.type === 'fwd_cmd') {
      if (!util.isCid(msg.cid)) {
        this.warn(failure(`fwd_cmd from ${from} cid is illegal`, Err.RPC_ILLEGAL))
        return
      }
      const request = { to: from, cid: msg.cid, items: msg.items, replied: false }
      try {
        util.validate(utilm.monsterSchemas.forwarded, msg, 'forward CMD')
        if (utilm.commandBytes(msg.items, this.nodes) > maxFrameBytes()) {
          throw failure('forward CMD illegal', Err.RPC_ILLEGAL)
        }
        if (this.state !== LEADER) {
          throw failure('node not leader', Err.NOT_LEADER)
        }
        if (msg.term !== this.term) {
          throw failure('node term different', Err.TERM_DIFF)
        }
        this.available()
        if (this.commands.length >= this.maxCommands) {
          throw failure('leader command queue is full', Err.SEND_ERROR)
        }
      } catch (err) {
        this.reply(request, err)
        this.warn(err)
        return
      }
      this.commands.push(request)
      this.pumpLeader()
    } else if (msg.type === MONSTER_OUTCOME_REQUEST) {
      try {
        utilm.validateOutcomeRequestMsg(msg)
      } catch (err) {
        this.warn(err)
        return
      }
      if (this.pendingCommand?.cmdSeq === msg.cmdSeq) {
        this.send(from, {
          type: MONSTER_OUTCOME,
          cmdSeq: msg.cmdSeq,
          digest: this.pendingCommand.localDigest
        })
      }
    } else if (msg.type === 'monster_trap') {
      if (this.state === LEADER && this.leaderCommand?.cmdSeq === msg.cmdSeq && !this.reports.has(from)) {
        this.failedReports.add(from)
        this.decide()
      }
    } else if (msg.type === MONSTER_OUTCOME) {
      try {
        utilm.validateOutcomeMsg(msg)
      } catch (err) {
        this.warn(err)
        return
      }
      if (
        this.state === LEADER &&
        (this.pendingCommand?.cmdSeq === msg.cmdSeq || this.pendingApply?.seq === msg.cmdSeq)
      ) {
        this.rememberReport(from, msg.digest)
      }
    } else if (msg.type === 'clock_req') {
      this.clock.onClockReq(from, msg, this.monoNs, this.now)
    } else if (msg.type === 'clock_res') {
      this.clock.onClockRes(from, msg, this.monoNs)
    } else {
      this.warn(failure(`unknown message type '${msg.type}' from ${from}`, Err.RPC_ILLEGAL))
    }
  }
}

export { MonsterEngine }
