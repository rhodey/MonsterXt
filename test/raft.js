import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

test('election replies use the current request CID and vote requests carry log position', t => {
  const f = engines()
  try {
    const held = []
    f.drop = item => {
      if (item.to === 'a' && item.message.type === 'vote') {
        held.push(item)
        return true
      }
      return false
    }
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const candidate = f.nodes.get('a').engine
    const vote = held.find(item => item.message.voteGranted)
    t.ok(vote, 'a peer granted the election request')
    for (const { message } of f.history.filter(item => item.message.type === 'vote_request')) {
      t.equal(message.termP, -1n, 'fresh vote_request carries empty log termP')
      t.equal(message.seqP, -1n, 'fresh vote_request carries empty log seqP')
    }
    for (const { message } of f.history.filter(item => item.message.type === 'vote')) {
      t.notOk('termP' in message || 'seqP' in message, 'vote replies match by CID without log fields')
    }
    f.input('a', engine => engine.receive(vote.from, { ...vote.message, cid: vote.message.cid + 99n }))
    t.equal(candidate.state, 'candidate', 'a reply for another request cannot elect the candidate')
    t.equal(candidate.votes.size, 1, 'unrelated reply contributes no vote')
    f.input('a', engine => engine.receive(vote.from, vote.message))
    t.equal(candidate.state, 'leader', 'the current election reply supplies the quorum')
  } finally { f.close() }
  t.end()
})

test('commands use boot readiness and wait for a readiness quorum', t => {
  const f = engines()
  try {
    let holdReadiness = true
    f.drop = item => {
      return holdReadiness && item.to === 'a' && item.message.type === 'ack' && item.message.ready === true
    }
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const a = f.nodes.get('a')
    t.equal(a.engine.state, 'leader')
    t.ok(a.engine.ready, 'the leader uses its boot-time initialization')
    t.ok(['b', 'c'].every(id => f.nodes.get(id).engine.ready), 'followers use their boot-time initialization')
    t.notOk(f.history.some(item => item.to === 'apply'), 'joining a run sends no Apply setup request')
    f.submit('a', [7])
    t.equal(a.calls.length, 0)
    t.equal(a.engine.admitted.size, 1, 'peer readiness ACKs are still withheld')
    t.equal(a.engine.seq, 0n, 'local readiness alone cannot append the first CMD')
    holdReadiness = false
    f.until(() => a.engine.appliedSeq >= 2n)
    t.equal(a.memory.readUInt32LE(), 7, 'readiness quorum releases the queued command')
    t.equal(a.calls.length, 1, 'command executes once')
  } finally { f.close() }
  t.end()
})

test('replication preserves gaps, overlapping retries and committed bytes with entry terms', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const { engine, proc } = f.leader()
    const peer = [...f.nodes.keys()].find(id => id !== proc.id)
    const follower = f.nodes.get(peer)
    f.drop = item => item.to === peer && item.message.type === 'append' && item.message.data !== undefined
    f.submit(proc.id, [11])
    f.until(() => engine.appliedSeq === 2n)
    const sent = f.history.find(item => item.to === peer && item.message.type === 'append' && item.message.data)
    const records = [...engine.log.iter(1n)]
    const append = { ...sent.message, commitSeq: 2n }
    t.equal(follower.engine.seq, 0n, 'follower missed the data while the other members committed')
    t.equal(append.termP, 0n, 'append carries predecessor term')
    t.ok(records.every(record => record.term === engine.term), 'stored and replicated entries carry leader term')

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 1n, termP: records[0].term, data: [records[1]] }))
    t.ok(f.queue.some(item => item.from === peer && item.message.code === Err.REPL_BACKTRACK),
      'a missing predecessor requests backtracking')
    t.equal(follower.engine.seq, 0n, 'a gap does not extend the log')

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, termP: 0n, data: [records[0]] }))
    t.equal(follower.engine.seq, 1n)
    t.equal(follower.engine.commitSeq, 1n, 'commit is bounded by the received range')
    f.flush()
    t.equal(follower.calls.length, 1)

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, termP: 0n, data: records }))
    f.flush()
    t.equal(follower.engine.appliedSeq, 2n, 'overlapping retry installs the missing suffix')
    t.equal(follower.memory.readUInt32LE(), 11)
    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, termP: 0n, data: records }))
    f.flush()
    t.equal(follower.calls.length, 1, 'duplicate committed input is not applied again')

    t.throws(() => f.input(peer, target => target.receive(proc.id, {
      ...append, seqP: 0n, termP: 0n, data: [{ term: records[0].term, entry: Buffer.from('different committed bytes') }]
    })), error => error.code === Err.RAFT_ILLEGAL, 'overlap cannot replace a committed entry')
    t.deepEqual(follower.engine.entry(1n), records[0], 'committed bytes are retained')
  } finally { f.close() }
  t.end()
})

test('fresh candidates retry elections without joining a run', t => {
  const f = engines()
  try {
    f.drop = () => true
    f.tick(180)
    const candidate = f.nodes.get('b').engine
    const term = candidate.term
    t.equal(candidate.state, 'candidate')
    f.tick(180)
    t.ok(candidate.term > term, 'an unsuccessful fresh candidate may campaign again')
    t.equal(candidate.run, null)
    t.equal(candidate.fatalError, null)
  } finally { f.close() }
  t.end()
})

for (const advanceTerm of [false, true]) {
  test(`an attached follower campaigns on the same run without disturbing pending Apply (advance term: ${advanceTerm})`, t => {
    const f = engines()
    try {
      f.input('a', engine => engine.voteSelf())
      f.flush()
      f.drop = item => item.to === 'apply' && item.from === 'b'
      f.submit('a', [9])
      const follower = f.nodes.get('b')
      const pending = follower.engine.pendingApply
      const run = follower.engine.run
      t.ok(pending, 'Apply work is outstanding when contact is lost')
      if (advanceTerm) f.input('b', engine => engine.advanceTerm(engine.term + 1n))
      const term = follower.engine.term
      const start = f.history.length
      f.drop = item => item.to === 'b' || item.from === 'b'
      f.tick(180)
      t.equal(follower.engine.fatalError, null, 'follower stays alive on its run')
      t.equal(follower.engine.term, term + 1n, 'election expiry starts a new term on the same run')
      t.equal(follower.engine.run, run, 'the startup retains its original run')
      t.equal(follower.engine.pendingApply, pending, 'outstanding Apply work is preserved')
      t.ok(f.history.slice(start).some(item => item.from === 'b' && item.message.type === 'vote_request' && item.message.run === run),
        'the attached follower campaigns for the same run')
    } finally { f.close() }
    t.end()
  })
}

test('a repairing target supplies an election vote to a fresh candidate before its repair deadline', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    f.submit('a', [4])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const target = f.restart('c')
    f.drop = item => item.from === 'c' && item.to === 'gate' && item.message.type === 'repair_install'
    f.until(() => f.history.some(item => item.from === 'c' && item.message.type === 'repair_install'))
    t.ok(target.engine.repairNeeded, 'installation remains unfinished')
    const oldTerm = target.engine.term
    const oldRun = target.engine.run
    f.drop = item => item.from === 'a' || item.to === 'a' ||
      (item.from === 'b' && item.to === 'c' && item.message.type === 'append')
    const candidate = f.restart('b')
    f.input('b', engine => engine.advanceTerm(oldTerm))
    f.until(() => candidate.engine.state === 'leader', 50)
    t.ok(candidate.engine.term > oldTerm, 'the fresh candidate advances beyond the old run term')
    t.ok(target.engine.repairNeeded, 'granting a vote does not finish repair')
    t.equal(target.engine.run, oldRun)
    t.equal(target.proc.store.log.elec.votedFor, 'b', 'the target persists its election vote')
    t.equal(target.proc.store.log.elec.term, candidate.engine.term)
    t.equal(target.engine.fatalError, null, 'the target voted without waiting for the repair deadline')
    f.input('c', engine => engine.voteRequest('a', {
      type: 'vote_request', cid: 999n, term: candidate.engine.term, termP: -1n, seqP: -1n, run: null
    }))
    t.ok(f.queue.some(item => item.from === 'c' && item.to === 'a' &&
      item.message.type === 'vote' && item.message.voteGranted === false),
    'a second candidate cannot obtain a vote in the same term')
    f.input('c', engine => engine.voteSelf())
    t.equal(target.engine.state, 'follower', 'the repairing target cannot campaign')
    f.drop = item => item.from === 'a' || item.to === 'a'
    f.until(() => target.engine.fatalError)
    t.equal(target.engine.fatalError.code, Err.NOT_LEADER, 'the replacement run ends the old repair')
  } finally { f.close() }
  t.end()
})

test('leader accepts higher-term err reply from a peer with null or different run', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const leader = f.nodes.get('a').engine
    t.equal(leader.state, 'leader')
    const oldTerm = leader.term
    f.input('a', engine => engine.heartbeat())
    const beat = f.queue.find(item => item.from === 'a' && item.to === 'b' && item.message.type === 'append')
    t.ok(beat, 'leader emits heartbeat append')
    f.input('a', engine => engine.receive('b', {
      type: 'err',
      from: 'b',
      run: null,
      cid: beat.message.cid,
      term: oldTerm + 1n,
      error: 'term is lesser',
      code: Err.TERM_DIFF,
      sqlCode: null
    }))
    t.equal(leader.term, oldTerm + 1n, 'leader advances term from null-run err reply')
    t.equal(leader.state, 'follower', 'leader steps down immediately without fencing')
    t.equal(leader.fatalError, null, 'leader preserves its run on step-down')
  } finally { f.close() }
  t.end()
})

test('vote_request missing cid warns without replying or consuming a cid', t => {
  const f = engines()
  try {
    const node = f.nodes.get('b')
    const cidBefore = node.engine.nextCid
    const warnsBefore = f.diagnostics.filter(d => d.id === 'b' && d.type === 'warn').length
    f.queue.length = 0
    f.input('b', engine => engine.receive('a', {
      type: 'vote_request',
      from: 'a',
      run: null,
      term: 1n
    }))
    t.equal(f.diagnostics.filter(d => d.id === 'b' && d.type === 'warn').length, warnsBefore + 1,
      'malformed vote_request emits a warning')
    t.equal(f.queue.filter(item => item.from === 'b' && item.message.type === 'vote').length, 0,
      'no bogus vote reply is sent when cid is missing')
    t.equal(node.engine.nextCid, cidBefore, 'nextCid is not consumed')
  } finally { f.close() }
  t.end()
})

test('mid-CMD leader crash: surviving leader inherits pendingCommand, commits noop + SYNC, and preserves WASM RAM', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const run = f.nodes.get('a').engine.run
    // Hold monster_outcome from b and c so leader a cannot write SYNC before dying.
    f.drop = item => item.to === 'a' && item.message.type === 'monster_outcome'
    f.submit('a', [15])
    f.until(() => f.nodes.get('b').engine.pendingCommand?.cmdSeq === 1n &&
      f.nodes.get('c').engine.pendingCommand?.cmdSeq === 1n)
    // Kill/isolate leader a before SYNC is ever appended.
    f.drop = item => item.from === 'a' || item.to === 'a'
    f.until(() => {
      const l = f.leader()
      return l && l.proc.id !== 'a' && l.engine.pendingCommand === null && l.engine.appliedSeq >= 3n
    }, 60)
    const nextLeader = f.leader()
    t.equal(nextLeader.engine.run, run, 'new leader continues the same run')
    t.equal(nextLeader.memory.readUInt32LE(), 15, 'inherited CMD state preserved')
    f.submit(nextLeader.proc.id, [10])
    f.until(() => f.nodes.get('b').memory.readUInt32LE() === 25 &&
      f.nodes.get('c').memory.readUInt32LE() === 25)
    t.equal(f.nodes.get('b').engine.run, run)
    t.equal(f.nodes.get('c').engine.run, run)
    // Reconnect old leader a (partition heals): steps down and catches up on the same run!
    f.drop = () => false
    f.until(() => f.nodes.get('a').memory.readUInt32LE() === 25, 60)
    t.equal(f.nodes.get('a').engine.run, run, 'reconnected old leader stays on the same run')
    t.equal(f.nodes.get('a').engine.fatalError, null, 'reconnected old leader never fenced')
  } finally { f.close() }
  t.end()
})

test('new leader handles an orphaned repair_begin from a dead leader and switches RepairTarget donor', t => {
  const f5 = engines({}, ['a', 'b', 'c', 'd', 'e'])
  try {
    f5.input('a', engine => engine.voteSelf())
    f5.flush()
    f5.submit('a', [7])
    f5.until(() => [...f5.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const run = f5.nodes.get('a').engine.run
    const target = f5.restart('e')
    f5.drop = item => item.from === 'e' && item.message.type === 'repair_status'
    f5.until(() => f5.nodes.get('b').engine.appliedSeq >= 3n && target.engine.repairTarget.active?.phase === 'status')
    // Kill leader a while e is mid-repair and b/c/d all have committed repair_begin(seq=3).
    f5.drop = item => item.from === 'a' || item.to === 'a'
    f5.until(() => {
      const l = f5.leader()
      return l && l.proc.id !== 'a' && !target.engine.repairNeeded && target.engine.ready
    }, 80)
    const nextLeader = f5.leader()
    t.equal(nextLeader.engine.run, run, '5-node failover continues the same run')
    t.equal(nextLeader.engine.fatalError, null, 'new leader treats dead leader repair_begin as no-op')
    t.equal(target.engine.run, run, 'repairing target switched to new leader and finished repair on same run')
    f5.submit(nextLeader.proc.id, [8])
    f5.until(() => target.memory.readUInt32LE() === 15)
    t.equal(target.memory.readUInt32LE(), 15, 'repaired follower continues executing on the same run')
  } finally { f5.close() }
  t.end()
})

test('voteRequest sentinel pairing, voteReply deadline, append term guard, and notifyCommit heartbeat cap', t => {
  const f = engines()
  try {
    // 1. Mismatched vote_request sentinels are rejected.
    const nodeB = f.nodes.get('b')
    const warnsBefore = f.diagnostics.filter(d => d.id === 'b' && d.type === 'warn').length
    f.input('b', engine => engine.receive('a', {
      from: 'a', type: 'vote_request', cid: 99n, run: null, term: 1n, termP: -1n, seqP: 0n
    }))
    f.input('b', engine => engine.receive('a', {
      from: 'a', type: 'vote_request', cid: 100n, run: null, term: 1n, termP: 0n, seqP: -1n
    }))
    t.equal(f.diagnostics.filter(d => d.id === 'b' && d.type === 'warn').length, warnsBefore + 2,
      'mismatched vote_request sentinels emit warnings')
    t.equal(nodeB.engine.term, 0n, 'mismatched vote_request does not advance term')

    // 2. Non-leader voteReply with higher term preserves election deadline.
    const deadlineBefore = nodeB.proc.executor.timers.get(nodeB.engine.electionTimer).due
    f.clock = 50
    f.input('b', engine => engine.receive('a', {
      from: 'a', type: 'vote', cid: 1n, run: null, term: 2n, voteGranted: false
    }))
    t.equal(nodeB.engine.term, 2n, 'higher-term vote advances term')
    t.equal(nodeB.proc.executor.timers.get(nodeB.engine.electionTimer).due, deadlineBefore,
      'non-leader higher-term vote preserves election deadline')

    // 2b. Non-leader higher-term err reply preserves election deadline.
    f.clock = 70
    f.input('b', engine => {
      const cid = engine.request('a', { type: 'repair_status', repairNonce: '1'.repeat(16) }, 200, () => {})
      engine.receive('a', {
        from: 'a', type: 'err', cid, run: null, term: 3n, code: Err.NOT_LEADER, message: 'not leader',
      })
    })
    t.equal(nodeB.engine.term, 3n, 'higher-term err reply advances term')
    t.equal(nodeB.proc.executor.timers.get(nodeB.engine.electionTimer).due, deadlineBefore,
      'non-leader higher-term err reply preserves election deadline')

    // 3. Elect leader b (at term 2), verify appendRequest rejects entry with term > msg.term.
    f.input('b', engine => engine.voteSelf())
    f.flush()
    const leader = f.leader()
    const run = leader.engine.run
    const term = leader.engine.term
    f.queue.length = 0
    f.input('a', engine => engine.receive(leader.proc.id, {
      from: leader.proc.id, type: 'append', cid: 555n, run, term,
      seqP: 0n, termP: 0n, commitSeq: 0n, repairRequired: false, runActive: true,
      data: [{ term: term + 1n, entry: Buffer.alloc(0) }]
    }))
    const errReply = f.queue.find(item => item.from === 'a' && item.message.type === 'err' && item.message.cid === 555n)
    t.equal(errReply?.message.code, Err.RPC_ILLEGAL, 'append entry with term > msg.term is rejected with RPC_ILLEGAL')

    // 4. notifyCommit skips offline cancelled followers and caps live cancelled heartbeats at 4.
    const stateC = leader.engine.replication.get('c')
    stateC.cancelled = true
    leader.engine.pongs.delete('c')
    stateC.heartbeatCids.clear()
    f.queue.length = 0
    f.input(leader.proc.id, engine => engine.notifyCommit(engine.commitSeq))
    t.equal(stateC.heartbeatCids.size, 0, 'notifyCommit does not send heartbeats to offline cancelled follower')
    leader.engine.pongs.set('c', leader.engine.now)
    for (let i = 0; i < 6; i++) {
      f.input(leader.proc.id, engine => engine.notifyCommit(engine.commitSeq))
    }
    t.equal(stateC.heartbeatCids.size, 4, 'notifyCommit caps in-flight heartbeats for live cancelled follower at 4')
  } finally { f.close() }
  t.end()
})

test('cross-run voteRequest does not bump active leader term', t => {
  const f = engines()
  try {
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const leader = f.leader()
    const termBefore = leader.engine.term
    f.queue.length = 0
    f.input(leader.proc.id, engine => engine.receive('c', {
      from: 'c', type: 'vote_request', cid: 99n, run: null, term: termBefore + 50n, termP: -1n, seqP: -1n,
    }))
    t.equal(leader.engine.state, 'leader', 'active leader does not step down on unattached vote_request')
    t.equal(leader.engine.term, termBefore, 'active leader term is unchanged')
    const reply = f.queue.find(item => item.from === leader.proc.id && item.message.type === 'vote')
    t.equal(reply?.message.voteGranted, false)
    t.equal(reply?.message.term, termBefore)
  } finally { f.close() }
  t.end()
})
