import test from 'tape'
import { engines } from './fixtures/engine.js'
import * as Err from '../src/error.js'

test('election replies use the current request CID without previous-log fields', t => {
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
    for (const { message } of f.history.filter(item => ['vote_request', 'vote'].includes(item.message.type))) {
      t.notOk('termP' in message || 'seqP' in message, 'votes do not carry a log position')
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

test('replication preserves gaps, overlapping retries and committed bytes without entry terms', t => {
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
    t.notOk('termP' in append, 'append has no predecessor term')
    t.ok(records.every(record => !('term' in record)), 'stored and replicated entries have no term')

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 1n, data: [records[1]] }))
    t.ok(f.queue.some(item => item.from === peer && item.message.code === Err.REPL_BACKTRACK),
      'a missing predecessor requests backtracking')
    t.equal(follower.engine.seq, 0n, 'a gap does not extend the log')

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, data: [records[0]] }))
    t.equal(follower.engine.seq, 1n)
    t.equal(follower.engine.commitSeq, 1n, 'commit is bounded by the received range')
    f.flush()
    t.equal(follower.calls.length, 1)

    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, data: records }))
    f.flush()
    t.equal(follower.engine.appliedSeq, 2n, 'overlapping retry installs the missing suffix')
    t.equal(follower.memory.readUInt32LE(), 11)
    f.input(peer, target => target.receive(proc.id, { ...append, seqP: 0n, data: records }))
    f.flush()
    t.equal(follower.calls.length, 1, 'duplicate committed input is not applied again')

    t.throws(() => f.input(peer, target => target.receive(proc.id, {
      ...append, seqP: 0n, data: [{ entry: Buffer.from('different committed bytes') }]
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
  test(`an attached follower restarts before campaigning with pending Apply (advance term: ${advanceTerm})`, t => {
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
      t.equal(follower.engine.fatalError?.code, Err.NOT_LEADER)
      t.equal(follower.engine.term, term, 'election expiry does not start a new term')
      t.equal(follower.engine.run, run, 'the startup retains its original run')
      t.equal(follower.engine.pendingApply, pending, 'no new setup replaces outstanding Apply work')
      t.notOk(f.history.slice(start).some(item => item.from === 'b' && item.message.type === 'vote_request'),
        'the old startup never campaigns')
      t.equal(follower.proc.executor.timers.size, 0, 'fatal does not rearm election timing')
    } finally { f.close() }
    t.end()
  })
}

test('a repairing target supplies an election vote before its repair deadline', t => {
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
    f.until(() => f.nodes.get('b').engine.fatalError)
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
      type: 'vote_request', cid: 999n, term: candidate.engine.term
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
    t.equal(leader.fatalError?.code, Err.NOT_LEADER, 'leader steps down and fences immediately')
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
