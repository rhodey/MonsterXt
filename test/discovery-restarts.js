import test from 'tape'
import { engines } from './fixtures/engine.js'

const withoutC = item => item.from === 'c' || item.to === 'c'

function readyMajority(f) {
  f.drop = withoutC
  f.input('a', engine => engine.voteSelf())
  f.flush()
  f.until(() => f.nodes.get('a').engine.admitted.size === 2)
  return f.nodes.get('a').engine
}

test('a replacement needs fresh readiness before the first CMD', t => {
  const f = engines()
  try {
    const leader = readyMajority(f)
    const replacement = f.restart('b')
    f.drop = item => withoutC(item) ||
      (item.from === 'b' && item.to === 'a' && item.message.type === 'ack' && item.message.ready === true)
    f.until(() => leader.peerNonces.get('b') === replacement.engine.memberNonce)
    t.notOk(leader.admitted.has('b'), 'old startup readiness was removed')
    f.submit('a', [7])
    t.equal(leader.seq, 0n, 'first CMD waits for a currently ready majority')
    t.notOk(leader.established, 'direct joining remains open')
    f.drop = withoutC
    f.until(() => ['a', 'b'].every(id => f.nodes.get(id).engine.appliedSeq === 2n))
    t.equal(leader.admitted.get('b'), replacement.engine.memberNonce, 'replacement readiness admitted')
    t.equal(replacement.memory.readUInt32LE(), 7, 'queued command completes with the live majority')
    t.notOk(leader.fatalError, 'restart during readiness does not end the run')
  } finally {
    f.close()
  }
  t.end()
})

test('an election cannot retain a vote from a known retired startup', t => {
  const f = engines({}, ['a', 'b', 'c', 'd', 'e'])
  try {
    const held = []
    let replacement
    f.drop = item => {
      if (item.to === 'a' && item.message.type === 'vote' && (item.from !== 'b' || replacement)) {
        held.push(item)
        return true
      }
      return false
    }
    f.input('a', engine => engine.voteSelf())
    f.flush()
    const candidate = f.nodes.get('a').engine
    t.deepEqual([...candidate.votes], ['a', 'b'], 'original startup voted before restart')
    replacement = f.restart('b')
    f.input('b', engine => engine.voteSelf())
    f.flush()
    t.equal(candidate.peerNonces.get('b'), replacement.engine.memberNonce, 'replacement confirmed')
    t.equal(replacement.engine.votedFor, 'b', 'replacement has voted for itself')
    t.notOk(candidate.votes.has('b'), 'retired startup vote no longer counts')
    const voteC = held.find(item => item.from === 'c' && item.message.voteGranted)
    f.input('a', engine => engine.receive(voteC.from, voteC.message))
    t.equal(candidate.state, 'candidate', 'one more vote is still short of a current majority')
    const voteD = held.find(item => item.from === 'd' && item.message.voteGranted)
    f.input('a', engine => engine.receive(voteD.from, voteD.message))
    t.equal(candidate.state, 'leader', 'three current startups can elect the candidate')
  } finally {
    f.close()
  }
  t.end()
})

test('a delayed old readiness ACK cannot replace fresh admission', t => {
  const f = engines()
  try {
    const leader = readyMajority(f)
    let held
    f.drop = item => {
      if (!held && item.from === 'b' && item.to === 'a' && item.message.type === 'ack' && item.message.ready) {
        held = item
        return true
      }
      return withoutC(item)
    }
    f.input('a', engine => engine.heartbeatFollower(engine.replication.get('b')))
    f.flush()
    t.ok(held, 'held a genuine readiness ACK from the original startup')
    const replacement = f.restart('b')
    f.drop = withoutC
    f.input('a', engine => engine.heartbeatFollower(engine.replication.get('b')))
    f.flush()
    f.until(() => leader.admitted.get('b') === replacement.engine.memberNonce)
    f.input('a', engine => engine.receive(held.from, held.message))
    t.equal(leader.admitted.get('b'), replacement.engine.memberNonce, 'late ACK cannot restore old admission')
    // Submit before any extra heartbeat replies can hide a transient rollback.
    f.submit('a', [9])
    f.until(() => ['a', 'b'].every(id => f.nodes.get(id).engine.appliedSeq === 2n))
    t.equal(replacement.memory.readUInt32LE(), 9, 'first command succeeds after the delayed ACK')
    t.notOk(replacement.engine.repairNeeded, 'replacement is not incorrectly sent to repair')
  } finally {
    f.close()
  }
  t.end()
})

test('a known restart removes the old replication match from commit voting', t => {
  const f = engines({}, ['a', 'b', 'c', 'd', 'e'])
  try {
    f.until(() => f.leader()?.engine.admitted.size === 5)
    const leader = f.leader()
    const id = leader.proc.id
    f.submit(id, [1])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const [peer, second, ...offline] = [...f.nodes.keys()].filter(member => member !== id)
    let held
    f.drop = item => {
      if (offline.includes(item.to) || offline.includes(item.from)) return true
      if (item.to === second && item.message.type === 'append' && item.message.data) {
        held = item
        return true
      }
      return item.from === peer && item.message.type === 'repair_request'
    }
    f.submit(id, [2])
    t.equal(leader.engine.replication.get(peer).matchIndex, 3n, 'original startup acknowledged the new CMD')
    const replacement = f.restart(peer)
    f.until(() => leader.engine.peerNonces.get(peer) === replacement.engine.memberNonce)
    t.equal(leader.engine.replication.get(peer).matchIndex, -1n, 'replacement has no inherited match')
    t.ok(held, 'second follower has not received the new CMD yet')
    f.input(second, engine => engine.receive(id, held.message))
    f.flush()
    t.equal(leader.engine.replication.get(second).matchIndex, 3n, 'second live follower acknowledged the CMD')
    t.equal(leader.engine.commitSeq, 2n, 'leader plus one live match is insufficient for five nodes')
    t.equal(leader.calls.length, 1, 'uncommitted command does not execute')
  } finally {
    f.close()
  }
  t.end()
})

test('an old pending data ACK cannot restore replication progress after restart', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const id = leader.proc.id
    f.submit(id, [1])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const [peer, other] = [...f.nodes.keys()].filter(member => member !== id)
    let held
    let pendingCid
    f.drop = item => {
      if (item.to === other || item.from === other) return true
      if (item.to === peer && item.message.type === 'append' && item.message.data) {
        pendingCid = item.message.cid
      }
      if (item.from === peer && item.message.type === 'ack' && item.message.cid === pendingCid) {
        held = item
        return true
      }
      return item.from === peer && item.message.type === 'repair_request'
    }
    f.submit(id, [2])
    t.ok(held, 'held the original startup data ACK')
    const replacement = f.restart(peer)
    f.until(() => leader.engine.peerNonces.get(peer) === replacement.engine.memberNonce)
    f.input(id, engine => engine.receive(peer, held.message))
    t.equal(leader.engine.replication.get(peer).matchIndex, -1n, 'delayed ACK cannot restore old progress')
    t.equal(leader.engine.commitSeq, 2n, 'delayed ACK cannot commit the pending CMD')
    t.equal(leader.calls.length, 1, 'uncommitted command stays out of Apply')
  } finally {
    f.close()
  }
  t.end()
})
