import test from 'tape'
import { engines } from './fixtures/engine.js'

test('restarted follower enters repair on established append even when repairRequired is false', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const id = leader.proc.id
    f.submit(id, [5])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const peer = [...f.nodes.keys()].find(member => member !== id)
    const replacement = f.restart(peer)
    f.until(() => replacement.engine.appliedSeq === 3n && !replacement.engine.repairNeeded)
    t.equal(replacement.memory.readUInt32LE(), 5, 'repaired follower matches leader RAM')
    t.ok(leader.engine.admitted.has(peer), 'repaired follower is re-admitted')
    t.notOk(replacement.engine.fatalError)
  } finally { f.close() }
  t.end()
})

test('admitRepair resets old replication match and cancels pending data ACKs on restart', t => {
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
      return false
    }
    f.submit(id, [2])
    t.ok(held, 'held the original startup data ACK')
    const replacement = f.restart(peer)
    f.until(() => leader.engine.repair?.target === peer)
    t.equal(leader.engine.replication.get(peer).matchIndex, -1n, 'repair admission clears inherited match')
    t.notOk(leader.engine.admitted.has(peer), 'repair admission clears old admitted flag')
    f.input(id, engine => engine.receive(peer, held.message))
    t.equal(leader.engine.replication.get(peer).matchIndex, -1n, 'old pending ACK cannot restore progress')
    t.equal(leader.engine.commitSeq, 2n, 'old pending ACK cannot commit the pending CMD')
    t.notOk(replacement.engine.fatalError)
  } finally { f.close() }
  t.end()
})

test('mid-repair restart uses a fresh repairNonce and retires the old attempt', t => {
  const f = engines({ repairTimeout: 200 })
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    const leader = f.leader()
    const id = leader.proc.id
    f.submit(id, [3])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const peer = [...f.nodes.keys()].find(member => member !== id)
    const first = f.restart(peer)
    f.drop = item => item.from === peer && item.message.type === 'repair_read'
    f.until(() => leader.engine.repair?.phase === 'copy')
    const firstNonce = leader.engine.repair.repairNonce
    t.ok(firstNonce, 'first repair has a repairNonce')
    t.equal(first.engine.repairTarget.active.repairNonce, firstNonce)
    f.drop = () => false
    const second = f.restart(peer)
    f.until(() => second.engine.appliedSeq >= 3n && !second.engine.repairNeeded)
    t.ok(leader.engine.repairRetired.get(peer)?.has(firstNonce), 'first repair nonce is retired')
    t.notEqual(second.engine.repairTarget.completed.repairNonce, firstNonce, 'second repair used a new nonce')
    t.equal(second.memory.readUInt32LE(), 3)
  } finally { f.close() }
  t.end()
})

test('one-way cluster messages omit cid', t => {
  const f = engines()
  try {
    f.until(() => f.leader()?.engine.admitted.size === 3)
    f.submit(f.leader().proc.id, [9])
    f.until(() => [...f.nodes.values()].every(node => node.engine.appliedSeq === 2n))
    const oneWay = f.history.filter(item =>
      ['commit', 'monster_outcome', 'monster_outcome_request', 'monster_trap', 'repair_cancel'].includes(item.message.type))
    t.ok(oneWay.some(item => item.message.type === 'commit'), 'observed commit messages')
    t.ok(oneWay.some(item => item.message.type === 'monster_outcome'), 'observed monster_outcome messages')
    t.ok(oneWay.every(item => item.message.cid === undefined), 'all one-way messages omit cid')
  } finally { f.close() }
  t.end()
})
